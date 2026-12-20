package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type towerTestStore interface {
	Store
	PrivilegeStore
}

func towerEnqueue(t *testing.T, store Store, wi contracts.WorkIntent) {
	t.Helper()
	ctx, now := t.Context(), time.Now().UTC()
	payload, err := json.Marshal(wi)
	if err != nil {
		t.Fatal(err)
	}
	sig := contracts.Signal{Source: "test", EventID: wi.ActionID, Kind: "test", EmittedAt: now}
	if inserted, err := store.IngestSignal(ctx, sig); err != nil || !inserted {
		t.Fatalf("ingest = %v, %v", inserted, err)
	}
	task := &contracts.Task{
		ID: wi.TaskID, Title: "Queued task", Status: contracts.TaskWaitingConsumer, Domain: wi.Domain, CreatedAt: now, UpdatedAt: now,
		Revision: 2, ApprovalBinding: wi.ApprovalBinding,
	}
	ok, err := store.CommitDecision(ctx, DecisionCommit{
		SignalSource: sig.Source, SignalEventID: sig.EventID, Task: task, IsNewTask: true, CommittedAt: now,
		OutboxActions: []contracts.OutboxAction{{
			ActionID: wi.ActionID, TaskID: wi.TaskID, Consumer: wi.Consumer, Operation: wi.Operation,
			Payload: payload, Status: contracts.OutboxPending, CreatedAt: now,
		}},
	})
	if err != nil || !ok {
		t.Fatalf("commit = %v, %v", ok, err)
	}
}

func towerIntent(id string, p CapabilityPrivilege, expires *time.Time) contracts.WorkIntent {
	wi := contracts.WorkIntent{
		SchemaVersion: "1", TaskID: "task-" + id, ActionID: id, Consumer: "consumer.test", Operation: p.Action,
		Account: p.Account, Domain: p.Domain, PolicyRevision: p.PolicyRevision, Input: json.RawMessage(`{"item":"example"}`),
	}
	if expires != nil {
		b := ComputeApprovalBinding("", "", "", p.Action, wi.Input, 1)
		b.Account, b.Target, b.PolicyRevision, b.ExpiresAt = p.Account, "item", p.PolicyRevision, expires
		wi.ApprovalBinding = &b
	}
	return wi
}

func towerCheckOutbox(t *testing.T, store Store, id string, status contracts.OutboxStatus) {
	t.Helper()
	got, err := store.GetOutboxAction(t.Context(), id)
	if err != nil || got.Status != status {
		t.Fatalf("outbox %s: want %s, got %+v, %v", id, status, got, err)
	}
}

func TestControlTowerDispatchBoundaries(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, registry PrivilegeStore) {
		store := registry.(towerTestStore)
		ctx, now := t.Context(), time.Now().UTC()
		later := now.Add(time.Hour)
		policy := ConsumerPolicy{Account: "offline", Domain: contracts.DomainOps}
		consumer := &stubResultConsumer{name: "consumer.test"}
		d := NewDispatcher(store, 5, nil)
		d.nowFn = func() time.Time { return now }
		set := func(level contracts.PrivilegeLevel) CapabilityPrivilege {
			t.Helper()
			p, err := registry.SetPrivilege(ctx, policy.Account, "item.write", policy.Domain, level, "owner")
			if err != nil {
				t.Fatal(err)
			}
			return p
		}
		run := func(ctx context.Context, id string, want int) {
			t.Helper()
			before := consumer.called
			d.RegisterWithPolicy(consumer, policy)
			got, err := d.DispatchBatch(ctx, 10)
			if err != nil || got != want || consumer.called-before != want {
				t.Fatalf("%s: dispatch = %d, %v; consumer calls = %d, want %d", id, got, err, consumer.called-before, want)
			}
			status := contracts.OutboxFailed
			if want == 1 {
				status = contracts.OutboxDelivered
			}
			towerCheckOutbox(t, store, id, status)
		}
		p, err := registry.GetPrivilege(ctx, policy.Account, "item.write")
		if err != nil || p.Level != contracts.PrivilegeL0 {
			t.Fatalf("default = %+v, %v", p, err)
		}
		if _, err := registry.SetPrivilege(ctx, p.Account, p.Action, p.Domain, contracts.PrivilegeL3, "worker"); !errors.Is(err, ErrPrivilegeOwnerRequired) {
			t.Fatalf("worker promotion = %v", err)
		}
		towerEnqueue(t, store, towerIntent("unregistered", p, nil))
		run(ctx, "unregistered", 0)
		towerEnqueue(t, store, towerIntent("read-only", set(contracts.PrivilegeL1), &later))
		run(ctx, "read-only", 0)
		p = set(contracts.PrivilegeL2)
		towerEnqueue(t, store, towerIntent("no-approval", p, nil))
		run(ctx, "no-approval", 0)
		towerEnqueue(t, store, towerIntent("expired", p, &now))
		run(ctx, "expired", 0)
		tampered := towerIntent("tampered", p, &later)
		tampered.Input = json.RawMessage(`{"item":"different"}`)
		towerEnqueue(t, store, tampered)
		run(ctx, "tampered", 0)
		// PostgreSQL JSONB can reorder keys and insert spaces on readback.
		// Keep exact number values even when they exceed float64 precision.
		roundTrip := towerIntent("jsonb", p, &later)
		approved := ComputeApprovalBinding("", "", "", p.Action, []byte(`{"item":"example","n":9007199254740992}`), 1)
		approved.Account, approved.Target, approved.PolicyRevision, approved.ExpiresAt = p.Account, "item", p.PolicyRevision, &later
		roundTrip.ApprovalBinding = &approved
		roundTrip.Input = json.RawMessage(`{"n": 9007199254740992, "item": "example"}`)
		towerEnqueue(t, store, roundTrip)
		run(ctx, "jsonb", 1)
		roundTrip.TaskID, roundTrip.ActionID = "changed-task", "changed"
		roundTrip.Input = json.RawMessage(`{"n": 9007199254740993, "item": "example"}`)
		towerEnqueue(t, store, roundTrip)
		run(ctx, "changed", 0)
		towerEnqueue(t, store, towerIntent("approved", p, &later))
		run(ctx, "approved", 1)
		towerEnqueue(t, store, towerIntent("disabled", p, &later))
		set(contracts.PrivilegeL0)
		run(ctx, "disabled", 0)
		towerEnqueue(t, store, towerIntent("stale", p, &later))
		set(contracts.PrivilegeL2)
		run(ctx, "stale", 0)
		towerEnqueue(t, store, towerIntent("downgraded", set(contracts.PrivilegeL3), nil))
		set(contracts.PrivilegeL2)
		run(ctx, "downgraded", 0)

		p, err = registry.SetPrivilege(ctx, policy.Account, "calendar.read", contracts.DomainPersonal, contracts.PrivilegeL1, "owner")
		if err != nil {
			t.Fatal(err)
		}
		policy.ReadOnly = true
		spoofed := towerIntent("ops", p, nil)
		spoofed.Domain = contracts.DomainOps
		towerEnqueue(t, store, spoofed)
		run(ctx, "ops", 0)
		policy.Domain = contracts.DomainPersonal
		towerEnqueue(t, store, towerIntent("ops-worker", p, nil))
		run(WithDomain(ctx, contracts.DomainOps), "ops-worker", 0)
		towerEnqueue(t, store, towerIntent("personal", p, nil))
		run(ctx, "personal", 1)
		// Personal tasks must reach terminal status without leaking output or emitting Ops signals.
		personalTask, err := store.GetTask(ctx, "task-personal")
		if err != nil || personalTask.Status != contracts.TaskCompleted || personalTask.Domain != contracts.DomainPersonal {
			t.Fatalf("personal task not persisted terminal: %+v, %v", personalTask, err)
		}
		// A personal result must never be fed into the Ops signal inbox.
		signals, err := store.ListUnprocessedSignals(ctx, 10)
		if err != nil || len(signals) != 2 || signals[0].Signal.EventID != "jsonb:succeeded" || signals[1].Signal.EventID != "approved:succeeded" {
			t.Fatalf("unexpected result signals = %+v, %v", signals, err)
		}
	})
}

func TestControlTowerPreWriteRetryAndDeferredBreaker(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, registry PrivilegeStore) {
		store := registry.(towerTestStore)
		ctx := t.Context()
		p, err := store.SetPrivilege(ctx, "ghacct:test", "create_issue", contracts.DomainOps, contracts.PrivilegeL3, "owner")
		if err != nil {
			t.Fatal(err)
		}
		policy := ConsumerPolicy{Account: p.Account, Domain: p.Domain, NonIdempotent: true}
		// Transient pre-write dedup GET failure must NOT stay permanently uncertain.
		c := &stubResultConsumer{name: "consumer.test", err: &contracts.PreWriteError{Err: errors.New("dedup GET 503")}}
		d := NewDispatcher(store, 3, nil)
		d.RegisterWithPolicy(c, policy)
		towerEnqueue(t, store, towerIntent("prewrite-retry", p, nil))
		if n, err := d.DispatchBatch(ctx, 10); err != nil || n != 0 {
			t.Fatalf("first attempt: %d, %v", n, err)
		}
		towerCheckOutbox(t, store, "prewrite-retry", contracts.OutboxPending)
		rows, err := store.ListCapabilities(ctx)
		if err != nil || len(rows) != 1 || rows[0].Telemetry.Failures != 1 || rows[0].Telemetry.UnknownOutcomes != 0 {
			t.Fatalf("pre-write telemetry = %+v, %v", rows, err)
		}
		// Second attempt succeeds after transient GET error clears.
		c.err = nil
		if n, err := d.DispatchBatch(ctx, 10); err != nil || n != 1 || c.called != 2 {
			t.Fatalf("retry attempt: %d, calls=%d, %v", n, c.called, err)
		}
		towerCheckOutbox(t, store, "prewrite-retry", contracts.OutboxDelivered)

		// Deferred consumer results must NOT reset consecutive failures before terminal reconciliation.
		p2, err := store.SetPrivilege(ctx, "ghacct:test", "dispatch_github_issue", contracts.DomainOps, contracts.PrivilegeL3, "owner")
		if err != nil {
			t.Fatal(err)
		}
		if err := store.RecordOutcome(ctx, p2.Account, p2.Action, OutcomeFailure); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordOutcome(ctx, p2.Account, p2.Action, OutcomeFailure); err != nil {
			t.Fatal(err)
		}
		deferredConsumer := &stubResultConsumer{
			name: "consumer.test",
			res:  &contracts.ConsumerResult{Status: "deferred", Summary: "enqueued"},
		}
		d.RegisterWithPolicy(deferredConsumer, ConsumerPolicy{Account: p2.Account, Domain: p2.Domain})
		towerEnqueue(t, store, towerIntent("deferred-run", p2, nil))
		if n, err := d.DispatchBatch(ctx, 10); err != nil || n != 1 {
			t.Fatalf("deferred dispatch: %d, %v", n, err)
		}
		got, err := store.GetPrivilege(ctx, p2.Account, p2.Action)
		if err != nil || got.ConsecutiveFailures != 2 {
			t.Fatalf("deferred run must not reset consecutive failures, got %+v, %v", got, err)
		}
	})
}

func TestControlTowerPersonalTaskWithoutBindingAndConfiguredGitHubCaps(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, registry PrivilegeStore) {
		store := registry.(towerTestStore)
		ctx, now := t.Context(), time.Now().UTC()
		s := NewServerWithOptions(store, NewMemoryLedger(), "operator", nil, nil)
		s.SetControlTowerCapabilities(func() []CapabilityPrivilege {
			return []CapabilityPrivilege{
				{Account: "ghacct:1234", Action: "dispatch_github_issue", Domain: contracts.DomainOps, Level: contracts.PrivilegeL3, PolicyRevision: "0", UpdatedBy: "system"},
				{Account: "ghacct:1234", Action: "create_issue", Domain: contracts.DomainOps, Level: contracts.PrivilegeL2, PolicyRevision: "0", UpdatedBy: "system"},
			}
		})
		// Personal L1/L3 task without ApprovalBinding must stay hidden from Ops overview & FilterTasksForDomain.
		if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "test", EventID: "personal-l1", Kind: "test", EmittedAt: now}); err != nil {
			t.Fatal(err)
		}
		personalTask := &contracts.Task{
			ID: "task-personal-l1", Title: "secret-personal-calendar-title", Status: contracts.TaskActive,
			Domain: contracts.DomainPersonal, CreatedAt: now, UpdatedAt: now,
		}
		if ok, err := store.CommitDecision(ctx, DecisionCommit{
			SignalSource: "test", SignalEventID: "personal-l1", IsNewTask: true, Task: personalTask, CommittedAt: now,
		}); err != nil || !ok {
			t.Fatalf("commit personal task: %v, %v", ok, err)
		}
		// Ops FilterTasksForDomain must exclude Personal task without ApprovalBinding.
		listed, err := store.ListTasks(ctx, TaskFilter{ExcludeTerminal: true})
		if err != nil {
			t.Fatal(err)
		}
		opsTasks := FilterTasksForDomain(WithDomain(ctx, contracts.DomainOps), store, listed)
		if len(opsTasks) != 0 {
			t.Fatalf("personal task leaked to Ops ActiveTasks: %+v", opsTasks)
		}
		// Overview exposes configured GitHub capabilities without writing to privilege store, and hides personal task.
		r := httptest.NewRequest(http.MethodGet, "/v1/control-tower/overview", nil)
		r.Header.Set("Authorization", "Bearer operator")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("overview status=%d body=%s", w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), "secret-personal-calendar-title") {
			t.Fatalf("personal task title leaked into Control Tower overview: %s", w.Body.String())
		}
		var ov towerOverview
		if err := json.Unmarshal(w.Body.Bytes(), &ov); err != nil {
			t.Fatal(err)
		}
		if ov.Ops.ActiveTaskCount != 0 || len(ov.Ops.RecentTasks) != 0 {
			t.Fatalf("personal task counted under Ops: %+v", ov.Ops)
		}
		if len(ov.Ops.Capabilities) != 2 || ov.Ops.Capabilities[0].Action != "dispatch_github_issue" || ov.Ops.Capabilities[0].Level != contracts.PrivilegeL3 {
			t.Fatalf("expected configured GitHub fallback capabilities, got %+v", ov.Ops.Capabilities)
		}
		if rows, err := store.ListCapabilities(ctx); err != nil || len(rows) != 0 {
			t.Fatalf("overview read must not write privilege rows: %+v, %v", rows, err)
		}
	})
}

func TestControlTowerUncertainWrite(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, registry PrivilegeStore) {
		store := registry.(towerTestStore)
		ctx := t.Context()
		p, err := store.SetPrivilege(ctx, "test", "write", contracts.DomainOps, contracts.PrivilegeL3, "owner")
		if err != nil {
			t.Fatal(err)
		}
		policy := ConsumerPolicy{Account: p.Account, Domain: p.Domain, NonIdempotent: true}
		c := &stubResultConsumer{name: "consumer.test", err: io.ErrUnexpectedEOF}
		dispatch := func() (int, error) {
			d := NewDispatcher(store, 3, nil)
			d.RegisterWithPolicy(c, policy)
			return d.DispatchBatch(ctx, 10)
		}
		towerEnqueue(t, store, towerIntent("lost-response", p, nil))
		for range 2 {
			if n, err := dispatch(); n != 0 || err != nil {
				t.Fatalf("delivery = %d, %v", n, err)
			}
		}
		towerCheckOutbox(t, store, "lost-response", contracts.OutboxUncertain)
		if c.called != 1 {
			t.Fatalf("lost response sent %d times", c.called)
		}
		rows, err := store.ListCapabilities(ctx)
		if err != nil || len(rows) != 1 || rows[0].Telemetry.UnknownOutcomes != 1 || rows[0].Telemetry.Failures != 0 {
			t.Fatalf("telemetry = %+v, %v", rows, err)
		}
		c.err = nil
		towerEnqueue(t, store, towerIntent("lost-ack", p, nil))
		d := NewDispatcher(store, 3, nil)
		d.RegisterWithPolicy(c, policy)
		d.BeforeAckHook = func(contracts.OutboxAction, *contracts.ConsumerResult) error { return io.ErrClosedPipe }
		if _, err := d.DispatchBatch(ctx, 10); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("ack error = %v", err)
		}
		if n, err := dispatch(); n != 0 || err != nil || c.called != 2 {
			t.Fatalf("replayed after crash: %d, %v, calls=%d", n, err, c.called)
		}
		towerCheckOutbox(t, store, "lost-ack", contracts.OutboxUncertain)
		towerEnqueue(t, store, towerIntent("success", p, nil))
		if n, err := dispatch(); n != 1 || err != nil || c.called != 3 {
			t.Fatalf("ack = %d, %v, calls=%d", n, err, c.called)
		}
		towerCheckOutbox(t, store, "success", contracts.OutboxDelivered)
	})
}

func TestControlTowerPendingApproval(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, registry PrivilegeStore) {
		ctx, now := t.Context(), time.Now().UTC()
		store := registry.(PriorityQueueStore)
		p, err := registry.SetPrivilege(ctx, "test", "item.write", contracts.DomainOps, contracts.PrivilegeL2, "owner")
		if err != nil {
			t.Fatal(err)
		}
		later := now.Add(time.Hour)
		intent := towerIntent("preview", p, &later)
		sig := contracts.Signal{Source: "web:chat", EventID: "preview", Kind: "message", Actor: "owner", EmittedAt: now}
		if _, err := store.IngestSignal(ctx, sig); err != nil {
			t.Fatal(err)
		}
		task := &contracts.Task{ID: intent.TaskID, Title: "Preview", Revision: 1, Status: contracts.TaskWaitingApproval,
			ApprovalBinding: intent.ApprovalBinding, CreatedAt: now, UpdatedAt: now}
		if ok, err := store.CommitDecision(ctx, DecisionCommit{SignalSource: sig.Source, SignalEventID: sig.EventID, IsNewTask: true, Task: task, CommittedAt: now}); err != nil || !ok {
			t.Fatalf("commit: %v, %v", ok, err)
		}
		decide := func(kind string) TriageOutcome {
			t.Helper()
			out, err := handleOwnerCommand(ctx, store, sig, OwnerCommand{Kind: kind, TaskID: task.ID}, now, ReceptionistOptions{AuthorizedOwnerID: "owner"})
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		if approved := decide("approve"); approved.Offload == nil {
			t.Fatalf("current approval rejected: %+v", approved)
		}
		if _, err := registry.SetPrivilege(ctx, p.Account, p.Action, p.Domain, contracts.PrivilegeL0, "owner"); err != nil {
			t.Fatal(err)
		}
		if stale := decide("approve"); stale.Offload != nil || stale.Task != nil {
			t.Fatal("disabled preview handed to a worker")
		}
		rejected := decide("reject")
		if rejected.afterCommit == nil || rejected.Task == nil || rejected.Task.Status != contracts.TaskCancelled {
			t.Fatal("owner cannot dismiss disabled preview")
		}
		rejected.afterCommit()
		rows, err := registry.ListCapabilities(ctx)
		if err != nil || len(rows) != 1 || rows[0].Telemetry.Rejections != 1 || rows[0].Telemetry.Approvals != 0 {
			t.Fatalf("only committed decisions count: %+v, %v", rows, err)
		}
	})
}

func TestControlTowerSQLiteRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "restart.db")
	open := func() *SQLStore {
		t.Helper()
		db, _, err := OpenDatabase(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		store, err := NewSQLStore(db)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	s := open()
	c := &stubResultConsumer{name: "consumer.test", err: errors.New("offline failure")}
	policy := ConsumerPolicy{Account: "offline", Domain: contracts.DomainOps}
	d := NewDispatcher(s, 1, nil)
	d.RegisterWithPolicy(c, policy)
	p, err := s.SetPrivilege(ctx, policy.Account, "write", policy.Domain, contracts.PrivilegeL3, "owner")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"one", "two", "three"} {
		towerEnqueue(t, s, towerIntent(id, p, nil))
		if _, err := d.DispatchBatch(ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	towerEnqueue(t, s, towerIntent("pre-trip-revision", p, nil))
	fresh, err := s.SetPrivilege(ctx, policy.Account, "other", policy.Domain, contracts.PrivilegeL3, "owner")
	if err != nil {
		t.Fatal(err)
	}
	towerEnqueue(t, s, towerIntent("still-authorized", fresh, nil))
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	got, err := s.GetPrivilege(ctx, p.Account, p.Action)
	if err != nil || got.Level != contracts.PrivilegeL2 || !got.BreakerTripped || got.PolicyRevision == p.PolicyRevision || got.ConsecutiveFailures != 3 {
		t.Fatalf("persisted downgrade = %+v, %v", got, err)
	}
	towerCheckOutbox(t, s, "pre-trip-revision", contracts.OutboxPending)
	towerCheckOutbox(t, s, "still-authorized", contracts.OutboxPending)
	c.err = nil
	d = NewDispatcher(s, 5, nil)
	d.RegisterWithPolicy(c, policy)
	if n, err := d.DispatchBatch(ctx, 10); err != nil || n != 1 || c.called != 4 {
		t.Fatalf("restart: delivered %d, calls %d, %v", n, c.called, err)
	}
	towerCheckOutbox(t, s, "pre-trip-revision", contracts.OutboxFailed)
	towerCheckOutbox(t, s, "still-authorized", contracts.OutboxDelivered)
}

func TestControlTowerOpsMemoryContext(t *testing.T) {
	ctx := t.Context()
	ledger := NewMemoryLedger()
	_, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "device", ClientMutationID: "note", SchemaVersion: "1",
		Operation: contracts.MutationCreate, MemoryID: "note", RecordType: contracts.ClaimRecordPreference,
		Scope: "private", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved,
		DataClass: contracts.DataClassPersonal, ContentBody: "note", Actor: "user", SourceType: "conversation",
	})
	if err != nil {
		t.Fatal(err)
	}
	query := contracts.MemoryRetrieveRequest{RequestID: "q", OwnerID: "owner", Purpose: "assist", ModelRoute: "local", Scope: "private"}
	if res, err := ledger.Retrieve(WithDomain(ctx, contracts.DomainPersonal), query); err != nil || len(res.Items) != 1 {
		t.Fatalf("personal read: %+v, %v", res, err)
	}
	ops := WithDomain(ctx, contracts.DomainOps)
	for _, scope := range []string{"private", ""} {
		query.Scope = scope
		res, err := ledger.Retrieve(WithDomain(ops, contracts.DomainPersonal), query)
		if err != nil || len(res.Items) != 0 || len(res.SuppliedRevisions) != 0 {
			t.Fatalf("ops read: %+v, %v", res, err)
		}
	}
}

func TestControlTowerOwnerAPI(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, registry PrivilegeStore) {
		store := registry.(towerTestStore)
		ctx := t.Context()
		s := NewServerWithOptions(store, NewMemoryLedger(), "operator", map[string]DeviceIdentity{
			"owner-device": {OwnerID: "owner", DeviceID: "d", Role: "user"},
			"other":        {OwnerID: "other", DeviceID: "d2", Role: "user"},
			"worker":       {OwnerID: "owner", DeviceID: "worker", Role: "worker"},
		}, nil)
		// Device profiles still identify the owner when infrastructure probes
		// and the optional two-lane fleet provider are disabled.
		if err := s.ConfigureDeviceProfiles("", "owner", nil, nil); err != nil {
			t.Fatal(err)
		}
		s.SetDeviceStatusProvider(func(context.Context) (DeviceFleetSnapshot, error) {
			return DeviceFleetSnapshot{Devices: []DeviceInfo{{Role: "worker", Status: DeviceIdle}, {CodeWorker: true, Status: DeviceOffline}}}, nil
		}, "")
		call := func(token, body string, want int) string {
			t.Helper()
			method, path := http.MethodGet, "/v1/control-tower/overview"
			if body != "" {
				method, path = http.MethodPut, "/v1/control-tower/privileges"
			}
			r := httptest.NewRequest(method, path, strings.NewReader(body))
			if token != "" {
				r.Header.Set("Authorization", "Bearer "+token)
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != want {
				t.Fatalf("%s: got %d want %d: %s", method, w.Code, want, w.Body.String())
			}
			return w.Body.String()
		}
		const put = `{"account":"default","action":"calendar.read","level":"L1","domain":"personal"}`
		for _, body := range []string{"", put} {
			call("", body, 401)
			call("worker", body, 403)
			call("other", body, 403)
		}
		call("owner-device", put+"{}", 400)
		call("owner-device", strings.Replace(put, "}", `,"actor":"owner"}`, 1), 400)
		call("owner-device", strings.Replace(put, "L1", "L9", 1), 400)
		var overview towerOverview
		if err := json.Unmarshal([]byte(call("owner-device", "", 200)), &overview); err != nil {
			t.Fatal(err)
		}
		if len(overview.Personal.Capabilities) != 2 || overview.Personal.Capabilities[0].Level != contracts.PrivilegeL0 ||
			overview.Personal.Capabilities[1].Action != "reminder.create" || overview.Personal.Capabilities[1].Level != contracts.PrivilegeL0 ||
			overview.Personal.Capabilities[1].Domain != contracts.DomainPersonal {
			t.Fatalf("placeholder %+v", overview)
		}
		if rows, err := store.ListCapabilities(ctx); err != nil || len(rows) != 0 {
			t.Fatalf("overview wrote rows: %+v, %v", rows, err)
		}
		call("owner-device", put, 200)
		if _, err := store.SetPrivilege(ctx, "test", "build", contracts.DomainOps, contracts.PrivilegeL2, "owner"); err != nil {
			t.Fatal(err)
		}
		for range 7 {
			if err := store.RecordPoll(ctx, "default", "calendar.read"); err != nil {
				t.Fatal(err)
			}
		}
		now := time.Now().UTC()
		for _, action := range []string{"build", "calendar.read"} {
			if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "test", EventID: action, Kind: "test", EmittedAt: now}); err != nil {
				t.Fatal(err)
			}
			task := &contracts.Task{ID: action, Title: action, Status: contracts.TaskWaitingApproval, CreatedAt: now, UpdatedAt: now,
				ApprovalBinding: &contracts.ApprovalBinding{Account: "test", Action: action, PayloadBase64: "sensitive-input"}}
			if action == "calendar.read" {
				task.ApprovalBinding.Account = "default"
				task.Title = "private-title"
			}
			if ok, err := store.CommitDecision(ctx, DecisionCommit{SignalSource: "test", SignalEventID: action, IsNewTask: true, Task: task, CommittedAt: now}); err != nil || !ok {
				t.Fatalf("commit: %v, %v", ok, err)
			}
		}
		before, err := store.ListCapabilities(ctx)
		if err != nil {
			t.Fatal(err)
		}
		body := call("operator", "", 200)
		if strings.Contains(body, "sensitive-input") || strings.Contains(body, "private-title") {
			t.Fatalf("unexpected task data %s", body)
		}
		if err := json.Unmarshal([]byte(body), &overview); err != nil {
			t.Fatal(err)
		}
		o, p := overview.Ops, overview.Personal
		if o.Workers.Total != 2 || o.Workers.Online != 1 || o.ActiveTaskCount != 1 || o.PendingApprovalCount != 1 || len(o.PendingApprovals) != 1 || o.PendingApprovals[0].ID != "build" || len(o.RecentTasks) != 1 || len(o.Capabilities) != 1 || len(o.Recommendations) != 0 {
			t.Fatalf("Ops %+v", o)
		}
		if len(p.Capabilities) != 2 || p.Capabilities[0].Level != contracts.PrivilegeL1 || p.Capabilities[0].Telemetry.PollCount != 7 || p.Capabilities[0].Telemetry.OwnerActions != 0 || len(p.Recommendations) != 1 || p.Recommendations[0].Reason != "polling_without_actions" {
			t.Fatalf("Personal %+v", p)
		}
		if after, err := store.ListCapabilities(ctx); err != nil || !reflect.DeepEqual(before, after) {
			t.Fatalf("read changed state: %+v %v", after, err)
		}
	})
}
