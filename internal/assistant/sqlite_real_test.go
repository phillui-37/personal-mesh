package assistant

import (
	"context"
	"database/sql"
	"errors"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSQLiteRealDatabaseFullPersistenceAcrossReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "state", "assistant.db")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() (*sql.DB, *SQLLedger, *SQLStore) {
		t.Helper()
		db, dialect, err := OpenDatabase(ctx, path)
		must(err)
		if dialect != DialectSQLite {
			t.Fatal(dialect)
		}
		ledger, err := NewSQLLedger(db)
		must(err)
		ledger.SetRouteResolver(testRouteResolver())
		store, err := NewSQLStore(db)
		must(err)
		return db, ledger, store
	}
	db, ledger, store := open()
	defer func() { db.Close() }()
	var mode, epoch string
	must(db.QueryRow("PRAGMA journal_mode").Scan(&mode))
	if mode != "wal" {
		t.Fatal(mode)
	}
	must(db.QueryRow("SELECT ledger_epoch FROM memory_ledger_meta").Scan(&epoch))
	now := time.Now().UTC()
	_, err := store.IngestSignal(ctx, contracts.Signal{Source: "test", EventID: "in", Kind: "message"})
	must(err)
	parent := contracts.Task{ID: "parent", Status: contracts.TaskActive, CreatedAt: now, UpdatedAt: now}
	child := contracts.Task{ID: "parent" + childIDSeparator + "task-123456789abcdef0", ParentTaskID: "parent", Status: contracts.TaskCompleted, CreatedAt: now, UpdatedAt: now}
	commit := DecisionCommit{SignalSource: "test", SignalEventID: "in", Task: &parent, IsNewTask: true, AdditionalTasks: []TaskCommitUpdate{{Task: &child, IsNewTask: true}}, Events: []contracts.TaskEvent{{ID: "event", TaskID: "parent", FromStatus: contracts.TaskNew, ToStatus: contracts.TaskActive, CreatedAt: now}}, OutboxActions: []contracts.OutboxAction{{ActionID: "action", TaskID: "parent", Consumer: "reply.email", Payload: []byte("{}"), Status: "pending", CreatedAt: now}}}
	_, err = store.CommitDecision(ctx, commit)
	must(err)
	_, err = store.AckOutboxWithResult(ctx, "action", now, &contracts.Signal{Source: "consumer", EventID: "ack", Kind: "consumer_result", Payload: []byte("{}")})
	must(err)
	req := contracts.MemoryMutationRequest{OwnerID: "owner", DeviceID: "device", ClientMutationID: "create", Operation: contracts.MutationCreate, MemoryID: "memory", RecordType: contracts.ClaimRecordPreference, Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved, DataClass: contracts.DataClassPublic, ContentType: "text/plain", ContentBody: "evidence", Actor: "user", SourceType: "conversation", SourceID: "session", AllowedPurposes: []string{"assist"}}
	_, err = ledger.ApplyMutation(ctx, req)
	must(err)
	sync, err := ledger.SyncSince(ctx, "owner", "reader", 0, 10, true)
	must(err)
	if len(sync.Revisions) != 1 {
		t.Fatal(sync)
	}
	retrieved, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{RequestID: "q", OwnerID: "owner", Purpose: "assist", ModelRoute: "local", Keyword: "evidence"})
	must(err)
	if len(retrieved.Items) != 1 {
		t.Fatal(retrieved)
	}
	_, err = ledger.Compile(ctx, contracts.CompileRequest{OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch, CommandID: "compile", CompiledByModel: "worker", ThroughRevision: 1, Patches: []contracts.SnapshotPatch{{Op: contracts.OpAddCandidate, SlotID: "slot", Key: "layout", ValueCode: "compact", Scope: "work", Aspect: contracts.AspectWork, Kind: contracts.SlotAdaptivePreferences, Tag: contracts.TagObservedPattern, Tier: contracts.Tier1, Sources: []contracts.SnapshotSource{{MemoryID: "memory", ServerRevision: 1}}}}})
	must(err)
	_, err = ledger.DecideSlot(ctx, contracts.SlotDecision{Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"}, ExpectedLedgerEpoch: epoch, CommandID: "adopt", ParentVersion: 1}, SlotID: "slot", Decision: "adopt"})
	must(err)
	query := contracts.SnapshotQuery{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "reader"}, Purpose: "assist", ModelRoute: "local", TaskTags: []string{"work"}}
	snapshot, err := ledger.ReadSnapshot(ctx, query)
	must(err)
	if snapshot.SnapshotVersion != 2 || len(snapshot.Slots) != 1 {
		t.Fatal(snapshot)
	}
	digest, err := ledger.PublishSnapshotDigest(ctx, "owner")
	must(err)
	if digest == nil {
		t.Fatal("missing digest")
	}
	manifest, err := ledger.RecordManifest(ctx, contracts.TurnContextManifest{
		OwnerID: "owner", DeviceID: "worker", LedgerEpoch: epoch,
		TurnID: "turn", RequestID: "request", ModelRoute: "local", Purpose: "assist",
		SnapshotVersion: 1, LoadedAspects: []contracts.AspectID{contracts.AspectCore},
		Materials: []contracts.TurnMaterial{{
			Aspect: contracts.AspectCore, Scope: "work", MaterialID: "material", Kind: "revision", RefID: "opaque",
			SHA256:  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Sources: []contracts.SnapshotSource{{MemoryID: "memory", ServerRevision: 1}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.RecordManifest(ctx, manifest); err != nil {
		t.Fatalf("manifest replay: %v", err)
	}
	req.ClientMutationID = "advance"
	req.Operation = contracts.MutationCorrect
	req.BaseRevision = 1
	req.ContentBody = "updated evidence"
	_, err = ledger.ApplyMutation(ctx, req)
	must(err)
	req.ClientMutationID = "stale"
	req.DeviceID = "other"
	req.ContentBody = "conflicting evidence"
	_, err = ledger.ApplyMutation(ctx, req)
	if !errors.Is(err, ErrEditConflict) {
		t.Fatalf("stale mutation: %v", err)
	}
	_, err = ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "user", ClientMutationID: "forget", SchemaVersion: "1",
		Operation: contracts.MutationForget, MemoryID: "memory", Actor: "user",
	})
	if err != nil {
		t.Fatal(err)
	}
	identity := DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	at := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	routine, err := ledger.CreateRoutine(ctx, identity, testRoutineDefinition("08:00", "catch_up"), at.Add(-24*time.Hour))
	must(err)
	occs, err := ledger.Materialize(ctx, identity, routine.RoutineID, at)
	must(err)
	if len(occs) != 1 {
		t.Fatal(occs)
	}
	occurrence, err := ledger.PrepareOccurrence(ctx, identity, routine.RoutineID, at, true, false, at)
	must(err)
	ticket, err := ledger.BeginDispatch(ctx, identity, *occurrence.HandoffID, at, nil)
	if err != nil || !ticket.MayPost {
		t.Fatalf("dispatch: %+v %v", ticket, err)
	}
	dispatched, err := ledger.Observe(ctx, identity, ticket, RunObservation{Found: true, Status: "running"}, at)
	if err != nil || dispatched.State != "dispatched" {
		t.Fatalf("observe: %+v %v", dispatched, err)
	}
	worker := DeviceIdentity{OwnerID: identity.OwnerID, DeviceID: "worker-device", Role: "worker"}
	claim := contracts.WorkerClaim{DaguDAG: dispatched.DaguDAG, DaguRunID: dispatched.DaguRunID, WorkerID: "worker-a", OutputRefs: []contracts.ArtifactHashRef{}}
	claimed, err := ledger.Claim(ctx, worker, dispatched.HandoffID, claim, RunObservation{Found: true, WorkerID: "worker-a", Status: "succeeded"}, at)
	if err != nil {
		t.Fatal(err)
	}
	verifier := DeviceIdentity{OwnerID: identity.OwnerID, DeviceID: "verifier-device", Role: "verifier"}
	ref := contracts.ArtifactHashRef{URI: "artifact:result", SHA256: strings.Repeat("a", 64)}
	_, err = ledger.Verify(ctx, verifier, claimed.HandoffID, contracts.Verification{Verdict: "verified", Checks: []contracts.CheckEvidence{
		{Check: "safe", Passed: true, Evidence: []contracts.ArtifactHashRef{ref}},
		{Check: "result", Passed: true, Evidence: []contracts.ArtifactHashRef{ref}},
	}}, at)
	if err != nil {
		t.Fatal(err)
	}
	events, err := ledger.PullDeviceOutbox(ctx, identity.OwnerID, identity.DeviceID, 0, 20, false)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, event := range events {
		seen[event.EventID] = true
	}
	if !seen["handoff_result:"+claimed.HandoffID] || !seen["routine_result:"+routine.RoutineID+":"+at.Format(time.RFC3339)] {
		t.Fatalf("terminal event set = %v", seen)
	}

	offer := testHandoffOffer(at.Add(time.Minute))
	late, _, err := ledger.Submit(ctx, identity, offer, at)
	must(err)
	must(ledger.Sweep(ctx, identity, offer.Deadline.Add(time.Second)))
	before, err := ledger.ExportLedger(ctx, "owner")
	must(err)
	must(db.Close())
	db, ledger, store = open()
	after, err := ledger.ExportLedger(ctx, "owner")
	must(err)
	must(ledger.VerifyRestore(ctx, after, nil))
	if !reflect.DeepEqual(before, after) || len(after.Tombstones) != 1 {
		t.Fatal(after)
	}
	expired, err := ledger.GetHandoff(ctx, identity, late.HandoffID)
	must(err)
	if expired.State != "expired" {
		t.Fatal(expired)
	}
	var occurrenceState string
	must(db.QueryRowContext(ctx, "SELECT state FROM routine_occurrences WHERE routine_id=$1 AND handoff_id=$2", routine.RoutineID, claimed.HandoffID).Scan(&occurrenceState))
	if occurrenceState != "succeeded" {
		t.Fatal(occurrenceState)
	}
	if len(after.Revisions) != 3 || len(after.Conflicts) != 1 {
		t.Fatal(after)
	}
	handoff, err := ledger.GetHandoff(ctx, identity, claimed.HandoffID)
	must(err)
	if handoff.State != "verified" {
		t.Fatal(handoff)
	}
	active, err := store.ListTasks(ctx, TaskFilter{ExcludeTerminal: true})
	must(err)
	if len(active) != 1 || active[0].ID != "parent" {
		t.Fatal(active)
	}
	children, err := store.ListTasks(ctx, TaskFilter{ParentTaskID: "parent"})
	must(err)
	if len(children) != 1 || children[0].ParentTaskID != "parent" {
		t.Fatal(children)
	}
	taskEvents, err := store.ListTaskEvents(ctx, "parent")
	must(err)
	if len(taskEvents) != 1 {
		t.Fatal(taskEvents)
	}
	action, err := store.GetOutboxAction(ctx, "action")
	must(err)
	if action.Status != "delivered" {
		t.Fatal(action)
	}
	history, err := store.ListProcessedSignalsSince(ctx, time.Time{}, 10)
	must(err)
	if len(history) != 1 || history[0].DecisionTaskID != "parent" {
		t.Fatal(history)
	}
	trace, err := ledger.Trace(ctx, contracts.TurnTraceQuery{
		Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"},
		TurnID:   "turn", LedgerEpoch: epoch, Passage: "invented",
	})
	if err != nil || len(trace.SuppliedContext) != 1 ||
		trace.SuppliedContext[0].Display != "[forgotten]" || trace.SuppliedContext[0].Material != nil ||
		len(trace.BestEffortAttribution) != 0 {
		t.Fatalf("forgotten trace: %#v, %v", trace, err)
	}
	digests, err := ledger.ListDigests(ctx, contracts.DigestQuery{Identity: query.Identity})
	must(err)
	if len(digests.Digests) != 1 || digests.Digests[0].DigestID != digest.DigestID {
		t.Fatal(digests)
	}
	read, err := ledger.ReadSnapshot(ctx, query)
	if err != nil || read.SnapshotVersion != 2 || len(read.Slots) != 0 {
		t.Fatalf("read after forget: %#v, %v", read, err)
	}
}

func TestSQLStoreRoundTripsApprovalBindingAndApproves(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "state", "assistant.db")
	db, _, err := OpenDatabase(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	p2 := contracts.PriorityEvent
	isDirect := true
	sig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "github:webhook",
		EventID:        "gh-49",
		EmittedAt:      now,
		Actor:          "owner",
		Kind:           "github.webhook",
		Payload:        []byte(`{"issue":49}`),
		Priority:       &p2,
		Lane:           contracts.LaneBackend,
		Provider:       "github",
		ConversationID: "github:example/personal-mesh#49",
		IsDirect:       &isDirect,
	}
	seq, inserted, err := store.IngestPrioritySignal(ctx, sig)
	if err != nil || !inserted || seq <= 0 {
		t.Fatalf("IngestPrioritySignal = (%d, %v, %v)", seq, inserted, err)
	}
	leased, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "worker-1", time.Minute, now)
	if err != nil || leased == nil || leased.Seq != seq || leased.Signal.IsDirect == nil || !*leased.Signal.IsDirect {
		t.Fatalf("ClaimNextSignal = (%+v, %v)", leased, err)
	}

	binding := ComputeApprovalBinding("example/personal-mesh", "", "deadbeef", "dispatch_github_issue", []byte(`{"ISSUE_NUMBER":"49"}`), 1)
	cancelAt := now.Add(time.Minute)
	waitTask := &contracts.Task{
		ID:                "task-bg-1354",
		Title:             "Implement personal-mesh issue #49",
		Status:            contracts.TaskWaitingApproval,
		Summary:           "Screened GitHub issue (guard_error)",
		ConversationID:    "github:example/personal-mesh#49",
		TurnID:            7,
		Revision:          1,
		SupersededBy:      "",
		CancelRequestedAt: &cancelAt,
		Pool:              contracts.PoolCodingStandard,
		ApprovalBinding:   &binding,
		CreatedAt:         now,
		UpdatedAt:         now,
	}
	ok, err := store.CompleteLeasedSignal(ctx, seq, "worker-1", DecisionCommit{
		SignalSource:  sig.Source,
		SignalEventID: sig.EventID,
		Task:          waitTask,
		IsNewTask:     true,
		Events: []contracts.TaskEvent{
			{ID: "ev-1", TaskID: waitTask.ID, SignalSource: sig.Source, SignalEventID: sig.EventID, FromStatus: contracts.TaskNew, ToStatus: contracts.TaskActive, Rationale: "screen", CreatedAt: now},
			{ID: "ev-2", TaskID: waitTask.ID, SignalSource: sig.Source, SignalEventID: sig.EventID, FromStatus: contracts.TaskActive, ToStatus: contracts.TaskWaitingApproval, Rationale: "review", CreatedAt: now},
		},
		CommittedAt: now,
	}, nil)
	if err != nil || !ok {
		t.Fatalf("CompleteLeasedSignal = (%v, %v)", ok, err)
	}

	loaded, err := store.GetTask(ctx, waitTask.ID)
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if loaded.ApprovalBinding == nil || *loaded.ApprovalBinding != binding {
		t.Fatalf("GetTask ApprovalBinding = %+v, want %+v", loaded.ApprovalBinding, binding)
	}
	if loaded.ConversationID != waitTask.ConversationID || loaded.TurnID != 7 || loaded.Revision != 1 || loaded.Pool != contracts.PoolCodingStandard {
		t.Fatalf("GetTask metadata mismatch: %+v", loaded)
	}
	if loaded.CancelRequestedAt == nil || !loaded.CancelRequestedAt.UTC().Equal(cancelAt) {
		t.Fatalf("GetTask CancelRequestedAt = %v, want %v", loaded.CancelRequestedAt, cancelAt)
	}

	listed, err := store.ListTasks(ctx, TaskFilter{Status: contracts.TaskWaitingApproval})
	if err != nil || len(listed) != 1 || listed[0].ApprovalBinding == nil || *listed[0].ApprovalBinding != binding {
		t.Fatalf("ListTasks ApprovalBinding = %+v, err=%v", listed, err)
	}

	// Owner /approve command must succeed instead of failing with "missing approval_binding".
	approveSig := contracts.Signal{
		SchemaVersion: "1",
		Source:        "web:cockpit",
		EventID:       "approve-1354",
		EmittedAt:     now.Add(2 * time.Second),
		Actor:         "owner",
		Kind:          "message",
		Lane:          contracts.LaneInteractive,
		EventKind:     contracts.EventApproval,
	}
	out, err := handleOwnerCommand(ctx, store, approveSig, OwnerCommand{Kind: "approve", TaskID: waitTask.ID}, now.Add(2*time.Second), ReceptionistOptions{})
	if err != nil {
		t.Fatalf("handleOwnerCommand approve: %v", err)
	}
	if out.Task == nil || out.Task.Status != contracts.TaskActive || out.Offload == nil {
		t.Fatalf("expected approval to activate task and emit offload, got task=%+v reply=%+v offload=%+v", out.Task, out.Reply, out.Offload)
	}

	// Also verify CommitDecision persists ApprovalBinding directly.
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "direct", EventID: "d1", Kind: "github.webhook", Payload: []byte(`{}`), EmittedAt: now}); err != nil {
		t.Fatal(err)
	}
	directBinding := ComputeApprovalBinding("example/personal-mesh", "base1", "head1", "merge_pr", []byte(`{"pr":50}`), 1)
	directTask := &contracts.Task{
		ID:              "task-direct-50",
		Title:           "Merge PR #50",
		Status:          contracts.TaskWaitingApproval,
		Revision:        1,
		ApprovalBinding: &directBinding,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if committed, err := store.CommitDecision(ctx, DecisionCommit{
		SignalSource:  "direct",
		SignalEventID: "d1",
		Task:          directTask,
		IsNewTask:     true,
		Events: []contracts.TaskEvent{
			{ID: "ev-d1", TaskID: directTask.ID, SignalSource: "direct", SignalEventID: "d1", FromStatus: contracts.TaskNew, ToStatus: contracts.TaskActive, Rationale: "start", CreatedAt: now},
			{ID: "ev-d2", TaskID: directTask.ID, SignalSource: "direct", SignalEventID: "d1", FromStatus: contracts.TaskActive, ToStatus: contracts.TaskWaitingApproval, Rationale: "approval", CreatedAt: now},
		},
		CommittedAt: now,
	}); err != nil || !committed {
		t.Fatalf("CommitDecision = (%v, %v)", committed, err)
	}
	directLoaded, err := store.GetTask(ctx, directTask.ID)
	if err != nil {
		t.Fatalf("GetTask direct: %v", err)
	}
	if directLoaded.ApprovalBinding == nil || *directLoaded.ApprovalBinding != directBinding {
		t.Fatalf("CommitDecision ApprovalBinding = %+v, want %+v", directLoaded.ApprovalBinding, directBinding)
	}
}
