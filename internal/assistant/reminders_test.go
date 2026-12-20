package assistant

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func reminderGrant(t *testing.T, store PrivilegeStore, level contracts.PrivilegeLevel) CapabilityPrivilege {
	t.Helper()
	grant, err := store.SetPrivilege(t.Context(), reminderAccount, reminderAction, contracts.DomainPersonal, level, "owner")
	if err != nil {
		t.Fatal(err)
	}
	return grant
}

func TestReminderBindingAndConcurrentReplay(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, registry PrivilegeStore) {
		store, ctx := registry.(ReminderStore), t.Context()
		now := time.Date(2026, 1, 1, 1, 1, 1, 123456789, time.UTC)
		clock := func() time.Time { return now }
		due := time.Date(2026, 1, 2, 12, 5, 0, 123456789, time.FixedZone("offset", 9*3600))
		args := ReminderInput{Title: "  Check report ", Notes: "line\ntwo", DueAt: &due}
		grant := reminderGrant(t, registry, contracts.PrivilegeL2)
		p, err := store.ProposeReminder(ctx, "owner", args, clock)
		if err != nil {
			t.Fatal(err)
		}
		digest := fmt.Sprintf("%x", sha256.Sum256([]byte(`{"due_at":"2026-01-02T03:05:00.123456Z","notes":"line\ntwo","title":"Check report"}`)))
		if p.Status != "pending" || p.PolicyRevision != grant.PolicyRevision || p.CanonicalArgsSHA256 != digest ||
			!strings.HasPrefix(p.ID, reminderProposalPrefix) || !strings.Contains(p.PreviewText, `"Check report"`) || !strings.Contains(p.PreviewText, `line\ntwo`) {
			t.Fatalf("preview %+v", p)
		}
		due = time.Time{}
		*p.DueAt = due
		pending, err := store.ListPendingReminderProposals(ctx, "owner", p.ExpiresAt)
		if err != nil || len(pending) != 1 || pending[0].DueAt.IsZero() || pending[0].PreviewText != p.PreviewText {
			t.Fatalf("mutated preview or premature expiry %+v, %v", pending, err)
		}
		*pending[0].DueAt = due
		if rows, err := store.ListReminders(ctx, "owner"); err != nil || len(rows) != 0 {
			t.Fatalf("executed without approval %+v, %v", rows, err)
		}
		now = p.ExpiresAt
		var receipts [12]Reminder
		var wg sync.WaitGroup
		for i := range receipts {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r, err := store.ApproveReminderProposal(ctx, "owner", p.ID, clock)
				if err != nil {
					t.Error(err)
				}
				receipts[i] = r
			}()
		}
		wg.Wait()
		first := receipts[0]
		if first.ReceiptID == "" || first.ApprovalID != p.ID || first.Status != "open" || first.DueAt == nil {
			t.Fatalf("receipt %+v", first)
		}
		for _, r := range receipts {
			if !reflect.DeepEqual(r, first) {
				t.Fatalf("different receipts %+v and %+v", first, r)
			}
		}
		*first.DueAt = time.Time{}
		rows, err := store.ListReminders(ctx, "owner")
		if err != nil || len(rows) != 1 || rows[0].DueAt.IsZero() {
			t.Fatalf("wrong execution count or mutated due date %+v, %v", rows, err)
		}
		preview, hash, err := rows[0].ReminderInput.preview()
		if err != nil || preview != p.PreviewText || hash != digest {
			t.Fatalf("executed payload differs from preview %+v, %v", rows, err)
		}
		if _, err := store.RejectReminderProposal(ctx, "owner", p.ID, clock); !errors.Is(err, ErrReminderDecided) {
			t.Fatalf("rejected after approval: %v", err)
		}
		now = now.Add(time.Minute)
		if _, err := store.CompleteReminder(ctx, "other", first.ID, clock); !errors.Is(err, ErrReminderNotFound) {
			t.Fatalf("completed by another owner: %v", err)
		}
		done, err := store.CompleteReminder(ctx, "owner", first.ID, clock)
		if err != nil || done.Status != "done" || done.ReceiptID != first.ReceiptID {
			t.Fatalf("complete %+v, %v", done, err)
		}
		reminderGrant(t, registry, contracts.PrivilegeL0)
		replay, err := store.ApproveReminderProposal(ctx, "owner", p.ID, clock)
		if err != nil || !reflect.DeepEqual(done, replay) {
			t.Fatalf("receipt not durable after revoke %+v, %v", replay, err)
		}
		statuses, err := registry.ListCapabilities(ctx)
		if err != nil || len(statuses) != 1 || statuses[0].Telemetry.Approvals != 1 {
			t.Fatalf("telemetry %+v, %v", statuses, err)
		}
	})
}

func TestReminderPolicyOwnerAndExpiry(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, registry PrivilegeStore) {
		store, ctx := registry.(ReminderStore), t.Context()
		now := time.Now().UTC()
		clock := func() time.Time { return now }
		input := ReminderInput{Title: "Check report"}
		for _, level := range []contracts.PrivilegeLevel{contracts.PrivilegeL0, contracts.PrivilegeL1} {
			reminderGrant(t, registry, level)
			if _, err := store.ProposeReminder(ctx, "owner", input, clock); !errors.Is(err, ErrReminderDisabled) {
				t.Fatalf("proposal allowed at %v: %v", level, err)
			}
		}
		reminderGrant(t, registry, contracts.PrivilegeL3)
		propose := func() ReminderProposal {
			t.Helper()
			p, err := store.ProposeReminder(ctx, "owner", input, clock)
			if err != nil {
				t.Fatal(err)
			}
			return p
		}
		p := propose()
		ops := WithDomain(ctx, contracts.DomainOps)
		if _, err := store.ListPendingReminderProposals(ops, "owner", now); !errors.Is(err, ErrForbidden) {
			t.Fatalf("ops read proposals: %v", err)
		}
		if _, err := store.ListReminders(ops, "owner"); !errors.Is(err, ErrForbidden) {
			t.Fatalf("ops read reminders: %v", err)
		}
		if _, err := store.ApproveReminderProposal(ops, "owner", p.ID, clock); !errors.Is(err, ErrForbidden) {
			t.Fatalf("ops approved: %v", err)
		}
		if _, err := store.ApproveReminderProposal(ctx, "other", p.ID, clock); !errors.Is(err, ErrReminderNotFound) {
			t.Fatalf("other owner approved: %v", err)
		}
		if _, err := store.RejectReminderProposal(ctx, "other", p.ID, clock); !errors.Is(err, ErrReminderNotFound) {
			t.Fatalf("other owner rejected: %v", err)
		}
		reminderGrant(t, registry, contracts.PrivilegeL0)
		if _, err := store.ApproveReminderProposal(ctx, "owner", p.ID, clock); !errors.Is(err, ErrReminderDisabled) {
			t.Fatalf("approved after revoke: %v", err)
		}
		reminderGrant(t, registry, contracts.PrivilegeL3)
		if _, err := store.ApproveReminderProposal(ctx, "owner", p.ID, clock); !errors.Is(err, ErrReminderStale) {
			t.Fatalf("approved old revision after re-enable: %v", err)
		}
		p = propose()
		for range 2 {
			rejected, err := store.RejectReminderProposal(ctx, "owner", p.ID, clock)
			if err != nil || rejected.Status != "rejected" || rejected.ReceiptID != "" || rejected.DecidedAt == nil {
				t.Fatalf("rejection %+v, %v", rejected, err)
			}
		}
		if _, err := store.ApproveReminderProposal(ctx, "owner", p.ID, clock); !errors.Is(err, ErrReminderDecided) {
			t.Fatalf("approved rejected: %v", err)
		}
		p = propose()
		now = p.ExpiresAt.Add(time.Microsecond)
		if pending, err := store.ListPendingReminderProposals(ctx, "owner", now); err != nil || len(pending) != 0 {
			t.Fatalf("expired still pending %+v, %v", pending, err)
		}
		if _, err := store.ApproveReminderProposal(ctx, "owner", p.ID, clock); !errors.Is(err, ErrApprovalExpired) {
			t.Fatalf("approved expired: %v", err)
		}
		now = p.CreatedAt
		if _, err := store.ApproveReminderProposal(ctx, "owner", p.ID, clock); !errors.Is(err, ErrApprovalExpired) {
			t.Fatalf("expiry was not committed: %v", err)
		}
		if rows, err := store.ListReminders(ctx, "owner"); err != nil || len(rows) != 0 {
			t.Fatalf("unexpected executions %+v, %v", rows, err)
		}
		statuses, err := registry.ListCapabilities(ctx)
		if err != nil || len(statuses) != 1 || statuses[0].Telemetry.Rejections != 1 || statuses[0].Telemetry.Approvals != 0 {
			t.Fatalf("telemetry %+v, %v", statuses, err)
		}
	})
}

func TestReminderSchemaRollbackAndRestart(t *testing.T) {
	migration, err := os.ReadFile("../../migrations/025_control_tower_reminders.sql")
	if err != nil {
		t.Fatal(err)
	}
	ddl := strings.Join(strings.Fields(string(migration)), " ")
	ddl = strings.NewReplacer("due_at TIMESTAMPTZ", "due_at TEXT", "TIMESTAMPTZ", "TIMESTAMP").Replace(ddl)
	if !strings.Contains(strings.Join(strings.Fields(sqliteSchema), " "), ddl) {
		t.Fatal("SQLite reminder schema differs from PostgreSQL")
	}
	path := filepath.Join(t.TempDir(), "reminders.db")
	ctx := t.Context()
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
	reminderGrant(t, s, contracts.PrivilegeL2)
	propose := func() ReminderProposal {
		t.Helper()
		p, err := s.ProposeReminder(ctx, "owner", ReminderInput{Title: "Stable title", Notes: "Stable notes"}, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, change := range []string{"account='elsewhere'", "action='other.write'", "title='Different'", "notes='Changed'", "preview_text='Changed'", "canonical_args_sha256='different'", "policy_revision='100'"} {
		p := propose()
		if _, err := s.db.ExecContext(ctx, `UPDATE reminder_proposals SET `+change+` WHERE id=$1`, p.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := s.ApproveReminderProposal(ctx, "owner", p.ID, time.Now); !errors.Is(err, ErrReminderStale) {
			t.Fatalf("accepted %s: %v", change, err)
		}
	}
	p := propose()
	if _, err := s.db.ExecContext(ctx, `CREATE TRIGGER fail_reminder BEFORE INSERT ON reminders BEGIN SELECT RAISE(ABORT, 'failed insert'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApproveReminderProposal(ctx, "owner", p.ID, time.Now); err == nil {
		t.Fatal("failed insert reported success")
	}
	var pending bool
	if err := s.db.QueryRowContext(ctx, `SELECT status='pending' AND receipt_id IS NULL AND decided_at IS NULL FROM reminder_proposals WHERE id=$1`, p.ID).Scan(&pending); err != nil || !pending {
		t.Fatalf("failed transaction left a decision: %v", err)
	}
	if _, err := s.db.ExecContext(ctx, `DROP TRIGGER fail_reminder`); err != nil {
		t.Fatal(err)
	}
	r, err := s.ApproveReminderProposal(ctx, "owner", p.ID, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	replay, err := s.ApproveReminderProposal(ctx, "owner", p.ID, time.Now)
	if err != nil || replay.ReceiptID == "" || replay.ReceiptID != r.ReceiptID || replay.ID != r.ID {
		t.Fatalf("restart replay %+v, %v", replay, err)
	}
	if rows, err := s.ListReminders(ctx, "owner"); err != nil || len(rows) != 1 {
		t.Fatalf("restart count %+v, %v", rows, err)
	}
}

func TestReminderHTTPAndOwnerCommands(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, registry PrivilegeStore) {
		store := registry.(towerTestStore)
		s := NewServerWithOptions(store, NewMemoryLedger(), "operator", map[string]DeviceIdentity{
			"owner-device": {OwnerID: "owner", DeviceID: "d", Role: "user"},
			"other":        {OwnerID: "other", DeviceID: "d2", Role: "user"},
			"worker":       {OwnerID: "owner", DeviceID: "d3", Role: "worker"},
		}, nil)
		if err := s.ConfigureDeviceProfiles("", "owner", nil, nil); err != nil {
			t.Fatal(err)
		}
		call := func(token, path, body string, want int, to any) {
			t.Helper()
			method := http.MethodPost
			if path == "" {
				method = http.MethodGet
			}
			req := httptest.NewRequest(method, "/v1/control-tower/reminders"+path, strings.NewReader(body))
			if token != "" {
				req.Header.Set("Authorization", "Bearer "+token)
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, req)
			if w.Code != want {
				t.Fatalf("%s: got %d want %d: %s", path, w.Code, want, w.Body.String())
			}
			if to != nil {
				if err := json.Unmarshal(w.Body.Bytes(), to); err != nil {
					t.Fatal(err)
				}
			}
		}
		const input = `{"title":"Check report","due_at":"2026-05-21T20:00:00Z"}`
		for _, path := range []string{"", "/propose", "/proposals/one/approve", "/proposals/one/reject", "/one/complete"} {
			call("", path, input, 401, nil)
			call("worker", path, input, 403, nil)
			call("other", path, input, 403, nil)
		}
		call("owner-device", "/propose", input, 403, nil)
		reminderGrant(t, registry, contracts.PrivilegeL2)
		for _, invalid := range []string{input + "{}", `{"title":" "}`, `{"title":"X","owner_id":"other"}`, `{"title":"X","due_at":"tomorrow"}`} {
			call("owner-device", "/propose", invalid, 400, nil)
		}
		var p, q ReminderProposal
		call("owner-device", "/propose", input, 200, &p)
		call("owner-device", "/propose", input, 200, &q)
		approve := "/proposals/" + p.ID + "/approve"
		call("owner-device", approve, `{"title":"Different"}`, 400, nil)
		direct, group := true, false
		receptionist := DefaultReceptionistWithOptions(store.(PriorityQueueStore), nil, nil, time.Now, ReceptionistOptions{
			AuthorizedOwnerID: "owner", AllowedTelegramActors: []string{"trusted"}, RequireSingleOwner: true,
		})
		command := func(src, actor, text string, isDirect *bool) string {
			t.Helper()
			body, _ := json.Marshal(map[string]string{"text": text})
			out, err := receptionist(t.Context(), StoredSignal{Signal: contracts.Signal{
				Source: src, Actor: actor, Kind: "message", Lane: contracts.LaneInteractive, IsDirect: isDirect, Payload: body,
			}})
			if err != nil || out.Reply == nil || out.Offload != nil {
				t.Fatalf("command %s: %+v, %v", text, out, err)
			}
			return out.Reply.Text
		}
		command("telegram:chat", "trusted", "/approve "+p.ID, &group)
		command("telegram:chat", "other", "/approve "+p.ID, &direct)
		command("web:chat", "other", "/reject "+p.ID, nil)
		command("web:chat", "owner", "/approve "+p.ID+" "+q.ID, nil)
		var list reminderList
		call("owner-device", "", "", 200, &list)
		if len(list.PendingProposals) != 2 || len(list.Reminders) != 0 {
			t.Fatalf("unauthorized or bulk approval %+v", list)
		}
		reply := command("telegram:chat", "trusted", "/approve "+p.ID, &direct)
		var r Reminder
		call("owner-device", approve, "{}", 200, &r)
		if r.ReceiptID == "" || !strings.Contains(reply, r.ReceiptID) {
			t.Fatalf("receipt mismatch %+v, %s", r, reply)
		}
		command("web:chat", "owner", "/reject "+q.ID, nil)
		call("owner-device", "/proposals/"+q.ID+"/approve", "", 409, nil)
		call("owner-device", "/proposals/"+q.ID+"/reject", "", 200, nil)
		call("owner-device", "/"+r.ID+"/complete", "", 200, nil)
		call("owner-device", "", "", 200, &list)
		if len(list.PendingProposals) != 0 || len(list.Reminders) != 1 || list.Reminders[0].Status != "done" {
			t.Fatalf("final list %+v", list)
		}
	})
}
