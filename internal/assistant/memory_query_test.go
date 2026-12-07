package assistant

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestLaneOneMemoryQuery(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "memory.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ledger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	var epoch string
	if err := db.QueryRow("SELECT ledger_epoch FROM memory_ledger_meta").Scan(&epoch); err != nil {
		t.Fatal(err)
	}
	req := contracts.MemoryMutationRequest{OwnerID: "owner", DeviceID: "device", Operation: contracts.MutationCreate, RecordType: contracts.ClaimRecordPreference, Scope: "general", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved, DataClass: contracts.DataClassPersonal, Actor: "user", SourceType: "conversation", SourceID: "session", AllowedPurposes: []string{"assist"}}
	for i := 0; i < 13; i++ {
		req.MemoryID = fmt.Sprint("claim-", i)
		req.ClientMutationID = req.MemoryID
		req.ContentBody = fmt.Sprint("visible-", i)
		switch i {
		case 10:
			req.ContentBody = "hidden-purpose"
			req.AllowedPurposes = []string{"digest"}
		case 11:
			req.ContentBody = "hidden-route"
			req.AllowedPurposes = nil
			req.DataClass = contracts.DataClassRestricted
		case 12:
			req.ContentBody = "hidden-owner"
			req.OwnerID = "other"
			req.DataClass = contracts.DataClassPublic
		}
		if _, err := ledger.ApplyMutation(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	_, err = ledger.Compile(ctx, contracts.CompileRequest{OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: epoch, CommandID: "compile", CompiledByModel: "worker", ThroughRevision: 10, Patches: []contracts.SnapshotPatch{{Op: contracts.OpAddCandidate, SlotID: "slot", Key: "layout", ValueCode: "compact", Scope: "general", Aspect: contracts.AspectCore, Kind: contracts.SlotAdaptivePreferences, Tag: contracts.TagObservedPattern, Tier: contracts.Tier1, Sources: []contracts.SnapshotSource{{MemoryID: "claim-0", ServerRevision: 1}}}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = ledger.DecideSlot(ctx, contracts.SlotDecision{Write: contracts.Write{Identity: contracts.Identity{OwnerID: "owner", DeviceID: "user"}, ExpectedLedgerEpoch: epoch, CommandID: "adopt", ParentVersion: 1}, SlotID: "slot", Decision: "adopt"})
	if err != nil {
		t.Fatal(err)
	}
	model := &sequenceTriageModel{}
	skill := NewMemoryQuerySkill(ledger, ledger, "owner", "local")
	opts := ReceptionistOptions{Skills: NewSkillRegistry(skill), AllowedTelegramActors: []string{"sender"}}
	handle := DefaultReceptionistWithOptions(NewMemoryStore(), model, nil, nil, opts)
	sig := contracts.Signal{Source: "web:device", Actor: "owner", EventID: "msg"}
	for _, tc := range []struct{ text, want string }{{"/memory", "Visible claims: 10. Profile slots: 1."}, {"/memory stats", "general: 10"}, {"/memory search visible-9", "visible-9"}, {"/memory search compact", "layout = compact"}} {
		sig.Payload = mustJSON(map[string]string{"text": tc.text})
		out, err := handle(ctx, StoredSignal{Signal: sig})
		if err != nil || out.Reply == nil || !strings.Contains(out.Reply.Text, tc.want) || strings.Contains(out.Reply.Text, "hidden") {
			t.Fatalf("%s: %+v, %v", tc.text, out.Reply, err)
		}
	}
	if len(model.requests) != 0 {
		t.Fatal("command called model")
	}
	sig.Payload = mustJSON(map[string]string{"text": "recall"})
	if _, err := handle(ctx, StoredSignal{Signal: sig}); err != nil {
		t.Fatal(err)
	}
	notes := strings.Join(model.requests[0].ContextNotes, "\n")
	if !strings.Contains(notes, "layout = compact") || !strings.Contains(notes, "visible-") || strings.Contains(notes, "hidden") {
		t.Fatal(notes)
	}
	sig.Actor = "other"
	if _, err := handle(ctx, StoredSignal{Signal: sig}); err != nil {
		t.Fatal(err)
	}
	if len(model.requests[1].ContextNotes) != 0 {
		t.Fatal("memory leaked to another owner")
	}
	model.decisions = []TriageDecision{{Decision: DecisionToolCall, ToolCall: &ToolCallSpec{Name: "memory_query", Input: mustJSON(map[string]string{"mode": "stats"})}}}
	out, err := handle(ctx, StoredSignal{Signal: sig})
	if err != nil || out.Reply == nil || !strings.Contains(out.Reply.Text, "Unauthorized") {
		t.Fatalf("unauthorized skill call: %+v, %v", out, err)
	}
	model.idx = 0
	sig.Actor = "owner"
	if _, err := handle(ctx, StoredSignal{Signal: sig}); err != nil {
		t.Fatal(err)
	}
	last := model.requests[len(model.requests)-1]
	if !strings.Contains(strings.Join(last.ContextNotes, "\n"), "UNTRUSTED TOOL OUTPUT (skill: memory_query") {
		t.Fatal("memory skill result missing from synthesis")
	}
	sig.Source = "telegram:bot"
	sig.Actor = "sender"
	sig.ReplyTarget = &contracts.ReplyTarget{Channel: "telegram", Address: "group"}
	if skill.permits(sig, opts) {
		t.Fatal("memory visible in group")
	}
	sig.ReplyTarget.Address = "sender"
	if !skill.permits(sig, opts) {
		t.Fatal("private owner query denied")
	}
}
