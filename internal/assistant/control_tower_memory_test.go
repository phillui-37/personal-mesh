package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/internal/dreaming"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestOpsMemoryIgnoresPrivateConversationEvenInInteractiveLane(t *testing.T) {
	ctx := WithDomain(context.Background(), contracts.DomainOps)
	sig := workingSignal("thread")
	sig.Lane = contracts.LaneInteractive
	w := newTestWorkingMemory(t, "")
	setWorking(t, w, sig, WorkingMemoryOp{Key: "topic", Value: "calendar"})
	if memoryScopeAllowed(ctx, WorkingMemoryScope(sig)) {
		t.Error("working conversation exposed as a ledger scope")
	}
	model := workingModel(func(_ context.Context, req TriageRequest) (TriageDecision, error) {
		if req.workingMemoryEnabled || len(req.ContextNotes) > 0 {
			t.Errorf("private notes in Ops turn: %v", req.ContextNotes)
		}
		return TriageDecision{}, nil
	})
	if _, err := triageWithWorkingMemory(ctx, model, w, TriageRequest{Signal: sig}); err != nil {
		t.Fatal(err)
	}
	skill := NewMemoryQuerySkill(SharedMemoryContextConfig{
		Ledger: NewMemoryLedger(), OwnerID: "owner",
		GroundTruth: dreaming.NewStaticGroundTruthSource([]dreaming.GroundTruthRecord{{Summary: "calendar transcript"}}, nil),
	})
	for _, query := range []string{"raw calendar", "search calendar"} {
		body, err := skill.FormatOwnerCommand(ctx, query)
		if err != nil || strings.Contains(body, "calendar transcript") {
			t.Errorf("%q exposed raw fallback: %q, %v", query, body, err)
		}
	}
}

func TestOpsMemoryBoundary(t *testing.T) {
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			var ledger interface {
				SharedMemoryStore
				SnapshotStore
			} = NewMemoryLedger()
			owner := WithDomain(context.Background(), contracts.DomainPersonal)
			if backend == "sqlite" {
				var cleanup func()
				ledger, cleanup = openTestSQLiteLedger(t)
				defer cleanup()
			}
			ops := WithDomain(WithDomain(owner, contracts.DomainOps), contracts.DomainPersonal)
			var sources []contracts.SnapshotSource
			for _, seed := range []struct{ id, scope string }{
				{"shared", "work"}, {"shared-two", "work"}, {"hidden", "PrIvAtE:calendar"},
			} {
				receipt, err := ledger.ApplyMutation(owner, contracts.MemoryMutationRequest{
					OwnerID: "owner", DeviceID: "device", ClientMutationID: "create-" + seed.id,
					Operation: contracts.MutationCreate, MemoryID: seed.id, SourceID: seed.id,
					Scope: seed.scope, RecordType: contracts.ClaimRecordPreference, Actor: "user",
					SourceType: "conversation", VerificationState: contracts.VerifyObserved,
					ClaimStatus: contracts.ClaimSupported, DataClass: contracts.DataClassPublic,
					ContentBody: seed.id + " note", Pinned: seed.id == "hidden",
				})
				if err != nil {
					t.Fatal(err)
				}
				sources = append(sources, contracts.SnapshotSource{MemoryID: receipt.MemoryID, ServerRevision: receipt.ServerRevision})
			}
			query := contracts.MemoryRetrieveRequest{OwnerID: "owner", RequestID: "all", Purpose: "assist", ModelRoute: "local"}
			got, err := ledger.Retrieve(ops, query)
			if err != nil || len(got.Items) != 2 || len(got.SuppliedRevisions) != 2 || got.ExcludedCount != 0 {
				t.Errorf("Ops retrieval = %+v, %v", got, err)
			}
			query.Scope, query.RequestID = "PrIvAtE:calendar", "specific"
			got, err = ledger.Retrieve(ops, query)
			if err != nil || len(got.Items)+len(got.SuppliedRevisions)+got.ExcludedCount != 0 {
				t.Errorf("Ops private query = %+v, %v", got, err)
			}
			if claim, err := ledger.GetClaim(ops, "owner", "hidden"); claim != nil || !errors.Is(err, ErrNotFound) {
				t.Errorf("private claim by ID = %+v, %v", claim, err)
			}
			if revs, err := ledger.ListRevisions(ops, "owner", "hidden"); len(revs) != 0 || !errors.Is(err, ErrNotFound) {
				t.Errorf("private revision history = %+v, %v", revs, err)
			}
			if _, err := ledger.SyncSince(ops, "owner", "worker", 0, 10, false); !errors.Is(err, ErrForbidden) {
				t.Errorf("worker sync = %v", err)
			}
			if _, err := ledger.ExportLedger(ops, "owner"); !errors.Is(err, ErrForbidden) {
				t.Errorf("worker export = %v", err)
			}
			if _, err := ledger.ListConflicts(ops, "owner", "open"); !errors.Is(err, ErrForbidden) {
				t.Errorf("worker conflict payloads = %v", err)
			}
			if _, err := ledger.ListRetrievalAudits(ops, "owner", 10); !errors.Is(err, ErrForbidden) {
				t.Errorf("worker audit = %v", err)
			}

			sync, err := ledger.SyncSince(owner, "owner", "device", 0, 10, false)
			if err != nil {
				t.Fatal(err)
			}
			compile := contracts.CompileRequest{
				OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: sync.LedgerEpoch,
				CommandID: "compile", CompiledByModel: "worker", ThroughRevision: sources[2].ServerRevision,
			}
			for _, slot := range []struct {
				id, scope, value string
				sources          []contracts.SnapshotSource
			}{
				{"allowed", "work", "compact", sources[:2]},
				{"hidden-scope", "private", "expanded", sources[:2]},
				{"hidden-source", "project", "expanded", sources[1:]},
			} {
				compile.Patches = append(compile.Patches, contracts.SnapshotPatch{
					Op: contracts.OpAddCandidate, SlotID: slot.id, Key: "layout", ValueCode: slot.value,
					Scope: slot.scope, Aspect: contracts.AspectCore, Kind: contracts.SlotAdaptivePreferences,
					Tag: contracts.TagObservedPattern, Tier: contracts.Tier1, Sources: slot.sources,
				})
			}
			gotSnapshot, err := ledger.Compile(ops, compile)
			if err != nil || len(gotSnapshot.Slots) != 1 || gotSnapshot.Slots[0].SlotID != "allowed" {
				t.Errorf("Ops compile result = %+v, %v", gotSnapshot.Slots, err)
			}
			cfg := SharedMemoryContextConfig{Ledger: ledger, Snapshots: ledger, OwnerID: "owner", Purpose: "assist", ModelRoute: "local"}
			for _, ctx := range []context.Context{owner, ops} {
				notes, err := BuildSharedMemoryContextNotesForQuery(ctx, cfg, "hidden")
				body := strings.Join(notes, "\n")
				wantPrivate := ctx == owner
				if err != nil || !strings.Contains(body, "layout=compact") ||
					strings.Contains(body, "hidden note") != wantPrivate || strings.Contains(body, "layout=expanded") != wantPrivate {
					t.Errorf("wantPrivate=%t notes = %s, %v", wantPrivate, body, err)
				}
			}

			server := NewServerWithOptions(NewMemoryStore(), ledger, "", map[string]DeviceIdentity{
				"worker-token": {OwnerID: "owner", DeviceID: "worker", Role: "worker"},
			}, nil)
			trace := httptest.NewRequest(http.MethodGet, "/v1/turns/owner-turn/trace", nil)
			trace.Header.Set("Authorization", "Bearer worker-token")
			traceResp := httptest.NewRecorder()
			server.ServeHTTP(traceResp, trace)
			if traceResp.Code != http.StatusForbidden {
				t.Errorf("worker trace = %d", traceResp.Code)
			}
			raw, err := json.Marshal(compile)
			if err != nil {
				t.Fatal(err)
			}
			for _, req := range []*http.Request{
				httptest.NewRequest(http.MethodGet, "/v1/memory/snapshot?domain=personal&purpose=assist&model_route=local", nil),
				httptest.NewRequest(http.MethodPost, "/v1/snapshot/compile", bytes.NewReader(raw)),
			} {
				req.Header.Set("Authorization", "Bearer worker-token")
				w := httptest.NewRecorder()
				server.ServeHTTP(w, req)
				body := w.Body.String()
				if w.Code != http.StatusOK || !strings.Contains(body, "compact") || strings.Contains(body, "expanded") || strings.Contains(body, "hidden") {
					t.Errorf("%s worker response = %d %s", req.URL.Path, w.Code, body)
				}
			}
		})
	}
}
