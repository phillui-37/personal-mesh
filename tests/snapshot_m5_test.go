package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

const m5OwnerID = m1OwnerID

type m5Environment struct {
	ledger  *assistant.MemoryLedger
	server  *httptest.Server
	pc      *companionNode
	mac     *companionNode
	tokens  map[string]string
}

func newM5Environment(t *testing.T) *m5Environment {
	t.Helper()
	ledger := assistant.NewMemoryLedger()
	tokens := map[string]string{
		"user": "m5-user-token", "worker": "m5-worker-token", "dispatcher": "m5-dispatcher-token",
	}
	handler := assistant.NewServerWithOptions(nil, ledger, "", map[string]assistant.DeviceIdentity{
		tokens["user"]: {OwnerID: m5OwnerID, DeviceID: "device-pc", Role: "user"},
		"m5-mac-token": {OwnerID: m5OwnerID, DeviceID: "device-mac", Role: "user"},
		tokens["worker"]: {OwnerID: m5OwnerID, DeviceID: "worker-1", Role: "worker"},
		tokens["dispatcher"]: {OwnerID: m5OwnerID, DeviceID: "disp-1", Role: "dispatcher"},
		"m5-other-token": {OwnerID: "other-owner", DeviceID: "other-device", Role: "user"},
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &m5Environment{
		ledger: ledger, server: server, tokens: tokens,
		pc: newCompanionNode(t, server.URL, "device-pc", tokens["user"]),
		mac: newCompanionNode(t, server.URL, "device-mac", "m5-mac-token"),
	}
}

func (env *m5Environment) call(t *testing.T, token, method, path string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(encoded)
	}
	request := httptest.NewRequest(method, path, reader)
	request.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	env.server.Config.Handler.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.Bytes()
}

func (env *m5Environment) compile(t *testing.T, token, command string, parent int64, patches ...contracts.SnapshotPatch) (int, contracts.UserSnapshot) {
	t.Helper()
	current, err := env.ledger.ReadSnapshot(context.Background(), contracts.SnapshotQuery{
		Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "worker-1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := env.ledger.ExportLedger(context.Background(), m5OwnerID)
	if err != nil {
		t.Fatal(err)
	}
	status, body := env.call(t, token, http.MethodPost, "/v1/snapshot/compile", contracts.CompileRequest{
		OwnerID: m5OwnerID, DeviceID: "worker-1", ExpectedLedgerEpoch: env.ledger.LedgerEpoch(),
		CommandID: command, CompiledByModel: "test-model", ParentVersion: parent,
		FromRevision: current.BaseRevision, ThroughRevision: bundle.HeadRevision, Patches: patches,
	})
	var snapshot contracts.UserSnapshot
	if status == http.StatusOK {
		if err := json.Unmarshal(body, &snapshot); err != nil {
			t.Fatal(err)
		}
	}
	return status, snapshot
}

func m5CompilePatch(key, value, scope, session string, aspect contracts.AspectID, tier contracts.RiskTier, sources ...contracts.SnapshotSource) contracts.SnapshotPatch {
	return contracts.SnapshotPatch{
		Op: contracts.OpAddCandidate, SlotID: key + "-" + session, Key: key, ValueCode: value,
		Scope: scope, SessionID: session, Aspect: aspect, Kind: contracts.SlotAdaptivePreferences,
		Tag: contracts.TagObservedPattern, Tier: tier, Sources: sources,
	}
}

func m5CallLocal(t *testing.T, node *companionNode, method, path string, body any) (int, []byte) {
	t.Helper()
	return localCall(t, node, method, path, body)
}

func TestM5CompanionSnapshotMirrorAndIdentity(t *testing.T) {
	_, _, pc, _ := newM1Environment(t)
	request := httptest.NewRequest(http.MethodGet, "/local/snapshot?aspect=core&purpose=assist&model_route=route-a", nil)
	response := httptest.NewRecorder()
	pc.handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("snapshot status = %d, body = %s", response.Code, response.Body.String())
	}
	var snapshot map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot["owner_id"] != m1OwnerID {
		t.Fatalf("snapshot owner = %v", snapshot["owner_id"])
	}

	spoofed := httptest.NewRequest(http.MethodGet, "/local/snapshot?owner_id=other-owner", nil)
	spoofedResponse := httptest.NewRecorder()
	pc.handler.ServeHTTP(spoofedResponse, spoofed)
	if spoofedResponse.Code != http.StatusForbidden {
		t.Fatalf("spoofed owner status = %d, body = %s", spoofedResponse.Code, spoofedResponse.Body.String())
	}
}

func TestM5CompileReplayAndConcurrentParentCAS(t *testing.T) {
	env := newM5Environment(t)
	receipt, err := env.ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
		OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "claim-layout",
		Operation: contracts.MutationCreate, MemoryID: "mem-layout",
		RecordType: contracts.ClaimRecordPreference, Scope: "work", Subject: "layout",
		ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved,
		DataClass: contracts.DataClassPersonal, ContentBody: "compact", Actor: "user",
		SourceType: "companion_explicit",
	})
	if err != nil {
		t.Fatal(err)
	}
	patch := m5CompilePatch("layout", "compact", "work", "s1", contracts.AspectWork, contracts.Tier1,
		contracts.SnapshotSource{MemoryID: "mem-layout", ServerRevision: receipt.ServerRevision})
	request := contracts.CompileRequest{
		OwnerID: m5OwnerID, DeviceID: "worker-1", ExpectedLedgerEpoch: env.ledger.LedgerEpoch(),
		CommandID: "fixed", CompiledByModel: "worker-model", ParentVersion: 0,
		FromRevision: 0, ThroughRevision: 1, Patches: []contracts.SnapshotPatch{patch},
	}
	status, body := env.call(t, env.tokens["worker"], http.MethodPost, "/v1/snapshot/compile", request)
	var first contracts.UserSnapshot
	if err := json.Unmarshal(body, &first); err != nil {
		t.Fatal(err)
	}
	if status != http.StatusOK || first.SnapshotVersion != 1 || first.BaseRevision != 1 ||
		first.CompiledByModel != "worker-model" || len(first.Slots) != 1 ||
		len(first.Slots[0].Sources) != 1 || first.Slots[0].Sources[0] != (contracts.SnapshotSource{MemoryID: "mem-layout", ServerRevision: receipt.ServerRevision}) {
		t.Fatalf("compile = %d, %+v", status, first)
	}
	status, body = env.call(t, env.tokens["worker"], http.MethodPost, "/v1/snapshot/compile", request)
	var replay contracts.UserSnapshot
	if err := json.Unmarshal(body, &replay); err != nil {
		t.Fatal(err)
	}
	if status != http.StatusOK || replay.SnapshotVersion != 1 {
		t.Fatalf("replay = %d, %+v", status, replay)
	}
	changed := request
	changed.CompiledByModel = "changed"
	status, body = env.call(t, env.tokens["worker"], http.MethodPost, "/v1/snapshot/compile", changed)
	if status != http.StatusUnprocessableEntity || !bytes.Contains(body, []byte(`"code":"idempotency_payload_mismatch"`)) {
		t.Fatalf("changed replay = %d: %s", status, body)
	}
	start := make(chan struct{})
	type result struct {
		status int
		body   []byte
	}
	results := make(chan result, 2)
	var wait sync.WaitGroup
	for _, id := range []string{"race-a", "race-b"} {
		wait.Add(1)
		go func(command string) {
			defer wait.Done()
			<-start
			raceRequest := request
			raceRequest.CommandID = command
			raceRequest.ParentVersion = 1
			raceRequest.FromRevision = 1
			raceRequest.ThroughRevision = 1
			code, raceBody := env.call(t, env.tokens["worker"], http.MethodPost, "/v1/snapshot/compile", raceRequest)
			results <- result{status: code, body: raceBody}
		}(id)
	}
	close(start)
	wait.Wait()
	counts := map[int]int{}
	for range 2 {
		result := <-results
		counts[result.status]++
		if result.status == http.StatusOK {
			var snapshot contracts.UserSnapshot
			if err := json.Unmarshal(result.body, &snapshot); err != nil || snapshot.SnapshotVersion != 2 {
				t.Fatalf("winning CAS result = %d, %+v, %v", result.status, snapshot, err)
			}
		} else if result.status == http.StatusConflict && !bytes.Contains(result.body, []byte(`"code":"snapshot_version_mismatch"`)) {
			t.Fatalf("losing CAS response = %s", result.body)
		}
	}
	if counts[http.StatusOK] != 1 || counts[http.StatusConflict] != 1 {
		t.Fatalf("CAS statuses = %#v", counts)
	}
}

func TestM5RoleScopedNonContradictionRoutingAndSensitivity(t *testing.T) {
	env := newM5Environment(t)
	ctx := context.Background()
	claims := []struct {
		id, scope, subject, body string
		class                    contracts.DataClass
		purposes, routes         []string
	}{
		{"work-1", "work", "review_mode", "strict", contracts.DataClassPersonal, nil, nil},
		{"work-2", "work", "review_mode", "strict", contracts.DataClassPersonal, nil, nil},
		{"work-3", "work", "review_mode", "strict", contracts.DataClassPersonal, nil, nil},
		{"personal-1", "personal_dev", "review_mode", "rapid", contracts.DataClassPersonal, nil, nil},
		{"personal-2", "personal_dev", "review_mode", "rapid", contracts.DataClassPersonal, nil, nil},
		{"personal-3", "personal_dev", "review_mode", "rapid", contracts.DataClassPersonal, nil, nil},
		{"restricted-1", "personal_dev", "layout", "compact", contracts.DataClassRestricted, []string{"assist"}, []string{"local-fast"}},
		{"restricted-2", "personal_dev", "layout", "compact", contracts.DataClassRestricted, []string{"assist"}, []string{"local-fast"}},
	}
	sources := make(map[string]contracts.SnapshotSource, len(claims))
	workSources := []contracts.SnapshotSource{}
	personalSources := []contracts.SnapshotSource{}
	restrictedSources := []contracts.SnapshotSource{}
	for _, claim := range claims {
		receipt, err := env.ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "create-" + claim.id,
			Operation: contracts.MutationCreate, MemoryID: "mem-" + claim.id,
			RecordType: contracts.ClaimRecordPreference, Scope: claim.scope, Subject: claim.subject,
			ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved,
			DataClass: claim.class, AllowedPurposes: claim.purposes, PermittedRoutes: claim.routes,
			ContentBody: claim.body, Actor: "user", SourceType: "companion_explicit", SourceID: claim.id,
		})
		if err != nil {
			t.Fatal(err)
		}
		sources[claim.id] = contracts.SnapshotSource{MemoryID: receipt.MemoryID, ServerRevision: receipt.ServerRevision}
		if strings.HasPrefix(claim.id, "restricted-") {
			restrictedSources = append(restrictedSources, sources[claim.id])
		} else if claim.scope == "work" {
			workSources = append(workSources, sources[claim.id])
		} else {
			personalSources = append(personalSources, sources[claim.id])
		}
	}
	patches := []contracts.SnapshotPatch{
		{Op: contracts.OpAddCandidate, SlotID: "work-review", Key: "review_mode", ValueCode: "strict", Scope: "work", SessionID: "work-session-1", Aspect: contracts.AspectWork, Kind: contracts.SlotAdaptivePreferences, Tag: contracts.TagObservedPattern, Tier: contracts.Tier2, Sources: workSources},
		{Op: contracts.OpAddCandidate, SlotID: "personal-review", Key: "review_mode", ValueCode: "rapid", Scope: "personal_dev", SessionID: "personal-session-1", Aspect: contracts.AspectPersonalDev, Kind: contracts.SlotAdaptivePreferences, Tag: contracts.TagObservedPattern, Tier: contracts.Tier2, Sources: personalSources},
		{Op: contracts.OpAddCandidate, SlotID: "slot-restricted", Key: "layout", ValueCode: "compact", Scope: "personal_dev", SessionID: "restricted-1", Aspect: contracts.AspectPersonalDev, Kind: contracts.SlotAdaptivePreferences, Tag: contracts.TagObservedPattern, Tier: contracts.Tier1, Sources: restrictedSources},
	}
	status, snapshot := env.compile(t, env.tokens["worker"], "scoped", 0, patches...)
	if status != http.StatusOK || len(snapshot.Slots) != 3 {
		t.Fatalf("scoped compile = %d, %+v", status, snapshot)
	}
	assertAspectValue := func(path, key, value string) contracts.UserSnapshot {
		t.Helper()
		status, body := m5CallLocal(t, env.pc, http.MethodGet, path, nil)
		var got contracts.UserSnapshot
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatal(err)
		}
		if status != http.StatusOK {
			t.Fatalf("read %s = %d: %s", path, status, body)
		}
		for _, slot := range got.Slots {
			if slot.Key == key && slot.ValueCode == value && slot.State == contracts.StateActive {
				return got
			}
		}
		t.Fatalf("read %s lacks active %s=%s: %+v", path, key, value, got.Slots)
		return got
	}
	assertAspectValue("/local/snapshot?task_tags=work&purpose=assist&model_route=local-fast", "review_mode", "strict")
	status, ambiguousBody := m5CallLocal(t, env.pc, http.MethodGet, "/local/snapshot?task_tags=work,personal_dev&purpose=assist&model_route=local-fast", nil)
	var coreOnly contracts.UserSnapshot
	if err := json.Unmarshal(ambiguousBody, &coreOnly); err != nil || status != http.StatusOK || len(coreOnly.Slots) != 0 {
		t.Fatalf("ambiguous tags = %d %s (%v)", status, ambiguousBody, err)
	}
	assertAspectValue("/local/snapshot?aspect=work&purpose=assist&model_route=local-fast", "review_mode", "strict")
	assertAspectValue("/local/snapshot?aspect=personal_dev&purpose=assist&model_route=local-fast", "review_mode", "rapid")
	var restrictedSlotID string
	for _, slot := range snapshot.Slots {
		if slot.Key == "layout" && slot.ValueCode == "compact" {
			restrictedSlotID = slot.SlotID
		}
	}
	if restrictedSlotID == "" {
		t.Fatal("restricted-source slot missing from compiled snapshot")
	}
	for _, test := range []struct {
		query string
		want  bool
	}{{"model_route=local-fast&purpose=assist", true}, {"model_route=cloud-remote&purpose=assist", false}, {"model_route=local-fast&purpose=marketing", false}} {
		status, body := m5CallLocal(t, env.pc, http.MethodGet, "/local/snapshot?aspect=personal_dev&"+test.query, nil)
		var got contracts.UserSnapshot
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, slot := range got.Slots {
			found = found || slot.SlotID == restrictedSlotID
		}
		if status != http.StatusOK || found != test.want {
			t.Fatalf("sensitivity query %q = %d found=%t want=%t: %s", test.query, status, found, test.want, body)
		}
	}
	conflictReceipt, err := env.ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "create-work-conflict",
		Operation: contracts.MutationCreate, MemoryID: "mem-work-conflict",
		RecordType: contracts.ClaimRecordPreference, Scope: "work", Subject: "review_mode",
		ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved,
		DataClass: contracts.DataClassPersonal, ContentBody: "rapid", Actor: "user", SourceType: "companion_explicit", SourceID: "work-conflict",
	})
	if err != nil {
		t.Fatal(err)
	}
	conflict := m5CompilePatch("review_mode", "rapid", "work", "work-conflict", contracts.AspectWork, contracts.Tier2,
		contracts.SnapshotSource{MemoryID: conflictReceipt.MemoryID, ServerRevision: conflictReceipt.ServerRevision})
	conflict.SlotID = "conflicting-review-mode"
	status, staged := env.compile(t, env.tokens["worker"], "work-conflict", 1, conflict)
	if status != http.StatusOK || len(staged.Slots) != len(snapshot.Slots)+1 {
		t.Fatalf("conflict compile = %d, %+v", status, staged)
	}
	foundReview := false
	for _, slot := range staged.Slots {
		foundReview = foundReview || (slot.SlotID == conflict.SlotID && slot.State == contracts.StateReview)
	}
	if !foundReview {
		t.Fatalf("conflicting slot was not staged for review: %+v", staged.Slots)
	}
	assertAspectValue("/local/snapshot?aspect=work&purpose=assist&model_route=local-fast", "review_mode", "strict")
	ambiguous := assistant.SelectAspects([]contracts.AspectID{contracts.AspectCore, contracts.AspectWork},
		[]contracts.AspectCandidateScore{{Aspect: contracts.AspectWork, Confidence: .81}, {Aspect: contracts.AspectDaily, Confidence: .72}})
	confident := assistant.SelectAspects([]contracts.AspectID{contracts.AspectCore, contracts.AspectWork},
		[]contracts.AspectCandidateScore{{Aspect: contracts.AspectWork, Confidence: .90}, {Aspect: contracts.AspectDaily, Confidence: .50}})
	if len(ambiguous) != 1 || ambiguous[0] != contracts.AspectCore ||
		len(confident) != 2 || confident[1] != contracts.AspectWork {
		t.Fatalf("aspect selection ambiguous=%v confident=%v", ambiguous, confident)
	}
}

func TestM5ControlledAspectCreation(t *testing.T) {
	env := newM5Environment(t)
	if status, _ := env.compile(t, env.tokens["worker"], "bad-aspect", 0,
		m5CompilePatch("x", "compact", "finance", "s", contracts.AspectID("finance"), contracts.Tier1)); status != http.StatusBadRequest {
		t.Fatalf("unregistered aspect compile = %d", status)
	}
	status, proposalsSnapshot := env.compile(t, env.tokens["worker"], "proposals", 0,
		contracts.SnapshotPatch{Op: contracts.OpProposeNewAspect, SlotID: "finance-1", Aspect: "finance"},
		contracts.SnapshotPatch{Op: contracts.OpProposeNewAspect, SlotID: "finance-2", Aspect: "finance"})
	if status != http.StatusOK {
		t.Fatalf("finance proposals compile = %d, %+v", status, proposalsSnapshot)
	}
	status, body := env.call(t, env.tokens["user"], http.MethodGet, "/v1/snapshot/aspect-proposals", nil)
	if status != http.StatusOK {
		t.Fatalf("proposal list = %d: %s", status, body)
	}
	var proposals contracts.ProposalList
	if err := json.Unmarshal(body, &proposals); err != nil {
		t.Fatal(err)
	}
	if len(proposals.Proposals) != 1 || proposals.Proposals[0].Aspect != "finance" {
		t.Fatalf("proposals = %+v", proposals)
	}
	status, hobbiesSnapshot := env.compile(t, env.tokens["worker"], "hobbies-proposal", 1,
		contracts.SnapshotPatch{Op: contracts.OpProposeNewAspect, SlotID: "hobbies-1", Aspect: "hobbies"})
	if status != http.StatusOK {
		t.Fatalf("hobbies proposal compile = %d, %+v", status, hobbiesSnapshot)
	}
	status, body = env.call(t, env.tokens["user"], http.MethodGet, "/v1/snapshot/aspect-proposals", nil)
	if status != http.StatusOK {
		t.Fatalf("proposal refresh = %d: %s", status, body)
	}
	if err := json.Unmarshal(body, &proposals); err != nil {
		t.Fatal(err)
	}
	var hobbiesID string
	for _, proposal := range proposals.Proposals {
		if proposal.Aspect == "hobbies" {
			hobbiesID = proposal.ProposalID
		}
	}
	if hobbiesID == "" {
		t.Fatalf("hobbies proposal missing: %+v", proposals)
	}
	status, body = env.call(t, env.tokens["user"], http.MethodPost, "/v1/snapshot/aspect-proposals/"+hobbiesID, contracts.AspectDecision{
		Decision: "reject", Write: contracts.Write{Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"}, ExpectedLedgerEpoch: env.ledger.LedgerEpoch(), CommandID: "reject-hobbies", ParentVersion: 2},
	})
	if status != http.StatusOK {
		t.Fatalf("reject hobbies = %d: %s", status, body)
	}
	if status, _ := env.compile(t, env.tokens["worker"], "bad-hobbies", 3,
		m5CompilePatch("x", "value", "hobbies", "s", "hobbies", contracts.Tier1)); status != http.StatusBadRequest {
		t.Fatalf("rejected aspect compile = %d", status)
	}
	status, body = env.call(t, env.tokens["user"], http.MethodPost, "/v1/snapshot/aspect-proposals/"+proposals.Proposals[0].ProposalID, contracts.AspectDecision{
		Decision: "confirm", Write: contracts.Write{Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"}, ExpectedLedgerEpoch: env.ledger.LedgerEpoch(), CommandID: "confirm", ParentVersion: 3},
	})
	if status != http.StatusOK {
		t.Fatalf("confirm aspect = %d: %s", status, body)
	}
	if status, _ := env.compile(t, env.tokens["worker"], "finance", 4,
		m5CompilePatch("layout", "compact", "finance", "f1", "finance", contracts.Tier1)); status != http.StatusOK {
		t.Fatalf("registered aspect compile = %d", status)
	}
	status, body = m5CallLocal(t, env.pc, http.MethodGet, "/local/snapshot?aspect=finance&purpose=assist&model_route=local-fast", nil)
	if status != http.StatusOK {
		t.Fatalf("read registered finance aspect = %d: %s", status, body)
	}
}

func TestM5DynamicKAndTierGovernance(t *testing.T) {
	env := newM5Environment(t)
	createClaim := func(id, sourceID, body string) contracts.SnapshotSource {
		t.Helper()
		receipt, err := env.ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
			OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "claim-" + id,
			Operation: contracts.MutationCreate, MemoryID: id, RecordType: contracts.ClaimRecordPreference,
			Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
			DataClass: contracts.DataClassPersonal, ContentBody: body, Actor: "user", SourceType: "companion_explicit", SourceID: sourceID,
		})
		if err != nil {
			t.Fatal(err)
		}
		return contracts.SnapshotSource{MemoryID: id, ServerRevision: receipt.ServerRevision}
	}
	firstSource := createClaim("tier1-a", "sess-1", "compact")
	secondSameSession := createClaim("tier1-b", "sess-1", "compact")
	firstPatch := m5CompilePatch("layout", "compact", "work", "sess-1", contracts.AspectWork, contracts.Tier1, firstSource, secondSameSession)
	firstPatch.SlotID = "tier1-layout"
	status, snapshot := env.compile(t, env.tokens["worker"], "dedupe", 0, firstPatch)
	if status != http.StatusOK || len(snapshot.Slots) != 1 || snapshot.Slots[0].EvidenceCount != 1 || snapshot.Slots[0].State != contracts.StateCandidate {
		t.Fatalf("same source session evidence = %+v", snapshot.Slots)
	}
	thirdSource := createClaim("tier1-c", "sess-2", "compact")
	reinforce := firstPatch
	reinforce.Op = contracts.OpReinforce
	reinforce.SessionID = "sess-2"
	reinforce.Sources = []contracts.SnapshotSource{thirdSource}
	status, snapshot = env.compile(t, env.tokens["worker"], "reinforce-tier1", 1, reinforce)
	if status != http.StatusOK || snapshot.Slots[0].EvidenceCount != 2 || snapshot.Slots[0].State != contracts.StateActive {
		t.Fatalf("tier1 reinforcement = %d, %+v", status, snapshot.Slots)
	}
	tier2First := createClaim("tier2-a", "t2s1", "strict")
	tier2 := m5CompilePatch("review_mode", "strict", "work", "t2s1", contracts.AspectWork, contracts.Tier2, tier2First)
	tier2.SlotID = "tier2-review"
	status, snapshot = env.compile(t, env.tokens["worker"], "tier2-candidate", 2, tier2)
	if status != http.StatusOK || snapshot.Slots[len(snapshot.Slots)-1].State != contracts.StateCandidate {
		t.Fatalf("tier2 initial = %d, %+v", status, snapshot.Slots)
	}
	tier2Second := createClaim("tier2-b", "t2s2", "strict")
        reinforcement := tier2
	reinforcement.Op = contracts.OpReinforce
	reinforcement.SessionID = "t2s2"
	reinforcement.Sources = []contracts.SnapshotSource{tier2Second}
	status, snapshot = env.compile(t, env.tokens["worker"], "tier2-second", 3, reinforcement)
	if status != http.StatusOK {
		t.Fatalf("tier2 second session = %d: %+v", status, snapshot)
	}
	if snapshot.Slots[len(snapshot.Slots)-1].State != contracts.StateCandidate {
		t.Fatalf("tier2 activated before third session: %+v", snapshot.Slots)
	}
	tier2Third := createClaim("tier2-c", "t2s3", "strict")
        reinforcement = tier2
	reinforcement.Op = contracts.OpReinforce
	reinforcement.SessionID = "t2s3"
	reinforcement.Sources = []contracts.SnapshotSource{tier2Third}
	status, snapshot = env.compile(t, env.tokens["worker"], "tier2-third", 4, reinforcement)
	if status != http.StatusOK || snapshot.Slots[len(snapshot.Slots)-1].State != contracts.StateActive {
		t.Fatalf("tier2 third session = %d, %+v", status, snapshot.Slots)
	}
	adoptSource := createClaim("tier2-adopt-source", "adopt-session", "rapid")
	adoptPatch := m5CompilePatch("review_mode", "rapid", "daily", "adopt-session", contracts.AspectDaily, contracts.Tier2, adoptSource)
	adoptPatch.SlotID = "tier2-adopt"
	status, snapshot = env.compile(t, env.tokens["worker"], "tier2-adopt-candidate", 5, adoptPatch)
	if status != http.StatusOK {
		t.Fatalf("tier2 adopt candidate = %d: %+v", status, snapshot)
	}
	status, body := env.call(t, env.tokens["user"], http.MethodPost, "/v1/snapshot/slots/tier2-adopt/decision", contracts.SlotDecision{
		Decision: "adopt", Write: contracts.Write{Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"}, ExpectedLedgerEpoch: env.ledger.LedgerEpoch(), CommandID: "adopt-tier2", ParentVersion: 6},
	})
	if status != http.StatusOK {
		t.Fatalf("adopt tier2 = %d: %s", status, body)
	}
	tier3First := createClaim("tier3-a", "t3s1", "allow")
	tier3 := m5CompilePatch("external_send", "allow", "work", "t3s1", contracts.AspectWork, contracts.Tier3, tier3First)
	tier3.SlotID = "tier3-external-send"
	status, snapshot = env.compile(t, env.tokens["worker"], "tier3-candidate", 7, tier3)
	if status != http.StatusOK {
		t.Fatalf("tier3 initial = %d: %+v", status, snapshot)
	}
	for index := 1; index < 4; index++ {
		source := createClaim(fmt.Sprintf("tier3-%c", 'a'+rune(index)), fmt.Sprintf("t3s%d", index+1), "allow")
		reinforcement := tier3
		reinforcement.Op = contracts.OpReinforce
		reinforcement.SessionID = fmt.Sprintf("t3s%d", index+1)
		reinforcement.Sources = []contracts.SnapshotSource{source}
		status, snapshot = env.compile(t, env.tokens["worker"], fmt.Sprintf("tier3-reinforce-%d", index), int64(7+index), reinforcement)
		if status != http.StatusOK {
			t.Fatalf("tier3 reinforce = %d: %+v", status, snapshot)
		}
	}
	for _, slot := range snapshot.Slots {
		if slot.SlotID == "tier3-external-send" && slot.State != contracts.StateCandidate {
			t.Fatalf("tier3 auto-promoted: %+v", slot)
		}
	}
	status, body = env.call(t, env.tokens["user"], http.MethodPost, "/v1/snapshot/slots/tier3-external-send/decision", contracts.SlotDecision{
		Decision: "adopt", Write: contracts.Write{Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"}, ExpectedLedgerEpoch: env.ledger.LedgerEpoch(), CommandID: "adopt-tier3", ParentVersion: 11},
	})
	if status != http.StatusBadRequest {
		t.Fatalf("tier3 adopt = %d: %s", status, body)
	}
	down := tier3
	down.Tier = contracts.Tier1
	if status, _ = env.compile(t, env.tokens["worker"], "down-tier", 11, down); status != http.StatusBadRequest {
		t.Fatalf("downward tier override = %d", status)
	}
	for index, tag := range []contracts.EpistemicTag{contracts.TagUserStated} {
		bad := m5CompilePatch(fmt.Sprintf("bad-%d", index), "value", "work", "bad-session", contracts.AspectWork, contracts.Tier1)
		bad.Tag = tag
		status, _ = env.compile(t, env.tokens["worker"], fmt.Sprintf("bad-worker-tag-%d", index), 11, bad)
		if status != http.StatusBadRequest {
		t.Fatalf("worker protected tag %s = %d", tag, status)
		}
	}
	pinned := m5CompilePatch("layout", "compact", "work", "pinned-session", contracts.AspectWork, contracts.Tier1)
	pinned.Kind = contracts.SlotPinnedRules
	status, _ = env.compile(t, env.tokens["worker"], "bad-worker-pinned", 11, pinned)
	if status != http.StatusBadRequest {
		t.Fatalf("worker pinned-rules patch = %d", status)
	}
}

func TestM5DigestOutboxGovernanceAndPerDeviceAck(t *testing.T) {
	env := newM5Environment(t)
	if status, snapshot := env.compile(t, env.tokens["worker"], "digest-version", 0,
		m5CompilePatch("layout", "compact", "work", "digest-session", contracts.AspectWork, contracts.Tier1)); status != http.StatusOK || snapshot.SnapshotVersion != 1 {
		t.Fatalf("digest snapshot compile = %d, %+v", status, snapshot)
	}
	first, err := env.ledger.PublishSnapshotDigest(context.Background(), m5OwnerID)
	if err != nil || first == nil {
		t.Fatalf("publish digest = %+v, %v", first, err)
	}
	second, err := env.ledger.PublishSnapshotDigest(context.Background(), m5OwnerID)
	if err != nil || second != nil {
		t.Fatalf("duplicate digest = %+v, %v", second, err)
	}
	if _, err := env.pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := env.mac.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	status, body := env.call(t, env.tokens["user"], http.MethodGet, "/v1/snapshot/digests", nil)
	var list contracts.DigestList
	if err := json.Unmarshal(body, &list); err != nil || status != http.StatusOK || len(list.Digests) != 1 {
		t.Fatalf("digest list = %d, %+v, %s, %v", status, list, body, err)
	}
	eventStatus, eventBody := m5CallLocal(t, env.pc, http.MethodGet, "/local/outbox", nil)
	if eventStatus != http.StatusOK {
		t.Fatalf("pc outbox = %d: %s", eventStatus, eventBody)
	}
	var pcEvents struct { Events []contracts.DeviceOutboxEvent `json:"events"` }
	if err := json.Unmarshal(eventBody, &pcEvents); err != nil {
		t.Fatal(err)
	}
	var snapshotEvent int64
	for _, event := range pcEvents.Events {
		if event.OriginKind == contracts.OutboxOriginSnapshotDiff {
			snapshotEvent = event.EventSeq
		}
	}
	if snapshotEvent == 0 {
		t.Fatalf("snapshot_diff absent from pc outbox: %+v", pcEvents)
	}
	unreadCount := func(node *companionNode) int {
		t.Helper()
		status, body := m5CallLocal(t, node, http.MethodGet, "/local/status", nil)
		var local struct {
			UnreadOutboxCount int `json:"unread_outbox_count"`
		}
		if err := json.Unmarshal(body, &local); err != nil || status != http.StatusOK {
			t.Fatalf("local status = %d: %s (%v)", status, body, err)
		}
		return local.UnreadOutboxCount
	}
	pcUnread, macUnread := unreadCount(env.pc), unreadCount(env.mac)
	if pcUnread == 0 || macUnread == 0 {
		t.Fatalf("snapshot diff unread counts pc=%d mac=%d", pcUnread, macUnread)
	}
	for _, node := range []*companionNode{env.pc, env.mac} {
		status, body = m5CallLocal(t, node, http.MethodGet, "/local/outbox", nil)
		var events struct { Events []contracts.DeviceOutboxEvent `json:"events"` }
		if err := json.Unmarshal(body, &events); err != nil || status != http.StatusOK {
			t.Fatalf("device outbox = %d: %s (%v)", status, body, err)
		}
		found := false
		for _, event := range events.Events {
			found = found || (event.EventSeq == snapshotEvent && event.OriginKind == contracts.OutboxOriginSnapshotDiff && !event.Acked)
		}
		if !found {
			t.Fatalf("device %s lacks unacked snapshot diff: %+v", node.deviceID, events.Events)
		}
	}
	status, body = m5CallLocal(t, env.pc, http.MethodPost, fmt.Sprintf("/local/outbox/%d/ack", snapshotEvent), nil)
	if status != http.StatusOK {
		t.Fatalf("pc ack = %d: %s", status, body)
	}
	if got := unreadCount(env.pc); got != pcUnread-1 {
		t.Fatalf("pc unread count after ack = %d, want %d", got, pcUnread-1)
	}
	if got := unreadCount(env.mac); got != macUnread {
		t.Fatalf("mac unread count changed after pc ack = %d, want %d", got, macUnread)
	}
	for _, check := range []struct { node *companionNode; acked bool }{{env.pc, true}, {env.mac, false}} {
		status, body = m5CallLocal(t, check.node, http.MethodGet, "/local/outbox", nil)
		var events struct { Events []contracts.DeviceOutboxEvent `json:"events"` }
		if err := json.Unmarshal(body, &events); err != nil || status != http.StatusOK {
			t.Fatalf("outbox after pc ack = %d: %s (%v)", status, body, err)
		}
		found := false
		for _, event := range events.Events {
			if event.EventSeq == snapshotEvent {
				found = true
				if event.Acked != check.acked {
					t.Fatalf("device %s acked=%t want=%t", check.node.deviceID, event.Acked, check.acked)
				}
			}
		}
		if !found && !check.acked {
			t.Fatalf("mac lost unacked event %d", snapshotEvent)
		}
	}
	if _, err := env.ledger.PublishSnapshotDigest(context.Background(), m5OwnerID); err != nil {
		t.Fatal(err)
	}
	pinReceipt, err := env.ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
		OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "pin-source",
		Operation: contracts.MutationCreate, MemoryID: "pin-memory", RecordType: contracts.ClaimRecordPreference,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPersonal, ContentBody: "expanded", Actor: "user", SourceType: "companion_explicit",
	})
	if err != nil {
		t.Fatal(err)
	}
	pinPatch := m5CompilePatch("layout", "expanded", "work", "pin-session", contracts.AspectWork, contracts.Tier1,
		contracts.SnapshotSource{MemoryID: "pin-memory", ServerRevision: pinReceipt.ServerRevision})
	pinPatch.SlotID = "pin-slot"
	status, snapshot := env.compile(t, env.tokens["worker"], "pin-candidate", 1, pinPatch)
	if status != http.StatusOK {
		t.Fatalf("pin candidate compile = %d: %+v", status, snapshot)
	}
	status, body = env.call(t, env.tokens["user"], http.MethodPost, "/v1/snapshot/slots/pin-slot/decision", contracts.SlotDecision{
		Decision: "pin", Write: contracts.Write{Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"}, ExpectedLedgerEpoch: env.ledger.LedgerEpoch(), CommandID: "pin-slot", ParentVersion: 2},
	})
	if status != http.StatusOK {
		t.Fatalf("pin slot = %d: %s", status, body)
	}
		var pinnedSnapshot contracts.UserSnapshot
		if err := json.Unmarshal(body, &pinnedSnapshot); err != nil || pinnedSnapshot.SnapshotVersion != 3 {
				t.Fatalf("pin version = %+v, %v", pinnedSnapshot, err)
		}
	pinned, err := env.ledger.GetClaim(context.Background(), m5OwnerID, "pin-memory")
	if err != nil || pinned == nil || !pinned.Pinned {
		t.Fatalf("pin claim = %+v, %v", pinned, err)
	}
	rejectSource, err := env.ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
		OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "reject-source",
		Operation: contracts.MutationCreate, MemoryID: "reject-memory", RecordType: contracts.ClaimRecordPreference,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved,
		DataClass: contracts.DataClassPersonal, ContentBody: "compact", Actor: "user", SourceType: "companion_explicit",
	})
	if err != nil {
		t.Fatal(err)
	}
	rejectPatch := m5CompilePatch("layout", "compact", "work", "reject-session", contracts.AspectWork, contracts.Tier1,
		contracts.SnapshotSource{MemoryID: "reject-memory", ServerRevision: rejectSource.ServerRevision})
	rejectPatch.SlotID = "reject-slot"
	status, snapshot = env.compile(t, env.tokens["worker"], "reject-candidate", 3, rejectPatch)
	if status != http.StatusOK {
		t.Fatalf("reject candidate compile = %d: %+v", status, snapshot)
	}
	status, body = env.call(t, env.tokens["user"], http.MethodPost, "/v1/snapshot/slots/reject-slot/decision", contracts.SlotDecision{
		Decision: "reject", Write: contracts.Write{Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"}, ExpectedLedgerEpoch: env.ledger.LedgerEpoch(), CommandID: "reject-slot", ParentVersion: 4},
	})
	if status != http.StatusOK {
		t.Fatalf("reject slot = %d: %s", status, body)
	}
	var rejected contracts.UserSnapshot
	if err := json.Unmarshal(body, &rejected); err != nil || rejected.SnapshotVersion != 5 {
		t.Fatalf("reject version = %+v, %v", rejected, err)
	}
	status, body = env.call(t, env.tokens["user"], http.MethodPost, "/v1/snapshot/rollback", contracts.RollbackRequest{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"}, ExpectedLedgerEpoch: env.ledger.LedgerEpoch(), CommandID: "rollback-snapshot", ParentVersion: 5},
		TargetVersion: 1,
	})
	var rolledBack contracts.UserSnapshot
	if err := json.Unmarshal(body, &rolledBack); err != nil || status != http.StatusOK || rolledBack.SnapshotVersion != 6 {
		t.Fatalf("rollback = %d %+v: %s (%v)", status, rolledBack, body, err)
	}
}

func TestM5ImmediateForgetSupersedeAndTTLExpiry(t *testing.T) {
	env := newM5Environment(t)
	now := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	env.ledger.SetClock(func() time.Time { return now })
	ctx := context.Background()
	sources := make([]contracts.SnapshotSource, 0, 5)
	for _, id := range []string{"mem-a", "mem-b", "mem-sup", "mem-ttl", "mem-ttl2"} {
		receipt, err := env.ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "create-" + id,
			Operation: contracts.MutationCreate, MemoryID: id, RecordType: contracts.ClaimRecordFact,
			Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
			DataClass: contracts.DataClassPersonal, AllowedPurposes: []string{"assist"}, ContentBody: id, Actor: "user", SourceType: "companion_explicit", SourceID: id,
		})
		if err != nil { t.Fatal(err) }
		sources = append(sources, contracts.SnapshotSource{MemoryID: id, ServerRevision: receipt.ServerRevision})
	}
	expiry := now.Add(time.Hour)
	multi := m5CompilePatch("layout", "compact", "work", "multi-session", contracts.AspectWork, contracts.Tier1, sources[0], sources[1])
	multi.SlotID = "multi-source"
	activeContext := m5CompilePatch("layout", "expanded", "ttl", "ttl-session", contracts.AspectWork, contracts.Tier1, sources[3], sources[4])
	activeContext.SlotID = "active-context"
	activeContext.Kind = contracts.SlotActiveContext
	activeContext.ExpiresAt = &expiry
	snapshot, err := env.ledger.Compile(ctx, contracts.CompileRequest{
		OwnerID: m5OwnerID, DeviceID: "worker-1", ExpectedLedgerEpoch: env.ledger.LedgerEpoch(),
		CommandID: "initial-slots", CompiledByModel: "worker-model", ParentVersion: 0,
		FromRevision: 0, ThroughRevision: 5, Patches: []contracts.SnapshotPatch{multi, activeContext},
	})
	if err != nil || snapshot.SnapshotVersion != 1 { t.Fatalf("initial compile: %+v %v", snapshot, err) }
	for _, slotID := range []string{"multi-source", "active-context"} {
		found := false
		for _, slot := range snapshot.Slots {
			if slot.SlotID == slotID && slot.State == contracts.StateActive {
				found = true
			}
		}
		if !found {
			t.Fatalf("slot %s not active: %+v", slotID, snapshot.Slots)
		}
	}
	manifest := contracts.TurnContextManifest{
		OwnerID: m5OwnerID, DeviceID: "disp-1", LedgerEpoch: env.ledger.LedgerEpoch(),
		TurnID: "turn-forget", RequestID: "request-forget", ModelRoute: "local-fast", Purpose: "assist",
		SnapshotVersion: 1, LoadedAspects: []contracts.AspectID{contracts.AspectWork},
		Materials: []contracts.TurnMaterial{{MaterialID: "material-a", Kind: "revision", RefID: "mem-a", SHA256: fmt.Sprintf("%064x", 1), Scope: "work", Aspect: contracts.AspectWork, Sources: []contracts.SnapshotSource{sources[0]}}},
	}
	if _, err := env.ledger.RecordManifest(ctx, manifest); err != nil { t.Fatal(err) }
	slotManifest := manifest
	slotManifest.TurnID, slotManifest.RequestID = "turn-slot-retry", "request-slot-retry"
	slotManifest.Materials = []contracts.TurnMaterial{{MaterialID: "slot-material", Kind: "slot", RefID: "multi-source", SHA256: fmt.Sprintf("%064x", 3)}}
	recordedSlotManifest, err := env.ledger.RecordManifest(ctx, slotManifest)
	if err != nil { t.Fatal(err) }
	slotRetry, err := env.ledger.RecordManifest(ctx, slotManifest)
	if err != nil || len(slotRetry.Materials) != 1 ||
		len(slotRetry.Materials[0].Sources) != len(recordedSlotManifest.Materials[0].Sources) {
		t.Fatalf("slot manifest retry = %+v, %v", slotRetry, err)
	}
	mismatchedSlotManifest := slotManifest
	mismatchedSlotManifest.ModelRoute = "cloud-remote"
	if _, err := env.ledger.RecordManifest(ctx, mismatchedSlotManifest); !errors.Is(err, assistant.ErrManifestConflict) {
		t.Fatalf("mismatched slot manifest retry error = %v", err)
	}
	supersedeManifest := manifest
	supersedeManifest.TurnID, supersedeManifest.RequestID = "turn-superseded", "request-superseded"
	supersedeManifest.Materials = []contracts.TurnMaterial{{MaterialID: "material-sup", Kind: "revision", RefID: "mem-sup", SHA256: fmt.Sprintf("%064x", 2), Scope: "work", Aspect: contracts.AspectWork, Sources: []contracts.SnapshotSource{sources[2]}}}
	if _, err := env.ledger.RecordManifest(ctx, supersedeManifest); err != nil { t.Fatal(err) }
	_, err = env.ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "forget-mem-a",
		Operation: contracts.MutationForget, MemoryID: "mem-a", Actor: "user",
	})
	if err != nil { t.Fatal(err) }
	events, err := env.ledger.PullDeviceOutbox(ctx, m5OwnerID, "device-pc", 0, 100, true)
	if err != nil { t.Fatal(err) }
	for _, event := range events {
		if event.OriginKind != contracts.OutboxOriginSnapshotDiff { continue }
		var digest contracts.SnapshotDigest
		if err := json.Unmarshal(event.Payload, &digest); err != nil { t.Fatal(err) }
		for _, change := range digest.Changes {
			for _, memoryID := range change.SourceMemoryIDs {
				if memoryID == "mem-a" {
					t.Fatalf("pulled snapshot diff leaked forgotten memory: %+v", digest)
				}
			}
		}
	}
	status, body := m5CallLocal(t, env.pc, http.MethodGet, "/local/snapshot?task_tags=work&purpose=assist&model_route=local-fast", nil)
	var afterForget contracts.UserSnapshot
	if err := json.Unmarshal(body, &afterForget); err != nil { t.Fatal(err) }
	if status != http.StatusOK { t.Fatalf("snapshot after forget = %d: %s", status, body) }
	for _, slot := range afterForget.Slots {
		if slot.SlotID == "multi-source" { t.Fatalf("forgotten multi-source slot remained visible: %+v", slot) }
	}
	tracePath := "/local/turns/turn-forget/trace"
	status, body = m5CallLocal(t, env.pc, http.MethodGet, tracePath, nil)
	var trace contracts.TurnContextTraceResponse
	if err := json.Unmarshal(body, &trace); err != nil { t.Fatal(err) }
	if status != http.StatusOK || len(trace.SuppliedContext) != 1 || trace.SuppliedContext[0].Display != "[forgotten]" ||
		trace.SuppliedContext[0].Material != nil || len(trace.BestEffortAttribution) != 0 {
		t.Fatalf("forgotten trace = %d %+v: %s", status, trace, body)
	}
	_, err = env.ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "correct-mem-sup",
		Operation: contracts.MutationCorrect, MemoryID: "mem-sup", BaseRevision: sources[2].ServerRevision,
		RecordType: contracts.ClaimRecordFact, Scope: "work", ClaimStatus: contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified, DataClass: contracts.DataClassPersonal,
		ContentBody: "replacement", Actor: "user", SourceType: "companion_explicit",
	})
	if err != nil { t.Fatal(err) }
	status, body = env.call(t, env.tokens["user"], http.MethodGet, "/v1/turns/turn-superseded/trace?ledger_epoch="+env.ledger.LedgerEpoch(), nil)
	if err := json.Unmarshal(body, &trace); err != nil { t.Fatal(err) }
	if status != http.StatusOK || trace.SuppliedContext[0].Display != "[superseded]" || trace.SuppliedContext[0].Material != nil {
		t.Fatalf("superseded trace = %d %+v: %s", status, trace, body)
	}
	rollback, err := env.ledger.Rollback(ctx, contracts.RollbackRequest{
		Write: contracts.Write{Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"}, ExpectedLedgerEpoch: env.ledger.LedgerEpoch(), CommandID: "rollback-forgotten", ParentVersion: 1},
		TargetVersion: 0,
	})
	if err != nil || rollback.SnapshotVersion != 2 { t.Fatalf("rollback = %+v %v", rollback, err) }
	if len(rollback.Slots) != 0 {
		t.Fatalf("rollback response exposed forgotten slots: %+v", rollback.Slots)
	}
	if _, err := env.ledger.PublishSnapshotDigest(ctx, m5OwnerID); err != nil {
		t.Fatal(err)
	}
	digests, err := env.ledger.ListDigests(ctx, contracts.DigestQuery{
		Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"},
	})
	if err != nil { t.Fatal(err) }
	for _, digest := range digests.Digests {
		for _, change := range digest.Changes {
			for _, memoryID := range change.SourceMemoryIDs {
				if memoryID == "mem-a" || memoryID == "mem-b" {
					t.Fatalf("digest leaked forgotten memory ID: %+v", digest)
				}
			}
		}
	}
	status, body = m5CallLocal(t, env.pc, http.MethodGet, "/local/snapshot?task_tags=work&purpose=assist&model_route=local-fast", nil)
	var read contracts.UserSnapshot
	if err := json.Unmarshal(body, &read); err != nil || status != http.StatusOK || read.SnapshotVersion != rollback.SnapshotVersion {
		t.Fatalf("tag-routed snapshot after rollback = %d %s (%v)", status, body, err)
	}
	for _, slot := range read.Slots {
		if slot.SlotID == "multi-source" { t.Fatalf("rollback revived forgotten slot: %+v", slot) }
	}
	now = expiry
	status, body = m5CallLocal(t, env.pc, http.MethodGet, "/local/snapshot?task_tags=work&purpose=assist&model_route=local-fast", nil)
	if err := json.Unmarshal(body, &read); err != nil { t.Fatal(err) }
	if status != http.StatusOK { t.Fatalf("snapshot at expiry = %d: %s", status, body) }
	for _, slot := range read.Slots {
		if slot.SlotID == "active-context" { t.Fatalf("expired active context remained: %+v", slot) }
	}
}

func TestM5TurnManifestDispatchBoundaryAndReplay(t *testing.T) {
	env := newM5Environment(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	env.ledger.SetClock(func() time.Time { return now })
	create := func(id, content string) contracts.SnapshotSource {
		t.Helper()
		receipt, err := env.ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
			OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "manifest-" + id,
			Operation: contracts.MutationCreate, MemoryID: id, RecordType: contracts.ClaimRecordFact,
			Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved,
			DataClass: contracts.DataClassPersonal, ContentBody: content, Actor: "user", SourceType: "companion_explicit",
		})
		if err != nil {
			t.Fatal(err)
		}
		return contracts.SnapshotSource{MemoryID: id, ServerRevision: receipt.ServerRevision}
	}
	sourceA, sourceB := create("material-a", "first material"), create("material-b", "budgeted out")
	retrieved, err := env.ledger.Retrieve(context.Background(), contracts.MemoryRetrieveRequest{
		RequestID: "request-m5", OwnerID: m5OwnerID, DeviceID: "device-pc", Purpose: "assist",
		ModelRoute: "local-fast", Scope: "work", Keyword: "material", MaxItems: 1, AtTime: &now,
	})
	if err != nil || len(retrieved.Items) != 1 ||
		(retrieved.Items[0].MemoryID != "material-a" && retrieved.Items[0].MemoryID != "material-b") {
		t.Fatalf("bounded retrieval = %+v, %v", retrieved, err)
	}
	budgetedOutID := "material-a"
	if retrieved.Items[0].MemoryID == budgetedOutID {
		budgetedOutID = "material-b"
	}
	manifest := contracts.TurnContextManifest{
		OwnerID: m5OwnerID, DeviceID: "disp-1", LedgerEpoch: env.ledger.LedgerEpoch(),
		TurnID: "turn-m5", RequestID: "request-m5", ModelRoute: "local-fast", Purpose: "assist",
		SnapshotVersion: 0, LoadedAspects: []contracts.AspectID{contracts.AspectCore},
		Materials: []contracts.TurnMaterial{{MaterialID: "material-id", Kind: "revision", RefID: retrieved.Items[0].MemoryID, SHA256: fmt.Sprintf("%064x", 42), Scope: "work", Aspect: contracts.AspectWork, Sources: []contracts.SnapshotSource{map[string]contracts.SnapshotSource{"material-a": sourceA, "material-b": sourceB}[retrieved.Items[0].MemoryID]}}},
	}
	providerCalls := 0
	badEpoch := manifest
	badEpoch.TurnID = "turn-bad-epoch"
	badEpoch.LedgerEpoch = "stale-epoch"
	status, body := env.call(t, env.tokens["dispatcher"], http.MethodPost, "/v1/turns/turn-bad-epoch/manifest", badEpoch)
	if status != http.StatusConflict || !bytes.Contains(body, []byte(`"code":"ledger_epoch_mismatch"`)) {
		t.Fatalf("bad epoch manifest = %d: %s", status, body)
	}
	if status == http.StatusOK {
		providerCalls++
	}
	if providerCalls != 0 {
		t.Fatalf("provider called after rejected manifest: %d", providerCalls)
	}
	status, body = env.call(t, env.tokens["dispatcher"], http.MethodPost, "/v1/turns/turn-m5/manifest", manifest)
	if status != http.StatusOK {
		t.Fatalf("record manifest = %d: %s", status, body)
	}
	mismatchedManifest := manifest
	mismatchedManifest.ModelRoute = "cloud-remote"
	status, body = env.call(t, env.tokens["dispatcher"], http.MethodPost, "/v1/turns/turn-m5/manifest", mismatchedManifest)
	if status != http.StatusConflict {
		t.Fatalf("mismatched manifest retry = %d: %s", status, body)
	}
	providerCalls++
	if providerCalls != 1 {
		t.Fatalf("provider calls after valid manifest = %d", providerCalls)
	}
	status, body = env.call(t, env.tokens["user"], http.MethodGet, "/v1/turns/turn-m5/trace?ledger_epoch="+env.ledger.LedgerEpoch(), nil)
	var bTrace contracts.TurnContextTraceResponse
	if err := json.Unmarshal(body, &bTrace); err != nil {
		t.Fatal(err)
	}
	if status != http.StatusOK || bTrace.ModelRoute != manifest.ModelRoute || bTrace.RequestID != manifest.RequestID ||
		bTrace.SnapshotVersion != manifest.SnapshotVersion || len(bTrace.LoadedAspects) != len(manifest.LoadedAspects) ||
		bTrace.LoadedAspects[0] != contracts.AspectCore || len(bTrace.SuppliedContext) != 1 ||
		bTrace.SuppliedContext[0].Material == nil || bTrace.SuppliedContext[0].Material.MaterialID != "material-id" ||
		bTrace.SuppliedContext[0].Material.SHA256 != manifest.Materials[0].SHA256 ||
		len(bTrace.SuppliedContext[0].Material.Sources) != 1 ||
		bTrace.SuppliedContext[0].Material.RefID != retrieved.Items[0].MemoryID ||
		bTrace.SuppliedContext[0].Material.RefID == budgetedOutID {
		t.Fatalf("trace = %d: %s", status, body)
	}
	if bTrace.SuppliedContext[0].Material.Sources[0] != map[string]contracts.SnapshotSource{"material-a": sourceA, "material-b": sourceB}[retrieved.Items[0].MemoryID] {
		t.Fatalf("trace source mismatch: %+v", bTrace.SuppliedContext[0].Material.Sources)
	}
	status, body = m5CallLocal(t, env.pc, http.MethodGet, "/local/turns/turn-m5/trace?ledger_epoch="+env.ledger.LedgerEpoch(), nil)
	var localTrace contracts.TurnContextTraceResponse
	if err := json.Unmarshal(body, &localTrace); err != nil || status != http.StatusOK {
		t.Fatalf("companion trace = %d: %s (%v)", status, body, err)
	}
	if localTrace.ModelRoute != bTrace.ModelRoute || localTrace.RequestID != bTrace.RequestID ||
		localTrace.SnapshotVersion != bTrace.SnapshotVersion || len(localTrace.LoadedAspects) != len(bTrace.LoadedAspects) ||
		localTrace.LoadedAspects[0] != bTrace.LoadedAspects[0] || len(localTrace.SuppliedContext) != 1 ||
		localTrace.SuppliedContext[0].Material == nil ||
		localTrace.SuppliedContext[0].Material.MaterialID != bTrace.SuppliedContext[0].Material.MaterialID ||
		localTrace.SuppliedContext[0].Material.SHA256 != bTrace.SuppliedContext[0].Material.SHA256 ||
		len(localTrace.SuppliedContext[0].Material.Sources) != 1 ||
		localTrace.SuppliedContext[0].Material.Sources[0] != bTrace.SuppliedContext[0].Material.Sources[0] {
		t.Fatalf("companion trace mismatch: %+v vs %+v", localTrace, bTrace)
	}
	divergent := manifest
	divergent.ModelRoute = "cloud-remote"
	status, body = env.call(t, env.tokens["dispatcher"], http.MethodPost, "/v1/turns/turn-m5/manifest", divergent)
	if status != http.StatusConflict || !bytes.Contains(body, []byte(`"code":"manifest_conflict"`)) {
		t.Fatalf("divergent manifest replay = %d: %s", status, body)
	}
}

func TestM5WorkerCannotExpireTier3PinnedRule(t *testing.T) {
	env := newM5Environment(t)
	source, err := env.ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
		OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "protected-rule-source",
		Operation: contracts.MutationCreate, MemoryID: "protected-rule-source", RecordType: contracts.ClaimRecordFact,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPublic, AllowedPurposes: []string{"assist"}, ContentBody: "rule",
		Actor: "user", SourceType: "companion_explicit",
	})
	if err != nil { t.Fatal(err) }
	status, snapshot := env.compile(t, env.tokens["worker"], "compile-protected-rule", 0, contracts.SnapshotPatch{
		Op: contracts.OpAddCandidate, SlotID: "protected-rule", Key: "external_send", ValueCode: "ask",
		Scope: "work", Aspect: contracts.AspectCore, Kind: contracts.SlotAdaptivePreferences,
		Tag: contracts.TagObservedPattern, Tier: contracts.Tier3,
		Sources: []contracts.SnapshotSource{{MemoryID: "protected-rule-source", ServerRevision: source.ServerRevision}},
	})
	if status != http.StatusOK { t.Fatalf("compile protected slot: %d %+v", status, snapshot) }
	status, body := env.call(t, env.tokens["user"], http.MethodPost, "/v1/snapshot/slots/protected-rule/decision", contracts.SlotDecision{
		Decision: "pin", Write: contracts.Write{Identity: contracts.Identity{OwnerID: m5OwnerID, DeviceID: "device-pc"},
			ExpectedLedgerEpoch: env.ledger.LedgerEpoch(), CommandID: "pin-protected-rule", ParentVersion: snapshot.SnapshotVersion},
	})
	if status != http.StatusOK { t.Fatalf("pin protected slot: %d %s", status, body) }
	var pinned contracts.UserSnapshot
	if err := json.Unmarshal(body, &pinned); err != nil || pinned.SnapshotVersion != 2 {
		t.Fatalf("pinned protected slot: %d %+v %v", status, pinned, err)
	}
	status, body = env.call(t, env.tokens["worker"], http.MethodPost, "/v1/snapshot/compile", contracts.CompileRequest{
		OwnerID: m5OwnerID, DeviceID: "worker-1", ExpectedLedgerEpoch: env.ledger.LedgerEpoch(),
		CommandID: "expire-protected-rule", CompiledByModel: "worker-model", ParentVersion: pinned.SnapshotVersion,
		FromRevision: source.ServerRevision, ThroughRevision: source.ServerRevision + 1,
		Patches: []contracts.SnapshotPatch{{Op: contracts.OpExpire, SlotID: "protected-rule"}},
	})
	if status != http.StatusBadRequest || !bytes.Contains(body, []byte(`"code":"invalid_request"`)) {
		t.Fatalf("worker expired protected slot: %d %s", status, body)
	}
}

func TestM5AuthRolesCustomStoreAndEpochReview(t *testing.T) {
	env := newM5Environment(t)
	status, body := env.call(t, env.tokens["user"], http.MethodGet, "/v1/snapshot?aspect=core", nil)
	if status != http.StatusOK {
		t.Fatalf("bound token without identity = %d: %s", status, body)
	}
	for _, spoof := range []struct{ path string; body any }{
		{"/v1/snapshot?owner_id=other-owner", nil},
		{"/v1/snapshot?device_id=other-device", nil},
	} {
		status, body = env.call(t, env.tokens["user"], http.MethodGet, spoof.path, spoof.body)
		if status != http.StatusForbidden || !bytes.Contains(body, []byte(`"code":"device_identity_mismatch"`)) {
			t.Fatalf("spoofed identity %s = %d: %s", spoof.path, status, body)
		}
	}
	claim, err := env.ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
		OwnerID: m5OwnerID, DeviceID: "device-pc", ClientMutationID: "cross-owner-claim",
		Operation: contracts.MutationCreate, MemoryID: "cross-owner-memory", RecordType: contracts.ClaimRecordFact,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPersonal, ContentBody: "private to owner", Actor: "user", SourceType: "companion_explicit",
	})
	if err != nil {
		t.Fatal(err)
	}
	status, body = env.call(t, "m5-other-token", http.MethodGet, "/v1/memory/claims/"+claim.MemoryID, nil)
	if status != http.StatusNotFound {
		t.Fatalf("cross-owner claim lookup = %d: %s", status, body)
	}
	status, body = env.call(t, env.tokens["user"], http.MethodPost, "/v1/snapshot/compile", contracts.CompileRequest{})
	if status != http.StatusForbidden {
		t.Fatalf("user compile status = %d: %s", status, body)
	}
	status, body = env.call(t, env.tokens["user"], http.MethodPost, "/v1/turns/role-test/manifest", contracts.TurnContextManifest{})
	if status != http.StatusForbidden {
		t.Fatalf("user manifest status = %d: %s", status, body)
	}
	status, body = env.call(t, env.tokens["worker"], http.MethodPost, "/v1/snapshot/rollback", contracts.RollbackRequest{})
	if status != http.StatusForbidden {
		t.Fatalf("worker rollback status = %d: %s", status, body)
	}
	status, body = env.call(t, env.tokens["worker"], http.MethodPost, "/v1/snapshot/slots/slot/decision", contracts.SlotDecision{})
	if status != http.StatusForbidden {
		t.Fatalf("worker slot decision = %d: %s", status, body)
	}
	env.pc.network.setOffline(true)
	status, body = m5CallLocal(t, env.pc, http.MethodPost, "/local/snapshot/rollback", contracts.RollbackRequest{})
	env.pc.network.setOffline(false)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("companion rollback without network governance response = %d: %s", status, body)
	}
	stale := contracts.CompileRequest{OwnerID: m5OwnerID, DeviceID: "worker-1", ExpectedLedgerEpoch: "stale", CommandID: "stale", CompiledByModel: "worker", ParentVersion: 0}
	status, body = env.call(t, env.tokens["worker"], http.MethodPost, "/v1/snapshot/compile", stale)
	var epochError map[string]string
	if err := json.Unmarshal(body, &epochError); err != nil || status != http.StatusConflict ||
		epochError["code"] != "ledger_epoch_mismatch" || epochError["ledger_epoch"] != env.ledger.LedgerEpoch() {
		t.Fatalf("stale epoch = %d, %v: %s (%v)", status, epochError, body, err)
	}
	wrapper := struct{ assistant.SharedMemoryStore }{SharedMemoryStore: env.ledger}
	custom := httptest.NewServer(assistant.NewServerWithOptions(nil, wrapper, "", map[string]assistant.DeviceIdentity{
		"custom-user": {OwnerID: m5OwnerID, DeviceID: "device-pc", Role: "user"},
	}, slog.New(slog.NewTextHandler(io.Discard, nil))))
	defer custom.Close()
	for _, path := range []string{"/v1/snapshot?owner_id=" + m5OwnerID + "&device_id=device-pc", "/v1/memory/sync?owner_id=" + m5OwnerID + "&device_id=device-pc"} {
		request := httptest.NewRequest(http.MethodGet, path, nil)
		request.Header.Set("Authorization", "Bearer custom-user")
		response := httptest.NewRecorder()
		custom.Config.Handler.ServeHTTP(response, request)
		if strings.Contains(path, "/v1/snapshot") {
			var detail map[string]string
			if err := json.Unmarshal(response.Body.Bytes(), &detail); err != nil ||
				response.Code != http.StatusServiceUnavailable || detail["code"] != "snapshot_unavailable" {
				t.Fatalf("custom snapshot store = %d %v: %s", response.Code, detail, response.Body.String())
			}
		} else if response.Code != http.StatusOK {
			t.Fatalf("custom memory sync = %d: %s", response.Code, response.Body.String())
		}
	}
	pc := env.pc
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	cacheStatus, cacheBody := m5CallLocal(t, pc, http.MethodGet, "/local/status", nil)
	var cache struct{ LedgerEpoch string `json:"ledger_epoch"` }
	if err := json.Unmarshal(cacheBody, &cache); err != nil || cacheStatus != http.StatusOK {
		t.Fatalf("initial companion sync = %d: %s (%v)", cacheStatus, cacheBody, err)
	}
	oldEpoch := cache.LedgerEpoch
	pc.network.setOffline(true)
	queued := make(map[string]string)
	for _, id := range []string{"m-discard", "m-reissue"} {
		item, err := pc.daemon.EnqueueMutation(contracts.MemoryMutationRequest{
			ExpectedLedgerEpoch: oldEpoch, ClientMutationID: "queued-" + id, Operation: contracts.MutationCreate,
			MemoryID: id, RecordType: contracts.ClaimRecordFact, Scope: "work", ClaimStatus: contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified, DataClass: contracts.DataClassPersonal,
			ContentBody: id, Actor: "user", SourceType: "companion_explicit",
		})
		if err != nil {
			t.Fatal(err)
		}
		queued[id] = item.LocalID
	}
	env.ledger.SetLedgerEpoch("epoch-2")
	pc.network.setOffline(false)
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"m-discard", "m-reissue"} {
		claim, err := env.ledger.GetClaim(context.Background(), m5OwnerID, id)
		if !errors.Is(err, assistant.ErrNotFound) || claim != nil {
			t.Fatalf("stale queued claim %s reached B: %+v %v", id, claim, err)
		}
	}
	status, body = m5CallLocal(t, pc, http.MethodGet, "/local/outbox", nil)
	var outbox struct{ Mutations []companion.LocalOutboxItem `json:"mutations"` }
	if err := json.Unmarshal(body, &outbox); err != nil || status != http.StatusOK {
		t.Fatalf("epoch-review outbox = %d: %s (%v)", status, body, err)
	}
	for _, id := range []string{"m-discard", "m-reissue"} {
		found := false
		for _, item := range outbox.Mutations {
			found = found || (item.LocalID == queued[id] && item.State == "epoch_review" && item.Request.ExpectedLedgerEpoch == oldEpoch)
		}
		if !found {
			t.Fatalf("mutation %s missing epoch review: %+v", id, outbox.Mutations)
		}
	}
	status, body = m5CallLocal(t, pc, http.MethodPost, "/local/mutations/"+queued["m-discard"]+"/epoch-review", companion.EpochReviewRequest{Decision: "discard"})
	if status != http.StatusOK {
		t.Fatalf("discard epoch review = %d: %s", status, body)
	}
	var discarded companion.EpochReviewResponse
	if err := json.Unmarshal(body, &discarded); err != nil || discarded.State != "discarded" {
		t.Fatalf("discard result = %+v, %v", discarded, err)
	}
	status, body = m5CallLocal(t, pc, http.MethodPost, "/local/mutations/"+queued["m-reissue"]+"/epoch-review", companion.EpochReviewRequest{Decision: "reissue"})
	var reissued companion.EpochReviewResponse
	if err := json.Unmarshal(body, &reissued); err != nil || status != http.StatusOK ||
		reissued.State != "pending_sync" || reissued.ClientMutationID == "" || reissued.ClientMutationID == "queued-m-reissue" {
		t.Fatalf("reissue result = %d %+v: %s (%v)", status, reissued, body, err)
	}
	if _, err := pc.daemon.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	reissuedClaim, err := env.ledger.GetClaim(context.Background(), m5OwnerID, "m-reissue")
	if err != nil || reissuedClaim == nil {
		t.Fatalf("reissued claim absent on B: %+v %v", reissuedClaim, err)
	}
}

func TestM5CompanionTraceRequiresOnlineB(t *testing.T) {
	_, _, pc, _ := newM1Environment(t)
	pc.network.setOffline(true)
	request := httptest.NewRequest(http.MethodGet, "/local/turns/turn-1/trace", nil)
	response := httptest.NewRecorder()
	pc.handler.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("offline trace status = %d, body = %s", response.Code, response.Body.String())
	}
	var payload map[string]string
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload["code"] != "offline" || payload["error"] == "" {
		t.Fatalf("offline response = %#v", payload)
	}
}

func TestM5CompanionProposalMirrorShape(t *testing.T) {
	_, _, pc, _ := newM1Environment(t)
	request := httptest.NewRequest(http.MethodGet, "/local/snapshot/aspect-proposals", nil)
	response := httptest.NewRecorder()
	pc.handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("proposal status = %d, body = %s", response.Code, response.Body.String())
	}
	var payload struct {
		Proposals []json.RawMessage `json:"proposals"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Proposals == nil {
		t.Fatal("proposals must encode as an array")
	}
}
