package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

type governanceFixture struct {
	ledger       *assistant.MemoryLedger
	daemon       *companion.Daemon
	store        *companion.LocalStore
	companionURL string
	b            *httptest.Server
}

func newGovernanceFixture(t *testing.T) governanceFixture {
	t.Helper()
	ledger := assistant.NewMemoryLedger()
	const token = "synthetic" + "-device-token"
	core := assistant.NewServerWithOptions(assistant.NewMemoryStore(), ledger, "", map[string]assistant.DeviceIdentity{
		token: {OwnerID: "owner", DeviceID: "caller", Role: "user"},
	}, nil)
	b := httptest.NewServer(core)
	t.Cleanup(b.Close)
	dir := t.TempDir()
	store, err := companion.NewLocalStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := companion.Config{ServerURL: b.URL, OwnerID: "owner", DeviceID: "caller", StateDir: dir}
	daemon := companion.NewDaemon(cfg, store, companion.NewClient(b.URL, token, time.Second))
	companionURL, _ := inspectionServer(t, companion.NewServer(daemon))
	return governanceFixture{ledger: ledger, daemon: daemon, store: store, companionURL: companionURL, b: b}
}

func compileGovernanceCandidate(t *testing.T, ledger *assistant.MemoryLedger, slotID string, parentVersion int64) contracts.UserSnapshot {
	t.Helper()
	source, err := ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
		OwnerID: "owner", DeviceID: "worker", ClientMutationID: slotID + "-source", SchemaVersion: "1",
		Operation: contracts.MutationCreate, MemoryID: slotID + "-memory", RecordType: contracts.ClaimRecordPreference,
		Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
		DataClass: contracts.DataClassPublic, ContentType: "text/plain", ContentBody: "evidence", Actor: "user",
		SourceType: "conversation", SourceID: "session", AllowedPurposes: []string{"assist"},
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := ledger.Compile(context.Background(), contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: ledger.LedgerEpoch(),
		CommandID: "compile-" + slotID, CompiledByModel: "fixture", ParentVersion: parentVersion,
		FromRevision: 0, ThroughRevision: source.ServerRevision,
		Patches: []contracts.SnapshotPatch{{
			Op: contracts.OpAddCandidate, SlotID: slotID, Key: "layout", ValueCode: "compact", Scope: "work",
			Aspect: contracts.AspectWork, Kind: contracts.SlotAdaptivePreferences, Tag: contracts.TagObservedPattern,
			Tier: contracts.Tier1, Sources: []contracts.SnapshotSource{{MemoryID: source.MemoryID, ServerRevision: source.ServerRevision}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestGovernanceSnapshotSlotDecisions(t *testing.T) {
	for _, decision := range []string{"adopt", "pin", "reject"} {
		t.Run(decision, func(t *testing.T) {
			fixture := newGovernanceFixture(t)
			created := compileGovernanceCandidate(t, fixture.ledger, "slot-"+decision, 0)
			args := []string{"snapshot", "decide", "--companion-url", fixture.companionURL, "--slot", created.Slots[0].SlotID,
				"--decision", decision, "--parent-version", strconv.FormatInt(created.SnapshotVersion, 10),
				"--expected-ledger-epoch", fixture.ledger.LedgerEpoch(), "--command-id", "decision-" + decision}
			got := companionJSON[contracts.UserSnapshot](t, args...)
			if got.SnapshotVersion != created.SnapshotVersion+1 {
				t.Fatalf("decision snapshot = %+v", got)
			}
			replayed := companionJSON[contracts.UserSnapshot](t, args...)
			if replayed.SnapshotVersion != got.SnapshotVersion {
				t.Fatalf("idempotent replay = %+v, want %+v", replayed, got)
			}
			companionFailure(t, "409 Conflict", "snapshot", "decide", "--companion-url", fixture.companionURL,
				"--slot", created.Slots[0].SlotID, "--decision", "adopt", "--parent-version", "0", "--command-id", "stale")
			fixture.b.Close()
			companionFailure(t, "503 Service Unavailable", "snapshot", "decide", "--companion-url", fixture.companionURL,
				"--slot", created.Slots[0].SlotID, "--decision", "adopt", "--parent-version", "0", "--command-id", "offline")
		})
	}
}

func TestGovernanceSnapshotProposalDecisions(t *testing.T) {
	for _, decision := range []string{"confirm", "reject"} {
		t.Run(decision, func(t *testing.T) {
			fixture := newGovernanceFixture(t)
			proposal, err := fixture.ledger.Compile(context.Background(), contracts.CompileRequest{
				OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: fixture.ledger.LedgerEpoch(),
				CommandID: "propose-" + decision, CompiledByModel: "fixture",
				Patches: []contracts.SnapshotPatch{{Op: contracts.OpProposeNewAspect, SlotID: "proposal-" + decision, Aspect: contracts.AspectID("finance")}},
			})
			if err != nil {
				t.Fatal(err)
			}
			got := companionJSON[contracts.UserSnapshot](t, "snapshot", "decide", "--companion-url", fixture.companionURL,
				"--proposal", "proposal-"+decision, "--decision", decision,
				"--parent-version", strconv.FormatInt(proposal.SnapshotVersion, 10), "--expected-ledger-epoch", fixture.ledger.LedgerEpoch())
			if got.SnapshotVersion != proposal.SnapshotVersion+1 {
				t.Fatalf("proposal decision = %+v", got)
			}
			code, _, _ := companionCLI("snapshot", "get", "--companion-url", fixture.companionURL, "--role", "finance")
			if decision == "confirm" && code != 0 {
				t.Fatal("confirmed aspect was not readable")
			}
			if decision == "reject" && code == 0 {
				t.Fatal("rejected aspect unexpectedly readable")
			}
		})
	}
}

func TestGovernanceSnapshotRollback(t *testing.T) {
	fixture := newGovernanceFixture(t)
	first, err := fixture.ledger.Compile(context.Background(), contracts.CompileRequest{
		OwnerID: "owner", DeviceID: "worker", ExpectedLedgerEpoch: fixture.ledger.LedgerEpoch(), CommandID: "first", CompiledByModel: "fixture",
	})
	if err != nil {
		t.Fatal(err)
	}
	second := compileGovernanceCandidate(t, fixture.ledger, "rollback-slot", first.SnapshotVersion)
	restored := companionJSON[contracts.UserSnapshot](t, "snapshot", "rollback", "--companion-url", fixture.companionURL,
		"--target-version", strconv.FormatInt(first.SnapshotVersion, 10), "--parent-version", strconv.FormatInt(second.SnapshotVersion, 10),
		"--expected-ledger-epoch", fixture.ledger.LedgerEpoch(), "--command-id", "rollback-1")
	if len(restored.Slots) != 0 || restored.SnapshotVersion != second.SnapshotVersion+1 {
		t.Fatalf("rollback = %+v", restored)
	}
	companionFailure(t, "409 Conflict", "snapshot", "rollback", "--companion-url", fixture.companionURL,
		"--target-version", "0", "--parent-version", "1", "--command-id", "stale-rollback")
	fixture.b.Close()
	companionFailure(t, "503 Service Unavailable", "snapshot", "rollback", "--companion-url", fixture.companionURL,
		"--target-version", "1", "--parent-version", strconv.FormatInt(restored.SnapshotVersion, 10), "--command-id", "offline-rollback")
}

func seedEpochReview(t *testing.T, fixture governanceFixture, request contracts.MemoryMutationRequest) companion.LocalOutboxItem {
	t.Helper()
	item, err := fixture.daemon.EnqueueMutation(request)
	if err != nil {
		t.Fatal(err)
	}
	items, err := fixture.store.LoadOutbox()
	if err != nil {
		t.Fatal(err)
	}
	for i := range items {
		if items[i].LocalID == item.LocalID {
			items[i].State = "epoch_review"
		}
	}
	if err := fixture.store.SaveOutbox(items); err != nil {
		t.Fatal(err)
	}
	return item
}

func TestGovernanceEpochDiscard(t *testing.T) {
	for _, command := range [][]string{{"epoch", "review", "--decision", "discard"}, {"epoch", "discard"}} {
		fixture := newGovernanceFixture(t)
		item := seedEpochReview(t, fixture, contracts.MemoryMutationRequest{Operation: contracts.MutationCreate, Scope: "work", ContentBody: "discard"})
		args := append([]string{}, command...)
		args = append(args, "--companion-url", fixture.companionURL, item.LocalID)
		got := companionJSON[companion.EpochReviewResponse](t, args...)
		if got.State != "discarded" || got.ClientMutationID != item.ClientMutationID {
			t.Fatalf("discard = %+v", got)
		}
	}
}

func TestGovernanceEpochReissue(t *testing.T) {
	t.Run("create", func(t *testing.T) {
		for _, command := range [][]string{{"epoch", "review", "--decision", "reissue"}, {"epoch", "reissue"}} {
			fixture := newGovernanceFixture(t)
			item := seedEpochReview(t, fixture, contracts.MemoryMutationRequest{Operation: contracts.MutationCreate, Scope: "work", ContentBody: "reissue"})
			args := append([]string{}, command...)
			args = append(args, "--companion-url", fixture.companionURL, item.LocalID)
			got := companionJSON[companion.EpochReviewResponse](t, args...)
			if got.State != "pending_sync" || strings.TrimSpace(got.ClientMutationID) == "" {
				t.Fatalf("reissue = %+v", got)
			}
		}
	})
	t.Run("correct", func(t *testing.T) {
		fixture := newGovernanceFixture(t)
		created, err := fixture.ledger.ApplyMutation(context.Background(), contracts.MemoryMutationRequest{
			OwnerID: "owner", DeviceID: "caller", ClientMutationID: "existing", SchemaVersion: "1",
			Operation: contracts.MutationCreate, MemoryID: "existing", RecordType: contracts.ClaimRecordFact,
			Scope: "work", ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyObserved,
			DataClass: contracts.DataClassPersonal, ContentType: "text/plain", ContentBody: "before", Actor: "user",
			SourceType: "conversation",
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fixture.daemon.SyncNow(context.Background()); err != nil {
			t.Fatal(err)
		}
		item := seedEpochReview(t, fixture, contracts.MemoryMutationRequest{
			Operation: contracts.MutationCorrect, MemoryID: created.MemoryID, BaseRevision: created.ServerRevision,
			Scope: "work", ContentBody: "after",
		})
		base := []string{"epoch", "reissue", "--companion-url", fixture.companionURL}
		companionFailure(t, "400 Bad Request", append(append([]string{}, base...), "--base-revision", "99", item.LocalID)...)
		got := companionJSON[companion.EpochReviewResponse](t, append(append([]string{}, base...), "--base-revision", "1", item.LocalID)...)
		if got.State != "pending_sync" {
			t.Fatalf("correct reissue = %+v", got)
		}
		companionFailure(t, "404 Not Found", "epoch", "discard", "--companion-url", fixture.companionURL, "unknown")
	})
}

func governanceValidArgs(local string) [][]string {
	return [][]string{
		{"snapshot", "decide", "--companion-url", local, "--slot", "slot", "--decision", "adopt", "--parent-version", "0"},
		{"snapshot", "rollback", "--companion-url", local, "--target-version", "0", "--parent-version", "1"},
		{"epoch", "discard", "--companion-url", local, "mutation"},
		{"epoch", "reissue", "--companion-url", local, "mutation"},
	}
}

func TestGovernanceValidationBeforeHTTP(t *testing.T) {
	local, hits := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{}`)
	}))
	cases := [][]string{
		{"snapshot", "decide", "--companion-url", local, "--decision", "adopt", "--parent-version", "0"},
		{"snapshot", "decide", "--companion-url", local, "--slot", "a", "--proposal", "b", "--decision", "adopt", "--parent-version", "0"},
		{"snapshot", "decide", "--companion-url", local, "--slot=", "--proposal", "b", "--decision", "confirm", "--parent-version", "0"},
		{"snapshot", "decide", "--companion-url", local, "--slot", "a", "--decision", "confirm", "--parent-version", "0"},
		{"snapshot", "decide", "--companion-url", local, "--proposal", "a", "--decision", "adopt", "--parent-version", "0"},
		{"snapshot", "decide", "--companion-url", local, "--slot", "a", "--decision", "adopt"},
		{"snapshot", "decide", "--companion-url", local, "--slot", "a", "--decision", "adopt", "--parent-version", "-1"},
		{"snapshot", "decide", "--companion-url", local, "--slot", "a", "--decision", "adopt", "--parent-version", "9223372036854775807"},
		{"snapshot", "decide", "--companion-url", local, "--slot", "a", "--decision", "adopt", "--parent-version=0", "extra"},
		{"snapshot", "decide", "--companion-url", local, "--slot", "a", "--decision", "adopt", "--parent-version=0", "--expected-ledger-epoch="},
		{"snapshot", "decide", "--companion-url", local, "--slot", "a", "--decision", "adopt", "--parent-version=0", "--command-id="},
		{"snapshot", "rollback", "--companion-url", local, "--parent-version", "1"},
		{"snapshot", "rollback", "--companion-url", local, "--target-version", "-1", "--parent-version", "1"},
		{"snapshot", "rollback", "--companion-url", local, "--target-version", "1", "--parent-version", "1"},
		{"snapshot", "rollback", "--companion-url", local, "--target-version", "0", "--parent-version", "0"},
		{"snapshot", "rollback", "--companion-url", local, "--target-version", "0", "--parent-version", "9223372036854775807"},
		{"epoch", "review", "--companion-url", local, "--decision", "discard", "--base-revision", "1", "mutation"},
		{"epoch", "review", "--companion-url", local, "--decision", "other", "mutation"},
		{"epoch", "review", "--companion-url", local, "mutation"},
		{"epoch", "reissue", "--companion-url", local, "--base-revision", "-1", "mutation"},
		{"epoch", "discard", "--companion-url", local, "--base-revision", "1", "mutation"},
		{"epoch", "discard", "--companion-url", local},
		{"epoch", "discard", "--companion-url", local, "one", "two"},
	}
	for _, id := range []string{"..", "../x", "a/b", "a?b", "a%2fb", "a#b", " a", "a ", strings.Repeat("a", 129)} {
		cases = append(cases,
			[]string{"snapshot", "decide", "--companion-url", local, "--slot", id, "--decision", "adopt", "--parent-version", "0"},
			[]string{"snapshot", "decide", "--companion-url", local, "--proposal", id, "--decision", "confirm", "--parent-version", "0"},
			[]string{"epoch", "discard", "--companion-url", local, id})
	}
	for _, args := range cases {
		code, stdout, _ := companionCLI(args...)
		if code == 0 || stdout != "" {
			t.Fatalf("invalid input succeeded: %q", args)
		}
	}
	for _, args := range governanceValidArgs(local) {
		withToken := append(append([]string{}, args[:2]...), "--token=synthetic-fixture")
		withToken = append(withToken, args[2:]...)
		companionFailure(t, "invalid flags", withToken...)
	}
	for _, rawURL := range []string{
		"http://example.invalid", "http://user@127.0.0.1", "http://127.0.0.1?x=1", "http://127.0.0.1#x", "http://127.0.0.1/path",
	} {
		for _, args := range governanceValidArgs(local) {
			for i := range args {
				if args[i] == "--companion-url" {
					args[i+1] = rawURL
				}
			}
			code, _, _ := companionCLI(args...)
			if code == 0 {
				t.Fatalf("unsafe URL succeeded: %s", rawURL)
			}
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("invalid input triggered %d HTTP requests", hits.Load())
	}
	code, stdout, stderr := companionCLI("snapshot", "decide", "--companion-url", local, "--slot=", "--decision", "adopt", "--parent-version", "0")
	if code == 0 || stdout != "" || !strings.Contains(stderr, "invalid --slot") || hits.Load() != 0 {
		t.Fatalf("empty slot: exit=%d stdout=%q stderr=%q hits=%d", code, stdout, stderr, hits.Load())
	}
	code, stdout, stderr = companionCLI("epoch", "--help")
	if code != 0 || stdout != "" || !strings.Contains(stderr, "epoch") {
		t.Fatalf("epoch help: exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}

func TestGovernanceSuppressesProxiedAuthorizationEcho(t *testing.T) {
	const token = "synthetic" + "-device-token"
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Authorization: "+r.Header.Get("Authorization"), http.StatusUnauthorized)
	}))
	defer b.Close()
	dir := t.TempDir()
	store, err := companion.NewLocalStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := companion.Config{ServerURL: b.URL, OwnerID: "owner", DeviceID: "caller", StateDir: dir}
	daemon := companion.NewDaemon(cfg, store, companion.NewClient(b.URL, token, time.Second))
	local, _ := inspectionServer(t, companion.NewServer(daemon))
	for _, args := range [][]string{
		{"snapshot", "decide", "--companion-url", local, "--slot", "slot", "--decision", "adopt", "--parent-version", "0", "--expected-ledger-epoch", "epoch"},
		{"snapshot", "rollback", "--companion-url", local, "--target-version", "0", "--parent-version", "1", "--expected-ledger-epoch", "epoch"},
	} {
		checkInspectionUnauthorized(t, token, args)
	}
}

func governanceResponseArgs(command, local string) []string {
	switch command {
	case "snapshot decide":
		return []string{"snapshot", "decide", "--companion-url", local, "--slot", "slot", "--decision", "adopt", "--parent-version", "0"}
	case "snapshot rollback":
		return []string{"snapshot", "rollback", "--companion-url", local, "--target-version", "0", "--parent-version", "1"}
	default:
		return []string{"epoch", "discard", "--companion-url", local, "mutation"}
	}
}

func TestGovernanceCompanionRejectsRedirectsAndOversizedResponse(t *testing.T) {
	var redirected int
	recorder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected++
		_, _ = io.WriteString(w, `{"state":"discarded","client_mutation_id":"mutation"}`)
	}))
	defer recorder.Close()
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, recorder.URL, status)
		}))
		dir := t.TempDir()
		store, err := companion.NewLocalStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		custom := &http.Client{Timeout: time.Second}
		var client *companion.Client
		if status == http.StatusPermanentRedirect {
			client = companion.NewClient(b.URL, "synthetic"+"-fixture", time.Second, custom)
			if custom.CheckRedirect != nil {
				t.Fatal("NewClient mutated caller-supplied http.Client")
			}
		} else {
			client = companion.NewClient(b.URL, "synthetic"+"-fixture", time.Second)
		}
		daemon := companion.NewDaemon(companion.Config{ServerURL: b.URL, OwnerID: "owner", DeviceID: "caller", StateDir: dir}, store, client)
		local, _ := inspectionServer(t, companion.NewServer(daemon))
		companionFailure(t, strconv.Itoa(status), governanceResponseArgs("snapshot decide", local)...)
		b.Close()
	}
	if redirected != 0 {
		t.Fatalf("redirect target received %d requests", redirected)
	}

	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		const snapshot = `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":0,"snapshot_version":1,"base_revision":0,"slots":[]}`
		_, _ = io.WriteString(w, snapshot)
		_, _ = io.WriteString(w, strings.Repeat(" ", (2<<20)-len(snapshot)))
		_, _ = io.WriteString(w, `{}`)
	}))
	defer b.Close()
	dir := t.TempDir()
	store, err := companion.NewLocalStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	daemon := companion.NewDaemon(companion.Config{ServerURL: b.URL, OwnerID: "owner", DeviceID: "caller", StateDir: dir}, store,
		companion.NewClient(b.URL, "synthetic"+"-fixture", time.Second))
	local, _ := inspectionServer(t, companion.NewServer(daemon))
	companionFailure(t, "503 Service Unavailable", governanceResponseArgs("snapshot decide", local)...)
}

func TestGovernanceRequiresHTTP200(t *testing.T) {
	for _, status := range []int{http.StatusCreated, http.StatusAccepted} {
		for _, command := range []string{"snapshot decide", "snapshot rollback", "epoch discard", "epoch reissue"} {
			body := `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":0,"snapshot_version":1,"base_revision":0,"slots":[]}`
			if command == "snapshot rollback" {
				body = `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":1,"snapshot_version":2,"base_revision":0,"slots":[]}`
			} else if strings.HasPrefix(command, "epoch") {
				body = `{"state":"discarded","client_mutation_id":"mutation"}`
				if command == "epoch reissue" {
					body = `{"state":"pending_sync","client_mutation_id":"mutation"}`
				}
			}
			local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = io.WriteString(w, body)
			}))
			args := governanceResponseArgs(command, local)
			if command == "epoch reissue" {
				args = []string{"epoch", "reissue", "--companion-url", local, "mutation"}
			}
			companionFailure(t, strconv.Itoa(status), args...)
		}
	}
}

func TestGovernanceResponseValidation(t *testing.T) {
	validSnapshot := `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":0,"snapshot_version":1,"base_revision":0,"slots":[]}`
	validRollback := `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":1,"snapshot_version":2,"base_revision":0,"slots":[]}`
	cases := []struct{ command, body string }{
		{"snapshot decide", validSnapshot},
		{"snapshot rollback", validRollback},
		{"epoch discard", `{"state":"discarded","client_mutation_id":"mutation"}`},
	}
	t.Run("explicit zero parent version", func(t *testing.T) {
		local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, validSnapshot) }))
		code, stdout, stderr := companionCLI(governanceResponseArgs("snapshot decide", local)...)
		if code != 0 || stdout != validSnapshot || stderr != "" {
			t.Fatalf("explicit zero parent: exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	})
	for _, tc := range []struct{ name, command, body string }{
		{"missing parent version", "snapshot decide", `{"owner_id":"owner","ledger_epoch":"epoch","snapshot_version":1,"base_revision":0,"slots":[]}`},
		{"null parent version", "snapshot decide", `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":null,"snapshot_version":1,"base_revision":0,"slots":[]}`},
		{"parent version", "snapshot decide", `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":1,"snapshot_version":1,"base_revision":0,"slots":[]}`},
		{"snapshot version", "snapshot decide", `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":0,"snapshot_version":2,"base_revision":0,"slots":[]}`},
		{"ledger epoch", "snapshot decide", `{"owner_id":"owner","ledger_epoch":"other","parent_version":0,"snapshot_version":1,"base_revision":0,"slots":[]}`},
		{"rollback parent version", "snapshot rollback", `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":0,"snapshot_version":2,"base_revision":0,"slots":[]}`},
		{"rollback snapshot version", "snapshot rollback", `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":1,"snapshot_version":3,"base_revision":0,"slots":[]}`},
		{"rollback ledger epoch", "snapshot rollback", `{"owner_id":"owner","ledger_epoch":"other","parent_version":1,"snapshot_version":2,"base_revision":0,"slots":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tc.body) }))
			args := governanceResponseArgs(tc.command, local)
			if strings.Contains(tc.name, "ledger epoch") {
				args = append(args, "--expected-ledger-epoch", "epoch")
			}
			companionFailure(t, "unexpected JSON", args...)
		})
	}
	for _, tc := range cases {
		invalid := []string{"{", "null", "[]", "{}", `{"state":"discarded","STATE":"discarded","client_mutation_id":"mutation"}`}
		if tc.command == "epoch discard" {
			invalid = append(invalid, `{"state":"pending_sync","client_mutation_id":"mutation"}`, `{"state":"discarded","client_mutation_id":" "}`,
				`{"state":"discarded","state":"discarded","client_mutation_id":"mutation"}`)
		} else {
			invalid = append(invalid, `{"owner_id":"owner","ledger_epoch":"epoch","snapshot_version":0,"base_revision":0,"slots":null}`,
				`{"owner_id":"owner","LEDGER_EPOCH":"epoch","snapshot_version":0,"base_revision":0,"slots":[]}`)
		}
		for _, body := range invalid {
			local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }))
			companionFailure(t, "unexpected JSON", governanceResponseArgs(tc.command, local)...)
		}
	}
	local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"state":"discarded","client_mutation_id":"mutation"}`) }))
	companionFailure(t, "unexpected JSON", "epoch", "reissue", "--companion-url", local, "mutation")
}

func TestGovernanceVerbatimJSONAndTransportLimits(t *testing.T) {
	for _, tc := range []struct {
		args func(string) []string
		body string
	}{
		{
			func(local string) []string {
				return []string{"snapshot", "decide", "--companion-url", local, "--slot", "slot", "--decision", "adopt", "--parent-version", "9007199254740992"}
			},
			`{"owner_id":"owner","ledger_epoch":"epoch","parent_version":9007199254740992,"snapshot_version":9007199254740993,"base_revision":9007199254740993,"slots":[],"additive":{"large":9007199254740993}}`,
		},
		{
			func(local string) []string { return governanceResponseArgs("epoch discard", local) },
			`{"state":"discarded","client_mutation_id":"mutation","large":9007199254740993}`,
		},
	} {
		local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tc.body) }))
		code, stdout, stderr := companionCLI(tc.args(local)...)
		if code != 0 || stdout != tc.body || stderr != "" {
			t.Fatalf("verbatim response: exit=%d stdout=%q stderr=%q", code, stdout, stderr)
		}
	}
	local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"state":"discarded","client_mutation_id":"mutation","padding":"`)
		_, _ = io.CopyN(w, strings.NewReader(strings.Repeat("x", 2<<20)), 2<<20)
		_, _ = io.WriteString(w, `"}`)
	}))
	companionFailure(t, "exceeds", governanceResponseArgs("epoch discard", local)...)
	for _, status := range []int{http.StatusNoContent, http.StatusFound} {
		local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
		companionFailure(t, fmt.Sprintf("%d", status), governanceResponseArgs("epoch discard", local)...)
	}
	local, _ = inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":9007199254740992,"snapshot_version":9007199254740993,"base_revision":0,"slots":[]}`)
	}))
	code, stdout, stderr := companionCLI("snapshot", "decide", "--companion-url", local, "--slot", "slot", "--decision", "adopt", "--parent-version", "9007199254740992")
	if code != 0 || stdout == "" || stderr != "" {
		t.Fatalf("large parent version: exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}

func TestGovernanceHelp(t *testing.T) {
	for _, args := range [][]string{{"epoch", "--help"}, {"epoch", "-h"}, {"snapshot", "decide", "--help"}, {"snapshot", "rollback", "-h"}, {"epoch", "review", "--help"}, {"epoch", "discard", "--help"}, {"epoch", "reissue", "--help"}} {
		code, stdout, stderr := companionCLI(args...)
		if code != 0 || stdout != "" || !strings.Contains(stderr, "Usage") {
			t.Fatalf("help failed: %q (exit=%d stdout=%q stderr=%q)", args, code, stdout, stderr)
		}
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--help"}, &stdout, &stderr); code != 0 {
		t.Fatal("global help failed")
	}
	for _, command := range []string{"snapshot decide", "snapshot rollback", "epoch review", "epoch discard", "epoch reissue"} {
		if !strings.Contains(stdout.String(), command) {
			t.Errorf("help missing %q", command)
		}
	}
}

func TestGovernanceRequestWireShape(t *testing.T) {
	var paths []string
	var bodies []map[string]json.RawMessage
	local, _ := inspectionServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		bodies = append(bodies, body)
		if r.URL.Path == "/local/mutations/mutation/epoch-review" {
			_, _ = io.WriteString(w, `{"state":"pending_sync","client_mutation_id":"mutation"}`)
			return
		}
		parentVersion := 0
		if r.URL.Path == "/local/snapshot/rollback" {
			parentVersion = 1
		}
		_, _ = fmt.Fprintf(w, `{"owner_id":"owner","ledger_epoch":"epoch","parent_version":%d,"snapshot_version":%d,"base_revision":0,"slots":[]}`, parentVersion, parentVersion+1)
	}))
	for _, args := range [][]string{
		{"snapshot", "decide", "--companion-url", local, "--slot", "slot", "--decision", "pin", "--parent-version", "0", "--command-id", "cmd"},
		{"snapshot", "decide", "--companion-url", local, "--proposal", "proposal", "--decision", "confirm", "--parent-version", "0"},
		{"snapshot", "rollback", "--companion-url", local, "--target-version", "0", "--parent-version", "1"},
		{"epoch", "reissue", "--companion-url", local, "--base-revision", "2", "mutation"},
	} {
		code, _, stderr := companionCLI(args...)
		if code != 0 {
			t.Fatal(stderr)
		}
	}
	wantPaths := []string{"/local/snapshot/slots/slot/decision", "/local/snapshot/aspect-proposals/proposal", "/local/snapshot/rollback", "/local/mutations/mutation/epoch-review"}
	for i, path := range wantPaths {
		if paths[i] != path {
			t.Errorf("path[%d] = %q", i, paths[i])
		}
	}
	for _, key := range []string{"write", "slot_id", "decision"} {
		if _, ok := bodies[0][key]; !ok {
			t.Errorf("slot request missing %s", key)
		}
	}
	if string(bodies[3]["base_revision"]) != "2" {
		t.Errorf("epoch base_revision = %s", bodies[3]["base_revision"])
	}
}

