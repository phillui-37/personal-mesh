package companion

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestScopedMemoryState(t *testing.T) {
	dir := t.TempDir()
	profile := StateProfile{"https://example.org", "owner", "device"}
	_, err := NewScopedLocalStore(dir, StateProfile{" https://example.org/// ", " owner ", " device "})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "profile.json"))
	if err != nil {
		t.Fatal(err)
	}
	var stored StateProfile
	if err := json.Unmarshal(data, &stored); err != nil || stored != profile {
		t.Fatalf("stored profile = %#v, err = %v", stored, err)
	}
	if _, err := NewScopedLocalStore(dir, profile); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{"outbox.json": "[{}]", "cache.json": "{ }", "profile.json": string(data)}
	for _, name := range []string{"outbox.json", "cache.json"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(files[name]), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, other := range []StateProfile{
		{"https://other.example", profile.OwnerID, profile.DeviceID},
		{profile.ServerURL, "other", profile.DeviceID},
		{profile.ServerURL, profile.OwnerID, "other"},
	} {
		if _, err := NewScopedLocalStore(dir, other); !errors.Is(err, ErrStateProfileMismatch) {
			t.Fatalf("open with %#v: %v", other, err)
		}
		for name, want := range files {
			got, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil || string(got) != want {
				t.Fatalf("%s changed: %q, %v", name, got, err)
			}
		}
	}
}

func TestLegacyMemoryStateRequiresAdoption(t *testing.T) {
	for _, name := range []string{"outbox.json", "cache.json", "candidates.json"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			profile := StateProfile{"https://example.org", "owner", "device"}
			if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := NewScopedLocalStore(dir, profile); !errors.Is(err, ErrUnscopedLegacyState) {
				t.Fatalf("open legacy state: %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, "profile.json")); !os.IsNotExist(err) {
				t.Fatalf("expected absent binding: %v", err)
			}
			s, err := NewLocalStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.AdoptLegacyProfile(profile); err != nil {
				t.Fatal(err)
			}
			other := profile
			other.OwnerID = "other"
			if err := s.AdoptLegacyProfile(other); !errors.Is(err, ErrStateProfileMismatch) {
				t.Fatalf("reassign legacy state: %v", err)
			}
			if _, err := NewScopedLocalStore(dir, profile); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (roundTrip roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return roundTrip(request)
}

func testDaemon(t *testing.T, client *Client) *Daemon {
	t.Helper()
	store, err := NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		ServerURL:      "http://127.0.0.1",
		OwnerID:        "owner-example",
		DeviceID:       "device-example",
		Actor:          "user",
		SyncIntervalMS: 1000,
		HTTPTimeoutMS:  1000,
		LogLevel:       "info",
	}
	if client == nil {
		client = NewClient(
			cfg.ServerURL,
			"test-token",
			0,
			&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("offline")
			})},
		)
	}
	return NewDaemon(cfg, store, client)
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	cfg := Config{
		ServerURL: "http://127.0.0.1:18080",
		OwnerID:   "owner-example",
		DeviceID:  "device-example",
		StateDir:  t.TempDir(),
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.ListenAddr != "127.0.0.1:18090" ||
		cfg.SyncIntervalMS <= 0 ||
		cfg.HTTPTimeoutMS <= 0 {
		t.Fatalf("defaults were not applied: %+v", cfg)
	}

	invalid := cfg
	invalid.ListenAddr = "0.0.0.0:18090"
	if err := invalid.Validate(); err == nil {
		t.Fatal("non-loopback bind should fail without explicit opt-in")
	}
	invalid = cfg
	invalid.OwnerID = ""
	if err := invalid.Validate(); err == nil {
		t.Fatal("missing owner_id should fail validation")
	}
}

func TestStoreAtomicPersistenceAndOfflineQueueReload(t *testing.T) {
	stateDir := t.TempDir()
	store, err := NewLocalStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	daemon := NewDaemon(testConfig(), store, offlineClient())
	item, err := daemon.EnqueueMutation(contracts.MemoryMutationRequest{
		Operation:   contracts.MutationCreate,
		Scope:       "personal",
		RecordType:  contracts.ClaimRecordFact,
		ContentBody: "persisted offline",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(item.ClientMutationID, "mut-") ||
		len(item.ClientMutationID) != len("mut-")+16 {
		t.Fatalf("unexpected mutation id %q", item.ClientMutationID)
	}
	if !strings.HasPrefix(item.Request.MemoryID, "mem-") {
		t.Fatalf("create did not receive stable memory id: %+v", item)
	}

	reloadedStore, err := NewLocalStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	reloaded, err := reloadedStore.LoadOutbox()
	if err != nil {
		t.Fatal(err)
	}
	if len(reloaded) != 1 ||
		reloaded[0].ClientMutationID != item.ClientMutationID ||
		reloaded[0].Request.MemoryID != item.Request.MemoryID {
		t.Fatalf("offline queue did not survive reload: %+v", reloaded)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "outbox.json.tmp")); !os.IsNotExist(err) {
		t.Fatalf("temporary persistence file remains: %v", err)
	}
}

func TestCacheResetClearsEpochBoundState(t *testing.T) {
	cache := DisposableCache{
		LedgerEpoch:    "epoch-old",
		CursorRevision: 12,
		LatestRevision: 15,
		Claims: map[string]contracts.SharedMemoryClaim{
			"memory-a": {MemoryID: "memory-a"},
		},
		Tombstones: map[string]contracts.MemoryTombstone{
			"memory-b": {MemoryID: "memory-b"},
		},
		Conflicts: []contracts.MemoryConflict{{ConflictID: "conflict-a"}},
		DeviceOutbox: []contracts.DeviceOutboxEvent{{
			EventSeq: 1,
			EventID:  "event-a",
		}},
	}
	cache.ResetForEpoch("epoch-new")
	if cache.LedgerEpoch != "epoch-new" ||
		cache.CursorRevision != 0 ||
		cache.LatestRevision != 0 ||
		len(cache.Claims) != 0 ||
		len(cache.Tombstones) != 0 ||
		len(cache.Conflicts) != 0 ||
		len(cache.DeviceOutbox) != 0 {
		t.Fatalf("epoch reset left stale state: %+v", cache)
	}
}

func TestSyncRebuildsOnEpochChangeAndRevisionRollback(t *testing.T) {
	for _, test := range []struct {
		name       string
		cacheEpoch string
		newEpoch   string
	}{
		{name: "epoch-change", cacheEpoch: "epoch-old", newEpoch: "epoch-new"},
		{name: "revision-rollback", cacheEpoch: "epoch-old", newEpoch: "epoch-old"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var requestedSince []string
			remote := httptest.NewServer(http.HandlerFunc(func(
				w http.ResponseWriter,
				r *http.Request,
			) {
				switch {
				case r.URL.Path == "/v1/memory/sync":
					requestedSince = append(requestedSince, r.URL.Query().Get("since_revision"))
					response := contracts.MemorySyncResponse{
						OwnerID:        "owner-example",
						DeviceID:       "device-example",
						CursorRevision: 3,
						LedgerEpoch:    test.newEpoch,
						LatestRevision: 3,
						Revisions: []contracts.SharedMemoryRevision{{
							ServerRevision:    3,
							MemoryID:          "memory-a",
							OwnerID:           "owner-example",
							SchemaVersion:     "1",
							Operation:         contracts.MutationCreate,
							RecordType:        contracts.ClaimRecordFact,
							Scope:             "personal",
							ClaimStatus:       contracts.ClaimSupported,
							VerificationState: contracts.VerifyUserVerified,
							DataClass:         contracts.DataClassPersonal,
							ContentType:       "text/plain",
							ContentBody:       "rebuilt claim",
							Actor:             "user",
							SourceDeviceID:    "device-example",
							SourceType:        "companion_explicit",
							RecordedAt:        time.Now().UTC(),
						}},
						Tombstones: []contracts.MemoryTombstone{},
					}
					_ = json.NewEncoder(w).Encode(response)
				case r.URL.Path == "/v1/memory/conflicts":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"conflicts": []contracts.MemoryConflict{},
					})
				case strings.HasSuffix(r.URL.Path, "/outbox"):
					_ = json.NewEncoder(w).Encode(map[string]any{
						"events": []contracts.DeviceOutboxEvent{},
					})
				default:
					http.NotFound(w, r)
				}
			}))
			defer remote.Close()

			store, err := NewLocalStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := store.SaveCache(DisposableCache{
				LedgerEpoch:    test.cacheEpoch,
				CursorRevision: 5,
				LatestRevision: 5,
				Claims: map[string]contracts.SharedMemoryClaim{
					"stale": {
						MemoryID:    "stale",
						ContentBody: "stale cache",
					},
				},
				Tombstones: map[string]contracts.MemoryTombstone{},
				Conflicts:  []contracts.MemoryConflict{},
			}); err != nil {
				t.Fatal(err)
			}
			client := NewClient(remote.URL, "", 0)
			daemon := NewDaemon(testConfig(), store, client)
			summary, err := daemon.SyncNow(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if !summary.CacheRebuilt {
				t.Fatalf("expected cache rebuild: %+v", summary)
			}
			if len(requestedSince) != 2 ||
				requestedSince[0] != "5" ||
				requestedSince[1] != "0" {
				t.Fatalf("sync cursors did not restart at zero: %v", requestedSince)
			}
			cache, err := store.LoadCache()
			if err != nil {
				t.Fatal(err)
			}
			if cache.CursorRevision != 3 ||
				cache.LedgerEpoch != test.newEpoch ||
				cache.Claims["memory-a"].ContentBody != "rebuilt claim" {
				t.Fatalf("cache was not rebuilt from remote revisions: %+v", cache)
			}
			if _, exists := cache.Claims["stale"]; exists {
				t.Fatal("stale cache entry survived rebuild")
			}
		})
	}
}

func TestCandidateConfirmAndDismiss(t *testing.T) {
	daemon := testDaemon(t, nil)
	candidate, err := daemon.AddCandidate(CandidateCard{
		RecordType:  contracts.ClaimRecordFact,
		Scope:       "personal",
		ContentBody: "inferred detail",
		DataClass:   contracts.DataClassPersonal,
		SourceType:  "assistant_inference",
	})
	if err != nil {
		t.Fatal(err)
	}
	confirmed, item, err := daemon.ConfirmCandidate(candidate.CandidateID, &CandidateCard{
		ContentBody: "verified detail",
	})
	if err != nil {
		t.Fatal(err)
	}
	if confirmed.Status != "confirmed" ||
		confirmed.LocalMutationID != item.ClientMutationID ||
		confirmed.MemoryID != item.Request.MemoryID ||
		item.Request.VerificationState != contracts.VerifyUserVerified ||
		item.Request.ContentBody != "verified detail" {
		t.Fatalf("candidate confirmation was not persisted: candidate=%+v item=%+v", confirmed, item)
	}

	dismissed, err := daemon.AddCandidate(CandidateCard{
		RecordType:  contracts.ClaimRecordFact,
		Scope:       "personal",
		ContentBody: "dismiss this",
		DataClass:   contracts.DataClassPersonal,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := daemon.DismissCandidate(dismissed.CandidateID); err != nil {
		t.Fatal(err)
	}
	candidates, err := daemon.store.LoadCandidates()
	if err != nil {
		t.Fatal(err)
	}
	foundDismissed := false
	for _, card := range candidates {
		if card.CandidateID == dismissed.CandidateID && card.Status == "dismissed" {
			foundDismissed = true
		}
	}
	if !foundDismissed {
		t.Fatalf("dismissed candidate was not saved: %+v", candidates)
	}
}

func TestConfirmCandidateReplay(t *testing.T) {
	addCandidate := func(t *testing.T, daemon *Daemon) CandidateCard {
		t.Helper()
		candidate, err := daemon.AddCandidate(CandidateCard{
			RecordType:  contracts.ClaimRecordFact,
			Scope:       "personal",
			ContentBody: "inferred detail",
			DataClass:   contracts.DataClassPersonal,
		})
		if err != nil {
			t.Fatal(err)
		}
		return candidate
	}
	assertSingleOutboxItem := func(t *testing.T, daemon *Daemon, item LocalOutboxItem) {
		t.Helper()
		items, err := daemon.store.LoadOutbox()
		if err != nil {
			t.Fatal(err)
		}
		if len(items) != 1 ||
			items[0].ClientMutationID != item.ClientMutationID ||
			items[0].Request.MemoryID != item.Request.MemoryID {
			t.Fatalf("unexpected outbox after replay: %+v", items)
		}
	}
	assertConfirmedCandidate := func(t *testing.T, daemon *Daemon, id string, item LocalOutboxItem) {
		t.Helper()
		candidates, err := daemon.store.LoadCandidates()
		if err != nil {
			t.Fatal(err)
		}
		for _, candidate := range candidates {
			if candidate.CandidateID != id {
				continue
			}
			if candidate.Status != "confirmed" ||
				candidate.LocalMutationID != item.ClientMutationID ||
				candidate.MemoryID != item.Request.MemoryID {
				t.Fatalf("candidate does not reference replayed mutation: %+v", candidate)
			}
			return
		}
		t.Fatalf("candidate %q not found", id)
	}

	t.Run("sequential double confirm", func(t *testing.T) {
		daemon := testDaemon(t, nil)
		candidate := addCandidate(t, daemon)
		confirmed, first, err := daemon.ConfirmCandidate(candidate.CandidateID, &CandidateCard{
			ContentBody: "first override",
		})
		if err != nil {
			t.Fatal(err)
		}
		replayed, second, err := daemon.ConfirmCandidate(candidate.CandidateID, &CandidateCard{
			ContentBody: "ignored second override",
		})
		if err != nil {
			t.Fatal(err)
		}
		if first.ClientMutationID != second.ClientMutationID ||
			first.Request.MemoryID != second.Request.MemoryID ||
			second.Request.ContentBody != "first override" ||
			replayed.ContentBody != confirmed.ContentBody {
			t.Fatalf("double confirm was not idempotent: first=%+v second=%+v", first, second)
		}
		assertSingleOutboxItem(t, daemon, first)
		assertConfirmedCandidate(t, daemon, candidate.CandidateID, first)
		if err := daemon.DismissCandidate(candidate.CandidateID); !errors.Is(err, ErrCandidateAlreadyConfirmed) {
			t.Fatalf("dismissing a confirmed candidate returned %v", err)
		}
		if err := daemon.store.SaveOutbox([]LocalOutboxItem{}); err != nil {
			t.Fatal(err)
		}
		_, missing, err := daemon.ConfirmCandidate(candidate.CandidateID, &CandidateCard{
			ContentBody: "ignored missing override",
		})
		if err != nil {
			t.Fatal(err)
		}
		if missing.ClientMutationID != first.ClientMutationID ||
			missing.Request.MemoryID != first.Request.MemoryID ||
			missing.State != "not_in_outbox" ||
			missing.Request.Actor != daemon.cfg.Actor ||
			missing.Request.ContentBody != "first override" {
			t.Fatalf("missing-outbox confirmation was not reconstructed honestly: %+v", missing)
		}
		cache, err := daemon.store.LoadCache()
		if err != nil {
			t.Fatal(err)
		}
		cache.Claims[first.Request.MemoryID] = contracts.SharedMemoryClaim{
			MemoryID:    first.Request.MemoryID,
			RecordType:  first.Request.RecordType,
			Scope:       first.Request.Scope,
			ContentBody: first.Request.ContentBody,
			DataClass:   first.Request.DataClass,
		}
		if err := daemon.store.SaveCache(cache); err != nil {
			t.Fatal(err)
		}
		_, synced, err := daemon.ConfirmCandidate(candidate.CandidateID, &CandidateCard{
			ContentBody: "ignored synced override",
		})
		if err != nil {
			t.Fatal(err)
		}
		if synced.ClientMutationID != first.ClientMutationID ||
			synced.Request.MemoryID != first.Request.MemoryID ||
			synced.State != "synced" ||
			synced.Request.Actor != daemon.cfg.Actor ||
			synced.Request.ContentBody != "first override" {
			t.Fatalf("synced confirmation was not reconstructed consistently: %+v", synced)
		}
		items, err := daemon.store.LoadOutbox()
		if err != nil {
			t.Fatal(err)
		}
		if len(items) != 0 {
			t.Fatalf("pruned confirmation appended a new outbox row: %+v", items)
		}
	})

	t.Run("crash between outbox and candidate saves preserves first edits and ignores wrong mutation", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := NewLocalStore(stateDir)
		if err != nil {
			t.Fatal(err)
		}
		daemon := NewDaemon(testConfig(), store, offlineClient())
		candidate := addCandidate(t, daemon)
		candidatePath := filepath.Join(stateDir, "candidates.json")
		pendingBytes, err := os.ReadFile(candidatePath)
		if err != nil {
			t.Fatal(err)
		}
		_, first, err := daemon.ConfirmCandidate(candidate.CandidateID, &CandidateCard{
			ContentBody: "edited on first confirm",
		})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(first.ClientMutationID, "mut-cand-") {
			t.Fatalf("expected dedicated candidate mutation prefix, got %q", first.ClientMutationID)
		}
		// Prepend an unrelated caller-supplied item sharing ClientMutationID but wrong MemoryID/SourceType.
		existing, err := store.LoadOutbox()
		if err != nil {
			t.Fatal(err)
		}
		decoy := LocalOutboxItem{
			LocalID:          first.ClientMutationID,
			ClientMutationID: first.ClientMutationID,
			State:            "pending_sync",
			Request: contracts.MemoryMutationRequest{
				ClientMutationID: first.ClientMutationID,
				Operation:        contracts.MutationCreate,
				MemoryID:         "mem-unrelated-decoy",
				ContentBody:      "decoy body",
				SourceType:       "companion_explicit",
			},
		}
		if err := store.SaveOutbox(append([]LocalOutboxItem{decoy}, existing...)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(candidatePath, pendingBytes, 0600); err != nil {
			t.Fatal(err)
		}

		reopenedStore, err := NewLocalStore(stateDir)
		if err != nil {
			t.Fatal(err)
		}
		reopened := NewDaemon(testConfig(), reopenedStore, offlineClient())
		recoveredCard, second, err := reopened.ConfirmCandidate(candidate.CandidateID, &CandidateCard{
			ContentBody: "ignored retry override",
		})
		if err != nil {
			t.Fatal(err)
		}
		if first.ClientMutationID != second.ClientMutationID ||
			first.Request.MemoryID != second.Request.MemoryID ||
			recoveredCard.ContentBody != "edited on first confirm" ||
			second.Request.ContentBody != "edited on first confirm" {
			t.Fatalf("crash recovery mismatch: first=%+v second=%+v card=%+v", first, second, recoveredCard)
		}
		assertConfirmedCandidate(t, reopened, candidate.CandidateID, first)
		// Confirmed replay must also ignore the decoy row with a different MemoryID.
		_, confirmedReplay, err := reopened.ConfirmCandidate(candidate.CandidateID, nil)
		if err != nil {
			t.Fatal(err)
		}
		if confirmedReplay.Request.MemoryID != first.Request.MemoryID {
			t.Fatalf("confirmed replay returned decoy item: %+v", confirmedReplay)
		}
	})

	t.Run("dismiss and sync during crash window reconcile instead of splitting state", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := NewLocalStore(stateDir)
		if err != nil {
			t.Fatal(err)
		}
		daemon := NewDaemon(testConfig(), store, offlineClient())
		candidate := addCandidate(t, daemon)
		candidatePath := filepath.Join(stateDir, "candidates.json")
		pendingBytes, err := os.ReadFile(candidatePath)
		if err != nil {
			t.Fatal(err)
		}
		_, first, err := daemon.ConfirmCandidate(candidate.CandidateID, &CandidateCard{
			ContentBody: "persisted before crash",
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(candidatePath, pendingBytes, 0600); err != nil {
			t.Fatal(err)
		}

		// Dismissing before crash recovery must reconcile to confirmed and refuse.
		if err := daemon.DismissCandidate(candidate.CandidateID); !errors.Is(err, ErrCandidateAlreadyConfirmed) {
			t.Fatalf("expected ErrCandidateAlreadyConfirmed during crash window, got %v", err)
		}
		assertConfirmedCandidate(t, daemon, candidate.CandidateID, first)
		cards, err := daemon.ListCandidates()
		if err != nil || len(cards) != 1 || cards[0].ContentBody != "persisted before crash" {
			t.Fatalf("dismiss reconciliation lost edited content: cards=%+v err=%v", cards, err)
		}

		// Simulate crash window again and run SyncNow before retry.
		if err := os.WriteFile(candidatePath, pendingBytes, 0600); err != nil {
			t.Fatal(err)
		}
		var pushed []contracts.MemoryMutationRequest
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/memory/mutations":
				var req contracts.MemoryMutationRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Errorf("decode mutation: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				pushed = append(pushed, req)
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(contracts.MemoryMutationReceipt{
					MemoryID:       req.MemoryID,
					ServerRevision: 1,
				})
			case "/v1/memory/sync":
				_ = json.NewEncoder(w).Encode(contracts.MemorySyncResponse{
					LedgerEpoch:    "epoch-1",
					LatestRevision: 1,
					CursorRevision: 1,
					Revisions: []contracts.SharedMemoryRevision{{
						ServerRevision:    1,
						MemoryID:          first.Request.MemoryID,
						OwnerID:           first.Request.OwnerID,
						SchemaVersion:     "1",
						RecordType:        first.Request.RecordType,
						Scope:             first.Request.Scope,
						ClaimStatus:       contracts.ClaimSupported,
						VerificationState: contracts.VerifyUserVerified,
						DataClass:         first.Request.DataClass,
						ContentBody:       first.Request.ContentBody,
						Actor:             first.Request.Actor,
						SourceDeviceID:    first.Request.DeviceID,
						SourceType:        first.Request.SourceType,
					}},
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
			}
		}))
		defer server.Close()

		syncCfg := testConfig()
		syncCfg.ServerURL = server.URL
		syncDaemon := NewDaemon(syncCfg, store, NewClient(syncCfg.ServerURL, "test-token", time.Second, server.Client()))
		if _, err := syncDaemon.SyncNow(context.Background()); err != nil {
			t.Fatalf("SyncNow failed: %v", err)
		}
		if len(pushed) != 1 || pushed[0].ClientMutationID != first.ClientMutationID {
			t.Fatalf("expected 1 pushed candidate mutation, got %+v", pushed)
		}
		assertConfirmedCandidate(t, syncDaemon, candidate.CandidateID, first)
		replayedCard, replayedItem, err := syncDaemon.ConfirmCandidate(candidate.CandidateID, &CandidateCard{
			ContentBody: "late override after sync",
		})
		if err != nil {
			t.Fatal(err)
		}
		if replayedCard.ContentBody != "persisted before crash" ||
			replayedItem.State != "synced" ||
			replayedItem.Request.Actor != syncCfg.Actor {
			t.Fatalf("post-sync replay mismatch: card=%+v item=%+v", replayedCard, replayedItem)
		}
		items, err := store.LoadOutbox()
		if err != nil || len(items) != 0 {
			t.Fatalf("post-sync replay should leave outbox empty, got %+v err=%v", items, err)
		}
	})

	t.Run("caller supplied memory_id and reserved prefix cannot break recovery or block unrelated sync", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := NewLocalStore(stateDir)
		if err != nil {
			t.Fatal(err)
		}
		daemon := NewDaemon(testConfig(), store, offlineClient())

		// 1. AddCandidate with caller-supplied MemoryID clears it so recovery/dismiss stay consistent.
		added, err := daemon.AddCandidate(CandidateCard{
			MemoryID:    "mem-caller-supplied",
			RecordType:  contracts.ClaimRecordFact,
			Scope:       "personal",
			ContentBody: "caller supplied memory_id",
			DataClass:   contracts.DataClassPersonal,
		})
		if err != nil {
			t.Fatal(err)
		}
		if added.MemoryID != "" || added.LocalMutationID != "" {
			t.Fatalf("AddCandidate retained caller-supplied IDs: %+v", added)
		}

		// 2. Even if a legacy pending candidate on disk has MemoryID set, crash recovery & dismiss handle it.
		candidatePath := filepath.Join(stateDir, "candidates.json")
		cards, err := store.LoadCandidates()
		if err != nil {
			t.Fatal(err)
		}
		cards[0].MemoryID = "mem-legacy-preset"
		if err := store.SaveCandidates(cards); err != nil {
			t.Fatal(err)
		}
		pendingBytes, err := os.ReadFile(candidatePath)
		if err != nil {
			t.Fatal(err)
		}
		_, first, err := daemon.ConfirmCandidate(added.CandidateID, &CandidateCard{
			ContentBody: "legacy confirmed override",
		})
		if err != nil {
			t.Fatal(err)
		}
		if first.Request.MemoryID != "mem-legacy-preset" {
			t.Fatalf("expected preset MemoryID on first confirm, got %+v", first)
		}
		if err := os.WriteFile(candidatePath, pendingBytes, 0600); err != nil {
			t.Fatal(err)
		}
		if err := daemon.DismissCandidate(added.CandidateID); !errors.Is(err, ErrCandidateAlreadyConfirmed) {
			t.Fatalf("expected ErrCandidateAlreadyConfirmed for preset-MemoryID crash window, got %v", err)
		}
		if err := os.WriteFile(candidatePath, pendingBytes, 0600); err != nil {
			t.Fatal(err)
		}
		recovered, second, err := daemon.ConfirmCandidate(added.CandidateID, &CandidateCard{
			ContentBody: "ignored second override",
		})
		if err != nil {
			t.Fatal(err)
		}
		if second.ClientMutationID != first.ClientMutationID ||
			second.Request.MemoryID != "mem-legacy-preset" ||
			recovered.ContentBody != "legacy confirmed override" {
			t.Fatalf("legacy preset recovery mismatch: card=%+v item=%+v", recovered, second)
		}
		assertSingleOutboxItem(t, daemon, first)

		// 3. Explicit mutations cannot claim the reserved mut-cand- namespace (daemon + HTTP 400).
		if _, err := daemon.EnqueueMutation(contracts.MemoryMutationRequest{
			ClientMutationID: first.ClientMutationID,
			Operation:        contracts.MutationCreate,
			ContentBody:      "hijack attempt",
		}); !errors.Is(err, ErrReservedMutationID) {
			t.Fatalf("expected ErrReservedMutationID, got %v", err)
		}
		rec := httptest.NewRecorder()
		NewServer(daemon).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/local/memories",
			strings.NewReader(`{"client_mutation_id":"`+first.ClientMutationID+`","operation":"create","content_body":"hijack"}`)))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for reserved client_mutation_id, got %d body=%s", rec.Code, rec.Body.String())
		}

		// 4. Corrupt candidates.json must NOT block SyncNow when outbox only holds explicit mutations.
		explicitDir := t.TempDir()
		explicitStore, err := NewLocalStore(explicitDir)
		if err != nil {
			t.Fatal(err)
		}
		var pushed int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/memory/mutations":
				pushed++
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(contracts.MemoryMutationReceipt{MemoryID: "mem-explicit", ServerRevision: 1})
			case "/v1/memory/sync":
				_ = json.NewEncoder(w).Encode(contracts.MemorySyncResponse{LedgerEpoch: "epoch-1", LatestRevision: 1, CursorRevision: 1})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
			}
		}))
		defer srv.Close()
		explicitCfg := testConfig()
		explicitCfg.ServerURL = srv.URL
		explicitDaemon := NewDaemon(explicitCfg, explicitStore, NewClient(explicitCfg.ServerURL, "test-token", time.Second, srv.Client()))
		if _, err := explicitDaemon.EnqueueMutation(contracts.MemoryMutationRequest{
			Operation:   contracts.MutationCreate,
			Scope:       "personal",
			RecordType:  contracts.ClaimRecordFact,
			ContentBody: "ordinary explicit write",
		}); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(explicitDir, "candidates.json"), []byte("{"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := explicitDaemon.SyncNow(context.Background()); err != nil {
			t.Fatalf("corrupt candidates.json blocked ordinary SyncNow: %v", err)
		}
		if pushed != 1 {
			t.Fatalf("expected 1 explicit mutation pushed, got %d", pushed)
		}

		// 5. Unrelated cached claim matching a legacy pending candidate's MemoryID must NOT falsely confirm or block dismiss.
		cacheDir := t.TempDir()
		cacheStore, err := NewLocalStore(cacheDir)
		if err != nil {
			t.Fatal(err)
		}
		cacheDaemon := NewDaemon(testConfig(), cacheStore, offlineClient())
		c1, err := cacheDaemon.AddCandidate(CandidateCard{RecordType: contracts.ClaimRecordFact, Scope: "personal", ContentBody: "pending card"})
		if err != nil {
			t.Fatal(err)
		}
		cCards, err := cacheStore.LoadCandidates()
		if err != nil {
			t.Fatal(err)
		}
		cCards[0].MemoryID = "mem-unrelated-cached"
		if err := cacheStore.SaveCandidates(cCards); err != nil {
			t.Fatal(err)
		}
		cCache, err := cacheStore.LoadCache()
		if err != nil {
			t.Fatal(err)
		}
		cCache.Claims["mem-unrelated-cached"] = contracts.SharedMemoryClaim{
			MemoryID:    "mem-unrelated-cached",
			ContentBody: "different cached memory",
		}
		if err := cacheStore.SaveCache(cCache); err != nil {
			t.Fatal(err)
		}
		if err := cacheDaemon.DismissCandidate(c1.CandidateID); err != nil {
			t.Fatalf("unrelated cached claim blocked pending dismissal: %v", err)
		}

		// 6. Decoy-only occupied outbox key must reject confirmation with ErrMutationIDCollision (HTTP 409) without appending a duplicate.
		decoyDir := t.TempDir()
		decoyStore, err := NewLocalStore(decoyDir)
		if err != nil {
			t.Fatal(err)
		}
		decoyDaemon := NewDaemon(testConfig(), decoyStore, offlineClient())
		c2, err := decoyDaemon.AddCandidate(CandidateCard{RecordType: contracts.ClaimRecordFact, Scope: "personal", ContentBody: "blocked card"})
		if err != nil {
			t.Fatal(err)
		}
		occupiedKey := candidateConfirmationMutationID(decoyDaemon.cfg.DeviceID, c2.CandidateID)
		if err := decoyStore.SaveOutbox([]LocalOutboxItem{{
			LocalID:          occupiedKey,
			ClientMutationID: occupiedKey,
			State:            "pending_sync",
			Request: contracts.MemoryMutationRequest{
				ClientMutationID: occupiedKey,
				Operation:        contracts.MutationCreate,
				MemoryID:         "mem-preupgrade-collision",
				SourceType:       "companion_explicit",
			},
		}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := decoyDaemon.ConfirmCandidate(c2.CandidateID, nil); !errors.Is(err, ErrMutationIDCollision) {
			t.Fatalf("expected ErrMutationIDCollision for decoy-only outbox key, got %v", err)
		}
		recCollision := httptest.NewRecorder()
		NewServer(decoyDaemon).ServeHTTP(recCollision, httptest.NewRequest(http.MethodPost, "/local/candidates/"+c2.CandidateID+"/confirm", nil))
		if recCollision.Code != http.StatusConflict {
			t.Fatalf("expected 409 for occupied mutation key, got %d", recCollision.Code)
		}
		if decoyOutbox, err := decoyStore.LoadOutbox(); err != nil || len(decoyOutbox) != 1 {
			t.Fatalf("collision should not append a second row: items=%+v err=%v", decoyOutbox, err)
		}

		// 7. Legacy whitespace-only MemoryID derives consistently across enqueue, crash recovery, and dismiss.
		wsDir := t.TempDir()
		wsStore, err := NewLocalStore(wsDir)
		if err != nil {
			t.Fatal(err)
		}
		wsDaemon := NewDaemon(testConfig(), wsStore, offlineClient())
		c3, err := wsDaemon.AddCandidate(CandidateCard{RecordType: contracts.ClaimRecordFact, Scope: "personal", ContentBody: "ws card"})
		if err != nil {
			t.Fatal(err)
		}
		wsPath := filepath.Join(wsDir, "candidates.json")
		wsCards, err := wsStore.LoadCandidates()
		if err != nil {
			t.Fatal(err)
		}
		wsCards[0].MemoryID = "   "
		if err := wsStore.SaveCandidates(wsCards); err != nil {
			t.Fatal(err)
		}
		wsPendingBytes, err := os.ReadFile(wsPath)
		if err != nil {
			t.Fatal(err)
		}
		_, wsFirst, err := wsDaemon.ConfirmCandidate(c3.CandidateID, &CandidateCard{ContentBody: "ws confirmed"})
		if err != nil {
			t.Fatal(err)
		}
		if strings.TrimSpace(wsFirst.Request.MemoryID) == "" || !strings.HasPrefix(wsFirst.Request.MemoryID, "mem-") {
			t.Fatalf("whitespace MemoryID was not normalized: %+v", wsFirst)
		}
		if err := os.WriteFile(wsPath, wsPendingBytes, 0600); err != nil {
			t.Fatal(err)
		}
		if err := wsDaemon.DismissCandidate(c3.CandidateID); !errors.Is(err, ErrCandidateAlreadyConfirmed) {
			t.Fatalf("expected ErrCandidateAlreadyConfirmed for whitespace-MemoryID crash window, got %v", err)
		}
		if err := os.WriteFile(wsPath, wsPendingBytes, 0600); err != nil {
			t.Fatal(err)
		}
		_, wsSecond, err := wsDaemon.ConfirmCandidate(c3.CandidateID, nil)
		if err != nil {
			t.Fatal(err)
		}
		if wsSecond.ClientMutationID != wsFirst.ClientMutationID || wsSecond.Request.MemoryID != wsFirst.Request.MemoryID {
			t.Fatalf("whitespace-MemoryID crash recovery diverged: first=%+v second=%+v", wsFirst, wsSecond)
		}
		assertSingleOutboxItem(t, wsDaemon, wsFirst)
	})

	t.Run("dismissed candidate rejected", func(t *testing.T) {
		daemon := testDaemon(t, nil)
		candidate := addCandidate(t, daemon)
		if err := daemon.DismissCandidate(candidate.CandidateID); err != nil {
			t.Fatal(err)
		}
		_, _, err := daemon.ConfirmCandidate(candidate.CandidateID, nil)
		if !errors.Is(err, ErrCandidateDismissed) {
			t.Fatalf("confirming a dismissed candidate returned %v", err)
		}
		items, loadErr := daemon.store.LoadOutbox()
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		if len(items) != 0 {
			t.Fatalf("dismissed candidate queued mutations: %+v", items)
		}
		candidates, loadErr := daemon.store.LoadCandidates()
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		if len(candidates) != 1 || candidates[0].Status != "dismissed" {
			t.Fatalf("dismissed candidate changed state: %+v", candidates)
		}
	})

	t.Run("concurrent confirms", func(t *testing.T) {
		daemon := testDaemon(t, nil)
		candidate := addCandidate(t, daemon)
		type result struct {
			item LocalOutboxItem
			err  error
		}
		const confirmations = 16
		start := make(chan struct{})
		results := make(chan result, confirmations)
		for range confirmations {
			go func() {
				<-start
				_, item, err := daemon.ConfirmCandidate(candidate.CandidateID, nil)
				results <- result{item: item, err: err}
			}()
		}
		close(start)
		var first LocalOutboxItem
		for range confirmations {
			result := <-results
			if result.err != nil {
				t.Fatal(result.err)
			}
			if first.ClientMutationID == "" {
				first = result.item
			} else if first.ClientMutationID != result.item.ClientMutationID ||
				first.Request.MemoryID != result.item.Request.MemoryID {
				t.Fatalf("concurrent confirm generated a new mutation: first=%+v next=%+v", first, result.item)
			}
		}
		assertSingleOutboxItem(t, daemon, first)
		assertConfirmedCandidate(t, daemon, candidate.CandidateID, first)
	})
}

func TestCandidateHTTPErrorStatus(t *testing.T) {
	daemon := testDaemon(t, nil)
	server := NewServer(daemon)
	request := func(method, path string) *httptest.ResponseRecorder {
		t.Helper()
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(method, path, nil))
		return recorder
	}
	if response := request(http.MethodPost, "/local/candidates/missing/confirm"); response.Code != http.StatusNotFound {
		t.Fatalf("missing candidate confirm returned %d", response.Code)
	}
	if response := request(http.MethodPost, "/local/candidates/missing/dismiss"); response.Code != http.StatusNotFound {
		t.Fatalf("missing candidate dismiss returned %d", response.Code)
	}

	dismissed, err := daemon.AddCandidate(CandidateCard{RecordType: contracts.ClaimRecordFact})
	if err != nil {
		t.Fatal(err)
	}
	if err := daemon.DismissCandidate(dismissed.CandidateID); err != nil {
		t.Fatal(err)
	}
	if response := request(http.MethodPost, "/local/candidates/"+dismissed.CandidateID+"/confirm"); response.Code != http.StatusConflict {
		t.Fatalf("dismissed candidate confirm returned %d", response.Code)
	}

	confirmed, err := daemon.AddCandidate(CandidateCard{RecordType: contracts.ClaimRecordFact})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := daemon.ConfirmCandidate(confirmed.CandidateID, nil); err != nil {
		t.Fatal(err)
	}
	if response := request(http.MethodPost, "/local/candidates/"+confirmed.CandidateID+"/dismiss"); response.Code != http.StatusConflict {
		t.Fatalf("confirmed candidate dismiss returned %d", response.Code)
	}

	if err := os.WriteFile(filepath.Join(daemon.store.dir, "candidates.json"), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if response := request(http.MethodPost, "/local/candidates/"+confirmed.CandidateID+"/confirm"); response.Code != http.StatusInternalServerError {
		t.Fatalf("candidate store failure returned %d", response.Code)
	}
}

func TestEmbeddedIndexIsServed(t *testing.T) {
	daemon := testDaemon(t, nil)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	NewServer(daemon).ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK ||
		!strings.Contains(recorder.Header().Get("Content-Type"), "text/html") ||
		!strings.Contains(recorder.Body.String(), "document.createElement") ||
		strings.Contains(recorder.Body.String(), ".innerHTML") {
		t.Fatalf("unexpected embedded UI response: status=%d", recorder.Code)
	}
	page := recorder.Body.String()
	for _, marker := range []string{
		"<form id=\"handoff-form\">", "name=\"client_request_id\"", "name=\"input_refs\"",
		"name=\"supplied_memory_revisions\"", "Details / Refresh", "id=\"handoff-detail\"",
		"<form id=\"handoff-lookup-form\">", "Retry last request",
		"<form id=\"routine-form\">", "name=\"schedule\"", "name=\"timezone\"",
		"name=\"deadline_seconds\"", "name=\"worker_unavailable_policy\"",
	} {
		if !strings.Contains(page, marker) {
			t.Errorf("embedded UI is missing %q", marker)
		}
	}

	// Check static tag nesting with the standard library. Normalize HTML
	// void tags and boolean attributes, and elide the inline JS raw text.
	lower := strings.ToLower(page)
	if strings.Count(lower, "<script") != 1 || strings.Count(lower, "</script>") != 1 ||
		strings.Contains(lower, "<link") || strings.Contains(lower, "@import") {
		t.Fatal("expected one inline script and no external script or stylesheet dependencies")
	}
	inlineScript := regexp.MustCompile("(?s)<script>.+?</script>")
	if !inlineScript.MatchString(page) {
		t.Fatal("expected a nonempty inline script without attributes")
	}
	markup := inlineScript.ReplaceAllString(page, "<script></script>")
	markup = regexp.MustCompile(" (required|hidden)([ >])").ReplaceAllString(markup, " ${1}=\"${1}\"${2}")
	markup = regexp.MustCompile("<(meta|input|br)([^>]*)>").ReplaceAllString(markup, "<${1}${2}/>")
	var document struct {
		XMLName xml.Name `xml:"html"`
	}
	if err := xml.Unmarshal([]byte(markup), &document); err != nil {
		t.Fatalf("unbalanced page markup: %v", err)
	}
}

func TestCompanionWebUIScriptBehavior(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skipf("Node.js is unavailable; skipping Companion Web UI script behavior test: %v", err)
	}
	match := regexp.MustCompile(`(?s)<script>(.+?)</script>`).FindSubmatch(indexHTML)
	if len(match) != 2 {
		t.Fatal("expected an inline Companion Web UI script")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, node, "web/behavior_test.cjs", "--stdin")
	cmd.Stdin = strings.NewReader(string(match[1]))
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Companion Web UI script behavior: %v\n%s", err, output)
	}
}

func testConfig() Config {
	return Config{
		ServerURL:      "http://127.0.0.1",
		OwnerID:        "owner-example",
		DeviceID:       "device-example",
		Actor:          "user",
		SyncIntervalMS: 1000,
		HTTPTimeoutMS:  1000,
		LogLevel:       "info",
	}
}

func offlineClient() *Client {
	return NewClient(
		"http://127.0.0.1",
		"test-token",
		0,
		&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, errors.New("offline")
		})},
	)
}
