package companion

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestConflictReplacementAtomic(t *testing.T) {
	stateDir := t.TempDir()
	store, err := NewLocalStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}

	const conflictID = "conflict-a"
	now := time.Now().UTC()
	seeded := []LocalOutboxItem{
		{
			LocalID:          "mut-conflict",
			ClientMutationID: "mut-conflict",
			Request: contracts.MemoryMutationRequest{
				Operation:        contracts.MutationCorrect,
				ClientMutationID: "mut-conflict",
				MemoryID:         "memory-a",
				RecordType:       contracts.ClaimRecordFact,
				Scope:            "personal",
				ContentBody:      "conflicting value",
			},
			State:          "conflict",
			ConflictID:     conflictID,
			ServerRevision: 7,
			CreatedAt:      now,
			UpdatedAt:      now,
		},
		{
			LocalID:          "mut-unrelated",
			ClientMutationID: "mut-unrelated",
			Request: contracts.MemoryMutationRequest{
				Operation:        contracts.MutationCreate,
				ClientMutationID: "mut-unrelated",
				MemoryID:         "memory-unrelated",
				RecordType:       contracts.ClaimRecordFact,
				Scope:            "personal",
				ContentBody:      "unrelated value",
			},
			State:     "pending_sync",
			CreatedAt: now,
			UpdatedAt: now,
		},
	}
	if err := store.SaveOutbox(seeded); err != nil {
		t.Fatal(err)
	}
	before, err := store.LoadOutbox()
	if err != nil {
		t.Fatal(err)
	}

	daemon := NewDaemon(testConfig(), store, offlineClient())
	_, _, _, err = daemon.ResolveConflict(context.Background(), conflictID, ConflictResolveRequest{
		ContentJSON: json.RawMessage("{"),
	})
	if err == nil {
		t.Fatal("expected invalid content JSON to fail conflict resolution")
	}

	reopened, err := NewLocalStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	afterFailure, err := reopened.LoadOutbox()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(afterFailure, before) {
		t.Fatalf("failed replacement changed the outbox:\nbefore: %+v\nafter:  %+v", before, afterFailure)
	}

	const concurrentMutations = 8
	start := make(chan struct{})
	enqueueErrors := make(chan error, concurrentMutations)
	for index := 0; index < concurrentMutations; index++ {
		go func(index int) {
			<-start
			_, err := daemon.EnqueueMutation(contracts.MemoryMutationRequest{
				Operation:        contracts.MutationCreate,
				ClientMutationID: fmt.Sprintf("mut-concurrent-%d", index),
				Scope:            "personal",
				ContentBody:      fmt.Sprintf("concurrent-%d", index),
			})
			enqueueErrors <- err
		}(index)
	}
	type resolveResult struct {
		item   LocalOutboxItem
		pushed bool
		err    error
	}
	resolveDone := make(chan resolveResult, 1)
	go func() {
		<-start
		item, _, pushed, err := daemon.ResolveConflict(context.Background(), conflictID, ConflictResolveRequest{
			ContentBody: "resolved value",
		})
		resolveDone <- resolveResult{item: item, pushed: pushed, err: err}
	}()
	close(start)

	for index := 0; index < concurrentMutations; index++ {
		if err := <-enqueueErrors; err != nil {
			t.Fatalf("concurrent enqueue failed: %v", err)
		}
	}
	resolved := <-resolveDone
	if resolved.err != nil {
		t.Fatalf("valid conflict resolution failed while offline: %v", resolved.err)
	}
	if resolved.pushed {
		t.Fatal("offline conflict resolution unexpectedly pushed a mutation")
	}
	if resolved.item.Request.Operation != contracts.MutationConflictResolve {
		t.Fatalf("unexpected resolution operation: %+v", resolved.item)
	}

	reopened, err = NewLocalStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	afterResolution, err := reopened.LoadOutbox()
	if err != nil {
		t.Fatal(err)
	}
	if len(afterResolution) != concurrentMutations+2 {
		t.Fatalf("unexpected outbox length: got %d, want %d: %+v", len(afterResolution), concurrentMutations+2, afterResolution)
	}

	byMutationID := make(map[string]LocalOutboxItem, len(afterResolution))
	resolutionCount := 0
	for _, item := range afterResolution {
		byMutationID[item.ClientMutationID] = item
		if item.ConflictID == conflictID && item.State == "conflict" {
			t.Fatalf("original conflict item remains after replacement: %+v", item)
		}
		if item.Request.Operation == contracts.MutationConflictResolve &&
			item.Request.TargetConflictID == conflictID {
			resolutionCount++
			if item.ClientMutationID != resolved.item.ClientMutationID ||
				item.State != "pending_sync" ||
				item.Request.ContentBody != "resolved value" ||
				item.Request.MemoryID != "memory-a" ||
				item.Request.BaseRevision != 7 ||
				!reflect.DeepEqual(item.Request, resolved.item.Request) {
				t.Fatalf("resolution was not queued as expected: got=%+v want=%+v", item, resolved.item)
			}
		}
	}
	if resolutionCount != 1 {
		t.Fatalf("got %d resolution items, want exactly one", resolutionCount)
	}
	unrelated, exists := byMutationID["mut-unrelated"]
	if !exists || unrelated.State != "pending_sync" ||
		!reflect.DeepEqual(unrelated.Request, before[1].Request) {
		t.Fatalf("unrelated pending item was not preserved: %+v", unrelated)
	}
	for index := 0; index < concurrentMutations; index++ {
		mutationID := fmt.Sprintf("mut-concurrent-%d", index)
		if _, exists := byMutationID[mutationID]; !exists {
			t.Errorf("concurrent mutation %q was lost", mutationID)
		}
	}
}
