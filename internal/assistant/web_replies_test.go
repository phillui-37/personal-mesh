package assistant

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestWebReplyFeedAckPersistsAcrossReload(t *testing.T) {
	dir := t.TempDir()
	feed := NewWebReplyFeed(dir)
	if err := feed.Append(WebReply{
		ActionID:    "act-1",
		TaskID:      "task-1",
		DeviceID:    "dev-a",
		Text:        "hello",
		DeliveredAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := feed.Ack("act-1", "dev-b"); err == nil {
		t.Fatal("expected cross-device ack to fail")
	}
	if err := feed.Ack("act-1", "dev-a"); err != nil {
		t.Fatalf("Ack failed: %v", err)
	}
	if got := feed.List("dev-a", 10); len(got) != 0 {
		t.Fatalf("expected 0 unacked replies, got %d", len(got))
	}
	reloaded := NewWebReplyFeed(dir)
	if got := reloaded.List("dev-a", 10); len(got) != 0 {
		t.Fatalf("expected acked reply to stay hidden after reload, got %d", len(got))
	}
}

func TestTaskAckStorePersistsAcrossReload(t *testing.T) {
	dir := t.TempDir()
	store := NewTaskAckStore(dir)
	if err := store.Ack("task-done-1"); err != nil {
		t.Fatal(err)
	}
	if !store.IsAcked("task-done-1") {
		t.Fatal("expected task-done-1 to be acked")
	}
	reloaded := NewTaskAckStore(dir)
	if !reloaded.IsAcked("task-done-1") {
		t.Fatal("expected task-done-1 ack to persist across reload")
	}
}

func TestTaskAckCandidatesBeyondRecentList(t *testing.T) {
	store := NewMemoryStore()
	acks := NewTaskAckStore(t.TempDir())
	for i := 0; i < 100; i++ {
		id := fmt.Sprintf("active-%03d", i)
		store.tasks[id] = &contracts.Task{ID: id, Status: contracts.TaskActive, UpdatedAt: time.Unix(100, 0)}
		id = fmt.Sprintf("done-%03d", i)
		store.tasks[id] = &contracts.Task{ID: id, Status: contracts.TaskCompleted}
		if err := acks.Ack(id); err != nil {
			t.Fatal(err)
		}
	}
	for _, status := range []contracts.TaskStatus{contracts.TaskCompleted, contracts.TaskCancelled, contracts.TaskFailed, contracts.TaskWaitingApproval} {
		id := "older-" + string(status)
		store.tasks[id] = &contracts.Task{ID: id, Status: status}
	}
	server := &Server{store: store, taskAcks: acks}
	checkPage := func(after, wantNext string, wantIDs []string) {
		t.Helper()
		response := httptest.NewRecorder()
		server.handleTaskAckCandidates(response, httptest.NewRequest("GET", "/v1/tasks/ack/candidates?after="+after, nil))
		var page struct {
			IDs  []string
			Next string
		}
		if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		if response.Code != 200 || page.Next != wantNext || !slices.Equal(page.IDs, wantIDs) {
			t.Fatalf("after %q: status %d, page %+v", after, response.Code, page)
		}
	}
	checkPage("", "done-099", nil)
	checkPage("done-099", "", []string{"older-cancelled", "older-completed"})
}
