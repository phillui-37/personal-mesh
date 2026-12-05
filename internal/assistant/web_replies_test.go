package assistant

import (
	"testing"
	"time"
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
