package assistant

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const maxRetainedWebReplies = 200

// WebReply is a persisted interactive reply delivered to the Companion Web Portal feed.
type WebReply struct {
	ActionID    string          `json:"action_id"`
	TaskID      string          `json:"task_id"`
	OwnerID     string          `json:"owner_id,omitempty"`
	DeviceID    string          `json:"device_id"`
	Kind        string          `json:"kind,omitempty"` // "chat" | "proactive_chat" | "approval_alert" | "approval_reminder" | "self_evolve_digest"
	Text        string          `json:"text"`
	StickerID   string          `json:"sticker_id,omitempty"`
	Buttons     [][]ReplyButton `json:"buttons,omitempty"`
	Urgency     string          `json:"urgency,omitempty"`
	DeliveredAt time.Time       `json:"delivered_at"`
}

// WebReplyFeed durably stores reply.web messages so the Companion Web Portal renders
// actual assistant ReplyText rather than only Task.Summary.
type WebReplyFeed struct {
	mu      sync.RWMutex
	path    string
	ackPath string
	replies []WebReply
	acked   map[string]bool
	// Retain the latest scheduled delivery per domain even when chat volume
	// evicts its message from the short interactive window.
	lastDigest map[string]string
}

// NewWebReplyFeed initializes a WebReplyFeed, optionally backed by <stateDir>/web_replies.jsonl.
func NewWebReplyFeed(stateDir string) *WebReplyFeed {
	f := &WebReplyFeed{
		lastDigest: make(map[string]string),
		acked: make(map[string]bool),
	}
	if trimmed := strings.TrimSpace(stateDir); trimmed != "" {
		f.path = filepath.Join(trimmed, "web_replies.jsonl")
		f.ackPath = filepath.Join(trimmed, "web_replies_acked.json")
		f.loadLocked()
	}
	return f
}

func (f *WebReplyFeed) loadLocked() {
	if f.ackPath != "" {
		if raw, err := os.ReadFile(f.ackPath); err == nil {
			var ids []string
			if json.Unmarshal(raw, &ids) == nil {
				for _, id := range ids {
					if trimmed := strings.TrimSpace(id); trimmed != "" {
						f.acked[trimmed] = true
					}
				}
			}
		}
	}
	if f.path == "" {
		return
	}
	file, err := os.Open(f.path)
	if err != nil {
		return
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64<<10), 256<<10)
	for scanner.Scan() {
		var item WebReply
		if err := json.Unmarshal(scanner.Bytes(), &item); err == nil && item.ActionID != "" {
			f.noteDigest(item)
			f.replies = append(f.replies, item)
		}
	}
	if len(f.replies) > maxRetainedWebReplies {
		f.replies = append([]WebReply(nil), f.replies[len(f.replies)-maxRetainedWebReplies:]...)
	}
}

func (f *WebReplyFeed) noteDigest(item WebReply) {
	if item.Kind == "daily_digest_personal" || item.Kind == "daily_digest_ops" {
		f.lastDigest[item.Kind] = item.ActionID
	}
}

func (f *WebReplyFeed) hasDigest(id string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.lastDigest["daily_digest_personal"] == id || f.lastDigest["daily_digest_ops"] == id
}

// Append durably records a web reply before outbox delivery is acknowledged.
func (f *WebReplyFeed) Append(item WebReply) error {
	if strings.TrimSpace(item.ActionID) == "" || (strings.TrimSpace(item.Text) == "" && strings.TrimSpace(item.StickerID) == "") {
		return errors.New("web reply action_id and text or sticker_id are required")
	}
	if item.DeliveredAt.IsZero() {
		item.DeliveredAt = time.Now().UTC()
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	for _, existing := range f.replies {
		if existing.ActionID == item.ActionID {
			return nil
		}
	}
	if f.path != "" {
		if err := os.MkdirAll(filepath.Dir(f.path), 0o700); err != nil {
			return err
		}
		raw, err := json.Marshal(item)
		if err != nil {
			return err
		}
		file, err := os.OpenFile(f.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		_, werr := file.Write(append(raw, '\n'))
		serr := file.Sync()
		cerr := file.Close()
		if werr != nil {
			return werr
		}
		if serr != nil {
			return serr
		}
		if cerr != nil {
			return cerr
		}
	}
	f.noteDigest(item)
	f.replies = append(f.replies, item)
	if len(f.replies) > maxRetainedWebReplies {
		f.replies = append([]WebReply(nil), f.replies[len(f.replies)-maxRetainedWebReplies:]...)
	}
	return nil
}

// Ack durably marks a web reply action_id as acknowledged so List hides it from active feeds.
// When deviceID is non-empty, only replies belonging to that device (or broadcast replies) may be acked.
func (f *WebReplyFeed) Ack(actionID, deviceID string) error {
	return f.AckForOwner(actionID, "", deviceID)
}

// AckForOwner durably marks a web reply action_id acknowledged, enforcing both ownerID and deviceID boundaries.
func (f *WebReplyFeed) AckForOwner(actionID, ownerID, deviceID string) error {
	id := strings.TrimSpace(actionID)
	if id == "" {
		return errors.New("action_id is required")
	}
	owner := strings.TrimSpace(ownerID)
	dev := strings.TrimSpace(deviceID)

	f.mu.Lock()
	defer f.mu.Unlock()

	found := false
	for _, item := range f.replies {
		if item.ActionID == id {
			if item.OwnerID != "" && (owner == "" || !strings.EqualFold(item.OwnerID, owner)) {
				return errors.New("reply belongs to a different owner")
			}
			if dev != "" && item.DeviceID != "" && item.DeviceID != dev {
				return errors.New("reply belongs to a different device")
			}
			found = true
			break
		}
	}
	if !found && !f.acked[id] {
		return ErrNotFound
	}
	if f.acked[id] {
		return nil
	}
	f.acked[id] = true
	return persistAckSet(f.ackPath, f.acked)
}

// List returns recent unacknowledged web replies newest-first, filtered to deviceID when non-empty.
// Owner-scoped replies (OwnerID != "") are never exposed through unscoped List calls.
func (f *WebReplyFeed) List(deviceID string, limit int) []WebReply {
	return f.ListForOwner("", deviceID, limit)
}

// ListForOwner returns recent unacknowledged web replies newest-first, strictly enforcing OwnerID isolation.
func (f *WebReplyFeed) ListForOwner(ownerID, deviceID string, limit int) []WebReply {
	if limit <= 0 || limit > maxRetainedWebReplies {
		limit = 50
	}
	f.mu.RLock()
	defer f.mu.RUnlock()

	owner := strings.TrimSpace(ownerID)
	dev := strings.TrimSpace(deviceID)
	out := make([]WebReply, 0, limit)
	for i := len(f.replies) - 1; i >= 0 && len(out) < limit; i-- {
		item := f.replies[i]
		if f.acked[item.ActionID] {
			continue
		}
		if item.OwnerID != "" {
			if owner == "" || !strings.EqualFold(item.OwnerID, owner) {
				continue
			}
		}
		if dev != "" && item.DeviceID != "" && item.DeviceID != dev {
			continue
		}
		out = append(out, item)
	}
	return out
}

// TaskAckStore durably tracks acknowledged/dismissed terminal task IDs so they can be
// hidden from active Cockpit lists without deleting underlying task audit records.
type TaskAckStore struct {
	mu    sync.RWMutex
	path  string
	acked map[string]bool
}

// NewTaskAckStore initializes a TaskAckStore optionally backed by <stateDir>/tasks_acked.json.
func NewTaskAckStore(stateDir string) *TaskAckStore {
	s := &TaskAckStore{acked: make(map[string]bool)}
	if trimmed := strings.TrimSpace(stateDir); trimmed != "" {
		s.path = filepath.Join(trimmed, "tasks_acked.json")
		if raw, err := os.ReadFile(s.path); err == nil {
			var ids []string
			if json.Unmarshal(raw, &ids) == nil {
				for _, id := range ids {
					if t := strings.TrimSpace(id); t != "" {
						s.acked[t] = true
					}
				}
			}
		}
	}
	return s
}

func (s *TaskAckStore) Ack(taskID string) error {
	id := strings.TrimSpace(taskID)
	if id == "" {
		return errors.New("task_id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.acked[id] {
		return nil
	}
	s.acked[id] = true
	return persistAckSet(s.path, s.acked)
}

func (s *TaskAckStore) IsAcked(taskID string) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.acked[strings.TrimSpace(taskID)]
}

func persistAckSet(path string, acked map[string]bool) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	ids := make([]string, 0, len(acked))
	for id := range acked {
		ids = append(ids, id)
	}
	raw, err := json.Marshal(ids)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
