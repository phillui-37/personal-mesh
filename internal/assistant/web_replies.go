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
	ActionID    string    `json:"action_id"`
	TaskID      string    `json:"task_id"`
	DeviceID    string    `json:"device_id"`
	Text        string    `json:"text"`
	Urgency     string    `json:"urgency,omitempty"`
	DeliveredAt time.Time `json:"delivered_at"`
}

// WebReplyFeed durably stores reply.web messages so the Companion Web Portal renders
// actual assistant ReplyText rather than only Task.Summary.
type WebReplyFeed struct {
	mu      sync.RWMutex
	path    string
	replies []WebReply
}

// NewWebReplyFeed initializes a WebReplyFeed, optionally backed by <stateDir>/web_replies.jsonl.
func NewWebReplyFeed(stateDir string) *WebReplyFeed {
	f := &WebReplyFeed{}
	if trimmed := strings.TrimSpace(stateDir); trimmed != "" {
		f.path = filepath.Join(trimmed, "web_replies.jsonl")
		f.loadLocked()
	}
	return f
}

func (f *WebReplyFeed) loadLocked() {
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
			f.replies = append(f.replies, item)
		}
	}
	if len(f.replies) > maxRetainedWebReplies {
		f.replies = append([]WebReply(nil), f.replies[len(f.replies)-maxRetainedWebReplies:]...)
	}
}

// Append durably records a web reply before outbox delivery is acknowledged.
func (f *WebReplyFeed) Append(item WebReply) error {
	if strings.TrimSpace(item.ActionID) == "" || strings.TrimSpace(item.Text) == "" {
		return errors.New("web reply action_id and text are required")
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
	f.replies = append(f.replies, item)
	if len(f.replies) > maxRetainedWebReplies {
		f.replies = append([]WebReply(nil), f.replies[len(f.replies)-maxRetainedWebReplies:]...)
	}
	return nil
}

// List returns recent web replies newest-first, filtered to deviceID when non-empty.
func (f *WebReplyFeed) List(deviceID string, limit int) []WebReply {
	if limit <= 0 || limit > maxRetainedWebReplies {
		limit = 50
	}
	f.mu.RLock()
	defer f.mu.RUnlock()

	dev := strings.TrimSpace(deviceID)
	out := make([]WebReply, 0, limit)
	for i := len(f.replies) - 1; i >= 0 && len(out) < limit; i-- {
		item := f.replies[i]
		if dev != "" && item.DeviceID != "" && item.DeviceID != dev {
			continue
		}
		out = append(out, item)
	}
	return out
}
