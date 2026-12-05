package assistant

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// WorkerAffinity records the control-plane-verified worker that owns warm workspace/context cache for an entity.
type WorkerAffinity struct {
	Key          string    `json:"key"`
	WorkerID     string    `json:"worker_id"`
	NodeName     string    `json:"node_name"`
	WorkspaceKey string    `json:"workspace_key"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// WorkerAffinityStore durably tracks sticky worker affinity keyed by conversation/PR/issue ID.
type WorkerAffinityStore struct {
	mu      sync.RWMutex
	path    string
	records map[string]WorkerAffinity
}

// NewWorkerAffinityStore loads or initializes a durable JSON affinity store under stateDir.
// When stateDir is empty, the store operates in memory.
func NewWorkerAffinityStore(stateDir string) *WorkerAffinityStore {
	s := &WorkerAffinityStore{
		records: make(map[string]WorkerAffinity),
	}
	if dir := strings.TrimSpace(stateDir); dir != "" {
		s.path = filepath.Join(dir, "worker_affinity.json")
		if raw, err := os.ReadFile(s.path); err == nil {
			var loaded map[string]WorkerAffinity
			if json.Unmarshal(raw, &loaded) == nil && loaded != nil {
				s.records = loaded
			}
		}
	}
	return s
}

// NormalizeWorkerNode derives the canonical Dagu node selector label from a verified worker ID.
// Examples: "xps-9520" -> "xps", "macbook-pro" -> "mac", "windows-desktop" -> "windows", "edge-1" -> "edge".
func NormalizeWorkerNode(workerID string) string {
	w := strings.ToLower(strings.TrimSpace(workerID))
	if w == "" {
		return ""
	}
	switch {
	case strings.HasPrefix(w, "macbook"), w == "mac", strings.HasPrefix(w, "mac-"):
		return "mac"
	case strings.HasPrefix(w, "windows"), w == "win", strings.HasPrefix(w, "win-"):
		return "windows"
	case strings.HasPrefix(w, "xps"):
		return "xps"
	}
	if idx := strings.IndexByte(w, '-'); idx > 0 {
		return w[:idx]
	}
	return w
}

// Set records verified worker affinity for key and persists atomically when backed by disk.
func (s *WorkerAffinityStore) Set(key, workerID, workspaceKey string, now time.Time) error {
	if s == nil {
		return nil
	}
	k := strings.ToLower(strings.TrimSpace(key))
	w := strings.TrimSpace(workerID)
	node := NormalizeWorkerNode(w)
	if k == "" || w == "" || node == "" {
		return nil
	}
	ws := sanitizeWorkspaceKey(workspaceKey)
	if ws == "" {
		ws = sanitizeWorkspaceKey(k)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[k] = WorkerAffinity{
		Key:          k,
		WorkerID:     w,
		NodeName:     node,
		WorkspaceKey: ws,
		UpdatedAt:    now.UTC(),
	}
	return s.persistLocked()
}

// Get retrieves the recorded worker affinity for key.
func (s *WorkerAffinityStore) Get(key string) (WorkerAffinity, bool) {
	if s == nil {
		return WorkerAffinity{}, false
	}
	k := strings.ToLower(strings.TrimSpace(key))
	if k == "" {
		return WorkerAffinity{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	aff, ok := s.records[k]
	return aff, ok
}

func (s *WorkerAffinityStore) persistLocked() error {
	if s.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(s.records, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func sanitizeWorkspaceKey(raw string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}
