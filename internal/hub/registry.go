package hub

import (
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// Semaphore enforces non-blocking per-node inflight concurrency limits.
type Semaphore struct {
	mu     sync.Mutex
	active map[string]int
}

// NewSemaphore creates an empty per-node concurrency tracker.
func NewSemaphore() *Semaphore {
	return &Semaphore{active: make(map[string]int)}
}

// TryAcquire attempts to reserve one inflight slot for nodeID up to maxInflight (defaults to 1).
// Returns (release, true) on success, or (nil, false) immediately if the node is at capacity.
func (s *Semaphore) TryAcquire(nodeID string, maxInflight int) (func(), bool) {
	if maxInflight <= 0 {
		maxInflight = 1
	}
	s.mu.Lock()
	cur := s.active[nodeID]
	if cur >= maxInflight {
		s.mu.Unlock()
		return nil, false
	}
	s.active[nodeID] = cur + 1
	s.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			if s.active[nodeID] <= 1 {
				delete(s.active, nodeID)
			} else {
				s.active[nodeID]--
			}
			s.mu.Unlock()
		})
	}, true
}

// Active returns the current inflight count for nodeID.
func (s *Semaphore) Active(nodeID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active[nodeID]
}

// Registry maintains live node heartbeats, TTL freshness, and live concurrency counts.
type Registry struct {
	mu         sync.RWMutex
	nodes      map[string]contracts.NodeRecord
	defaultTTL int
	now        func() time.Time
	sem        *Semaphore
}

// NewRegistry creates a thread-safe node directory registry.
func NewRegistry(defaultTTLSeconds int, now func() time.Time, sem *Semaphore) *Registry {
	if defaultTTLSeconds <= 0 {
		defaultTTLSeconds = DefaultNodeTTLSeconds
	}
	if now == nil {
		now = time.Now
	}
	if sem == nil {
		sem = NewSemaphore()
	}
	return &Registry{
		nodes:      make(map[string]contracts.NodeRecord),
		defaultTTL: defaultTTLSeconds,
		now:        now,
		sem:        sem,
	}
}

// UpsertHeartbeat stores or updates a node's heartbeat record.
func (r *Registry) UpsertHeartbeat(rec contracts.NodeRecord) (contracts.NodeRecord, error) {
	rec.NodeID = strings.TrimSpace(rec.NodeID)
	if rec.NodeID == "" {
		return contracts.NodeRecord{}, errors.New("node_id is required")
	}
	if rec.LANEndpoint != "" {
		if err := ValidateHTTPURL(rec.LANEndpoint); err != nil {
			return contracts.NodeRecord{}, err
		}
	}
	if rec.RelayEndpoint != "" {
		if err := ValidateHTTPURL(rec.RelayEndpoint); err != nil {
			return contracts.NodeRecord{}, err
		}
	}
	if rec.TTLSeconds <= 0 {
		rec.TTLSeconds = r.defaultTTL
	}
	if rec.MaxInflight <= 0 {
		rec.MaxInflight = 1
	}
	if rec.GuardState == "" {
		rec.GuardState = contracts.GuardReady
	}
	rec.LastSeenAt = r.now().UTC()
	rec.Models = cloneModels(rec.Models)

	r.mu.Lock()
	r.nodes[rec.NodeID] = rec
	r.mu.Unlock()

	rec.ActiveInflight = r.sem.Active(rec.NodeID)
	return rec, nil
}

// Get returns a node record and whether it is currently fresh.
func (r *Registry) Get(nodeID string) (contracts.NodeRecord, bool, bool) {
	r.mu.RLock()
	rec, ok := r.nodes[nodeID]
	r.mu.RUnlock()
	if !ok {
		return contracts.NodeRecord{}, false, false
	}
	rec.Models = cloneModels(rec.Models)
	rec.ActiveInflight = r.sem.Active(rec.NodeID)
	fresh := rec.IsFresh(r.now().UTC())
	return rec, fresh, true
}

// List returns nodes sorted by NodeID.
// When includeStale is false, expired nodes are filtered out.
// When includeStale is true, expired nodes are included and marked offline with guard_reason "heartbeat_stale".
func (r *Registry) List(includeStale bool) []contracts.NodeRecord {
	now := r.now().UTC()
	r.mu.RLock()
	out := make([]contracts.NodeRecord, 0, len(r.nodes))
	for _, rec := range r.nodes {
		copyRec := rec
		copyRec.Models = cloneModels(rec.Models)
		copyRec.ActiveInflight = r.sem.Active(rec.NodeID)
		if !copyRec.IsFresh(now) {
			if !includeStale {
				continue
			}
			copyRec.GuardState = contracts.GuardOffline
			copyRec.GuardReason = "heartbeat_stale"
		}
		out = append(out, copyRec)
	}
	r.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		return out[i].NodeID < out[j].NodeID
	})
	return out
}

// OpenAIModelObject matches the /v1/models list item shape.
type OpenAIModelObject struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	OwnedBy string `json:"owned_by"`
}

// ListModels returns sorted OpenAI model entries for configured pools and fresh node models.
func (r *Registry) ListModels(pools map[string]PoolConfig) []OpenAIModelObject {
	seen := make(map[string]OpenAIModelObject)
	for poolName := range pools {
		seen[poolName] = OpenAIModelObject{
			ID:      poolName,
			Object:  "model",
			OwnedBy: "pool",
		}
	}
	for _, node := range r.List(false) {
		if node.GuardState != contracts.GuardReady {
			continue
		}
		for _, m := range node.Models {
			id := node.NodeID + "/" + m.ID
			seen[id] = OpenAIModelObject{
				ID:      id,
				Object:  "model",
				OwnedBy: node.NodeID,
			}
		}
	}
	out := make([]OpenAIModelObject, 0, len(seen))
	for _, item := range seen {
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func cloneModels(in []contracts.ModelInfo) []contracts.ModelInfo {
	if len(in) == 0 {
		return nil
	}
	out := make([]contracts.ModelInfo, len(in))
	for i, m := range in {
		out[i] = contracts.ModelInfo{
			ID:        m.ID,
			HotLoaded: m.HotLoaded,
		}
		if len(m.Capabilities) > 0 {
			out[i].Capabilities = append([]string(nil), m.Capabilities...)
		}
	}
	return out
}
