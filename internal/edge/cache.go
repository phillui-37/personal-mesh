package edge

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

type persistedCache struct {
	UpdatedAt time.Time              `json:"updated_at"`
	Nodes     []contracts.NodeRecord `json:"nodes"`
}

// DirectoryCache caches the cluster node directory locally so same-LAN calls
// continue working even when the VPS discovery hub is temporarily unreachable.
type DirectoryCache struct {
	mu           sync.RWMutex
	nodes        map[string]contracts.NodeRecord
	lastSyncAt   time.Time
	hubReachable bool
	cacheFile    string
}

// NewDirectoryCache initializes an in-memory directory cache with optional file persistence.
func NewDirectoryCache(cacheFile string) *DirectoryCache {
	c := &DirectoryCache{
		nodes:     make(map[string]contracts.NodeRecord),
		cacheFile: cacheFile,
	}
	if cacheFile != "" {
		_ = c.loadFromFile(cacheFile)
	}
	return c
}

// UpdateFromHub replaces the cached directory with fresh nodes fetched from the hub.
func (c *DirectoryCache) UpdateFromHub(nodes []contracts.NodeRecord, now time.Time) {
	c.mu.Lock()
	next := make(map[string]contracts.NodeRecord, len(nodes))
	for _, n := range nodes {
		next[n.NodeID] = cloneNodeRecord(n)
	}
	c.nodes = next
	c.lastSyncAt = now.UTC()
	c.hubReachable = true
	cacheFile := c.cacheFile
	c.mu.Unlock()

	if cacheFile != "" {
		_ = saveCacheFile(cacheFile, persistedCache{
			UpdatedAt: now.UTC(),
			Nodes:     nodes,
		})
	}
}

// MarkHubUnreachable records that the last sync failed while preserving previously cached peers.
func (c *DirectoryCache) MarkHubUnreachable() {
	c.mu.Lock()
	c.hubReachable = false
	c.mu.Unlock()
}

// HubReachable reports whether the most recent hub sync succeeded.
func (c *DirectoryCache) HubReachable() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.hubReachable
}

// UsableNodes returns sorted cached nodes usable for routing at now.
// When the hub is reachable, strict heartbeat TTL applies.
// When the hub is temporarily unreachable, cached peers remain usable within cacheGrace.
func (c *DirectoryCache) UsableNodes(now time.Time, cacheGrace time.Duration) []contracts.NodeRecord {
	now = now.UTC()
	c.mu.RLock()
	reachable := c.hubReachable
	lastSync := c.lastSyncAt
	out := make([]contracts.NodeRecord, 0, len(c.nodes))
	for _, n := range c.nodes {
		if isNodeUsable(n, now, reachable, lastSync, cacheGrace) {
			out = append(out, cloneNodeRecord(n))
		}
	}
	c.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		return out[i].NodeID < out[j].NodeID
	})
	return out
}

// Lookup retrieves a single node from cache along with whether it is usable at now.
func (c *DirectoryCache) Lookup(nodeID string, now time.Time, cacheGrace time.Duration) (rec contracts.NodeRecord, usable bool, exists bool) {
	now = now.UTC()
	c.mu.RLock()
	n, ok := c.nodes[nodeID]
	reachable := c.hubReachable
	lastSync := c.lastSyncAt
	c.mu.RUnlock()
	if !ok {
		return contracts.NodeRecord{}, false, false
	}
	return cloneNodeRecord(n), isNodeUsable(n, now, reachable, lastSync, cacheGrace), true
}

func isNodeUsable(n contracts.NodeRecord, now time.Time, hubReachable bool, lastSync time.Time, cacheGrace time.Duration) bool {
	if hubReachable {
		return n.IsFresh(now)
	}
	if cacheGrace <= 0 {
		cacheGrace = DefaultCacheGraceSeconds * time.Second
	}
	if !lastSync.IsZero() && now.Sub(lastSync) <= cacheGrace {
		return true
	}
	if !n.LastSeenAt.IsZero() && now.Sub(n.LastSeenAt) <= cacheGrace {
		return true
	}
	return false
}

func (c *DirectoryCache) loadFromFile(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var pc persistedCache
	if err := json.Unmarshal(raw, &pc); err != nil {
		return err
	}
	c.mu.Lock()
	for _, n := range pc.Nodes {
		c.nodes[n.NodeID] = cloneNodeRecord(n)
	}
	c.lastSyncAt = pc.UpdatedAt
	c.mu.Unlock()
	return nil
}

func saveCacheFile(path string, pc persistedCache) error {
	data, err := json.Marshal(pc)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".edge-cache-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func cloneNodeRecord(n contracts.NodeRecord) contracts.NodeRecord {
	copyRec := n
	if len(n.Models) > 0 {
		copyRec.Models = make([]contracts.ModelInfo, len(n.Models))
		for i, m := range n.Models {
			copyRec.Models[i] = contracts.ModelInfo{
				ID:        m.ID,
				HotLoaded: m.HotLoaded,
			}
			if len(m.Capabilities) > 0 {
				copyRec.Models[i].Capabilities = append([]string(nil), m.Capabilities...)
			}
		}
	}
	return copyRec
}
