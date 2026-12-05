package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// DeviceStatus represents the live availability state of a mesh device or worker.
type DeviceStatus string

const (
	DeviceIdle    DeviceStatus = "idle"
	DeviceBusy    DeviceStatus = "busy"
	DeviceOffline DeviceStatus = "offline"

	defaultDeviceStaleAfter = 3 * time.Minute
)

// DeviceInfo describes one mesh device/worker and its live task workload.
type DeviceInfo struct {
	ID       string       `json:"id"`
	Role     string       `json:"role,omitempty"`
	Status   DeviceStatus `json:"status"`
	Working  int          `json:"working"`
	Pending  int          `json:"pending"`
	LastSeen *time.Time   `json:"last_seen,omitempty"`
	ProbeOK  *bool        `json:"probe_ok,omitempty"`
}

// DeviceFleetSnapshot captures all known mesh devices and aggregate working/pending task counts.
type DeviceFleetSnapshot struct {
	Devices      []DeviceInfo `json:"devices"`
	TotalWorking int          `json:"total_working"`
	TotalPending int          `json:"total_pending"`
	CheckedAt    time.Time    `json:"checked_at"`
}

// DeviceStatusProvider builds a live fleet snapshot for deterministic Lane 1 commands like /devices.
type DeviceStatusProvider func(ctx context.Context) (DeviceFleetSnapshot, error)

// DeviceActivityTracker records authenticated device activity in memory for lightweight presence detection.
type DeviceActivityTracker struct {
	mu      sync.RWMutex
	roles   map[string]string
	lastSee map[string]time.Time
}

// NewDeviceActivityTracker initializes a tracker seeded with configured device token identities.
// Synthetic internal roles (verifier, scheduler) are omitted from user-facing device listings.
func NewDeviceActivityTracker(deviceTokens map[string]DeviceIdentity) *DeviceActivityTracker {
	t := &DeviceActivityTracker{
		roles:   make(map[string]string),
		lastSee: make(map[string]time.Time),
	}
	for _, id := range deviceTokens {
		devID := strings.TrimSpace(id.DeviceID)
		if devID == "" {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(id.Role))
		if role == "verifier" || role == "scheduler" {
			continue
		}
		if role == "" {
			role = "user"
		}
		t.roles[devID] = role
	}
	return t
}

// RecordSeen marks a device as recently active.
func (t *DeviceActivityTracker) RecordSeen(deviceID string, at time.Time) {
	if t == nil {
		return
	}
	devID := strings.TrimSpace(deviceID)
	if devID == "" {
		return
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, tracked := t.roles[devID]; !tracked {
		return
	}
	t.lastSee[devID] = at.UTC()
}

type trackedDevice struct {
	ID       string
	Role     string
	LastSeen *time.Time
}

func (t *DeviceActivityTracker) list() []trackedDevice {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]trackedDevice, 0, len(t.roles))
	for id, role := range t.roles {
		entry := trackedDevice{ID: id, Role: role}
		if ts, ok := t.lastSee[id]; ok {
			cp := ts
			entry.LastSeen = &cp
		}
		out = append(out, entry)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// DeviceFleetConfig configures live fleet status gathering for /devices.
type DeviceFleetConfig struct {
	Tracker        *DeviceActivityTracker
	RouteProbeURLs map[string]string
	ProbeTokens    map[string]string
	DaguBaseURL    string
	DaguToken      string
	StaleAfter     time.Duration
	HTTPClient     *http.Client
}

type daguRunLite struct {
	DAGRunID    string `json:"dagRunId"`
	StatusLabel string `json:"statusLabel"`
	WorkerID    string `json:"workerId"`
}

// BuildDeviceFleetSnapshot collects device presence (activity tracker + route probes + Dagu workers)
// and active/pending task counts without blocking interactive responsiveness.
func BuildDeviceFleetSnapshot(ctx context.Context, store PriorityQueueStore, cfg DeviceFleetConfig, now time.Time) (DeviceFleetSnapshot, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	staleAfter := cfg.StaleAfter
	if staleAfter <= 0 {
		staleAfter = defaultDeviceStaleAfter
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{
			Timeout: 2 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	byID := make(map[string]*DeviceInfo)
	online := make(map[string]bool)

	// 1. Seed configured devices and heartbeat freshness.
	for _, td := range cfg.Tracker.list() {
		info := &DeviceInfo{
			ID:       td.ID,
			Role:     td.Role,
			Status:   DeviceOffline,
			LastSeen: td.LastSeen,
		}
		if td.LastSeen != nil && now.Sub(*td.LastSeen) <= staleAfter {
			online[td.ID] = true
		}
		byID[td.ID] = info
	}

	// 2. Probe configured route_probe_urls in parallel (e.g. edge/worker healthz endpoints).
	if len(cfg.RouteProbeURLs) > 0 {
		type probeRes struct {
			route string
			ok    bool
		}
		results := make(chan probeRes, len(cfg.RouteProbeURLs))
		var wg sync.WaitGroup
		for route, rawURL := range cfg.RouteProbeURLs {
			rName := strings.TrimSpace(route)
			u := strings.TrimSpace(rawURL)
			if rName == "" || u == "" {
				continue
			}
			wg.Add(1)
			go func(routeName, targetURL, tok string) {
				defer wg.Done()
				pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				req, err := http.NewRequestWithContext(pctx, http.MethodGet, targetURL, nil)
				if err != nil {
					results <- probeRes{route: routeName, ok: false}
					return
				}
				if tok != "" {
					req.Header.Set("Authorization", "Bearer "+tok)
				}
				resp, err := client.Do(req)
				if err != nil {
					results <- probeRes{route: routeName, ok: false}
					return
				}
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				resp.Body.Close()
				results <- probeRes{route: routeName, ok: resp.StatusCode >= 200 && resp.StatusCode < 300}
			}(rName, u, strings.TrimSpace(cfg.ProbeTokens[rName]))
		}
		wg.Wait()
		close(results)
		for pr := range results {
			targetID := matchRouteToDevice(byID, pr.route)
			info, exists := byID[targetID]
			if !exists {
				info = &DeviceInfo{ID: targetID, Role: "worker", Status: DeviceOffline}
				byID[targetID] = info
			}
			okCopy := pr.ok
			info.ProbeOK = &okCopy
			if pr.ok {
				online[targetID] = true
			}
		}
	}

	// 3. Query Dagu active/queued runs (best-effort, bounded timeout) to get worker-level working/pending counts.
	daguRunningByRunID := make(map[string]string) // dagRunId -> matched deviceID
	daguQueuedByRunID := make(map[string]string)  // dagRunId -> matched deviceID
	if base := strings.TrimRight(strings.TrimSpace(cfg.DaguBaseURL), "/"); base != "" {
		runs := fetchDaguActiveRuns(ctx, client, base, strings.TrimSpace(cfg.DaguToken))
		for _, r := range runs {
			st := strings.ToLower(strings.TrimSpace(r.StatusLabel))
			worker := strings.TrimSpace(r.WorkerID)
			devID := ""
			if worker != "" && !strings.EqualFold(worker, "none") {
				devID = matchWorkerToDevice(byID, worker)
				if _, exists := byID[devID]; !exists {
					byID[devID] = &DeviceInfo{ID: devID, Role: "worker", Status: DeviceOffline}
				}
			}
			switch st {
			case "running":
				if devID != "" {
					online[devID] = true
				}
				if r.DAGRunID != "" {
					daguRunningByRunID[r.DAGRunID] = devID
				}
			case "queued", "not_started":
				if r.DAGRunID != "" {
					daguQueuedByRunID[r.DAGRunID] = devID
				}
			}
		}
	}

	// 4. Inspect non-terminal assistant tasks and attribute working/pending counts cleanly without double-counting.
	totalWorking := 0
	totalPending := 0
	consumedRuns := make(map[string]bool)

	if store != nil {
		activeTasks, err := store.ListTasks(ctx, TaskFilter{ExcludeTerminal: true, Limit: 100})
		if err != nil {
			return DeviceFleetSnapshot{}, fmt.Errorf("list tasks for /devices: %w", err)
		}
		for _, task := range activeTasks {
			isWorking := task.Status == contracts.TaskActive
			matchedDev := ""

			// Inspect outbox actions for matching Dagu run state or explicit worker selector.
			if actions, aerr := store.ListOutboxByTask(ctx, task.ID); aerr == nil {
				for _, act := range actions {
					if dev, ok := daguRunningByRunID[act.ActionID]; ok {
						isWorking = true
						consumedRuns[act.ActionID] = true
						if dev != "" {
							matchedDev = dev
						}
						break
					}
					if dev, ok := daguQueuedByRunID[act.ActionID]; ok {
						consumedRuns[act.ActionID] = true
						if dev != "" && matchedDev == "" {
							matchedDev = dev
						}
					}
					if matchedDev == "" && !strings.HasPrefix(strings.ToLower(act.Consumer), "reply.") {
						var intent contracts.WorkIntent
						if json.Unmarshal(act.Payload, &intent) == nil {
							if node := strings.TrimSpace(intent.Constraints.WorkerSelector["node"]); node != "" {
								if cand := matchRouteToDevice(byID, node); byID[cand] != nil {
									matchedDev = cand
								}
							}
						}
					}
				}
			}
			if matchedDev == "" && task.OriginChannel != nil {
				addr := strings.TrimSpace(task.OriginChannel.Address)
				if addr != "" && byID[addr] != nil {
					matchedDev = addr
				}
			}

			if isWorking {
				totalWorking++
				if matchedDev != "" && byID[matchedDev] != nil {
					byID[matchedDev].Working++
				}
			} else {
				totalPending++
				if matchedDev != "" && byID[matchedDev] != nil {
					byID[matchedDev].Pending++
				}
			}
		}
	}

	// Include any unlinked Dagu runs (e.g. scheduled cron DAGs) not tied to an assistant task.
	for runID, devID := range daguRunningByRunID {
		if consumedRuns[runID] {
			continue
		}
		totalWorking++
		if devID != "" && byID[devID] != nil {
			byID[devID].Working++
		}
	}
	for runID, devID := range daguQueuedByRunID {
		if consumedRuns[runID] {
			continue
		}
		totalPending++
		if devID != "" && byID[devID] != nil {
			byID[devID].Pending++
		}
	}

	// 5. Finalize idle / busy / offline status per device and sort deterministically.
	devices := make([]DeviceInfo, 0, len(byID))
	for id, info := range byID {
		switch {
		case info.Working > 0:
			info.Status = DeviceBusy
		case online[id]:
			info.Status = DeviceIdle
		default:
			info.Status = DeviceOffline
		}
		devices = append(devices, *info)
	}
	statusRank := func(s DeviceStatus) int {
		switch s {
		case DeviceBusy:
			return 0
		case DeviceIdle:
			return 1
		default:
			return 2
		}
	}
	sort.Slice(devices, func(i, j int) bool {
		ri, rj := statusRank(devices[i].Status), statusRank(devices[j].Status)
		if ri != rj {
			return ri < rj
		}
		return devices[i].ID < devices[j].ID
	})

	return DeviceFleetSnapshot{
		Devices:      devices,
		TotalWorking: totalWorking,
		TotalPending: totalPending,
		CheckedAt:    now,
	}, nil
}

func matchRouteToDevice(byID map[string]*DeviceInfo, route string) string {
	key := strings.TrimSpace(route)
	if _, ok := byID[key]; ok {
		return key
	}
	lower := strings.ToLower(key)
	var prefixMatch string
	matches := 0
	for id, info := range byID {
		if strings.EqualFold(id, key) {
			return id
		}
		if info.Role == "worker" && strings.HasPrefix(strings.ToLower(id), lower+"-") {
			prefixMatch = id
			matches++
		}
	}
	if matches == 1 {
		return prefixMatch
	}
	return key
}

func matchWorkerToDevice(byID map[string]*DeviceInfo, workerID string) string {
	key := strings.TrimSpace(workerID)
	if _, ok := byID[key]; ok {
		return key
	}
	token := strings.ToLower(key)
	if idx := strings.IndexByte(token, '-'); idx > 0 {
		token = token[:idx]
	}
	var match string
	count := 0
	for id := range byID {
		if strings.EqualFold(id, key) {
			return id
		}
		idLower := strings.ToLower(id)
		if idLower == token || strings.HasPrefix(idLower, token+"-") {
			match = id
			count++
		}
	}
	if count == 1 {
		return match
	}
	return key
}

func fetchDaguActiveRuns(ctx context.Context, client *http.Client, baseURL, token string) []daguRunLite {
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(qctx, http.MethodGet, baseURL+"/api/v1/dag-runs?limit=50", nil)
	if err != nil {
		return nil
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil
	}
	var payload struct {
		DAGRuns []daguRunLite `json:"dagRuns"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil
	}
	return payload.DAGRuns
}

// FormatDevicesSummary renders a concise, channel-safe plaintext view for /devices.
func FormatDevicesSummary(snap DeviceFleetSnapshot) string {
	busy, idle, offline := 0, 0, 0
	for _, d := range snap.Devices {
		switch d.Status {
		case DeviceBusy:
			busy++
		case DeviceIdle:
			idle++
		default:
			offline++
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Devices: %d (%d busy, %d idle, %d offline) | Tasks: %d working, %d pending",
		len(snap.Devices), busy, idle, offline, snap.TotalWorking, snap.TotalPending)
	if len(snap.Devices) == 0 {
		b.WriteString("\nNo devices configured or observed yet.")
		return b.String()
	}
	for _, d := range snap.Devices {
		if b.Len() > 1400 {
			break
		}
		rolePart := ""
		if d.Role != "" {
			rolePart = " [" + d.Role + "]"
		}
		detail := ""
		switch {
		case d.LastSeen != nil && !snap.CheckedAt.IsZero():
			age := snap.CheckedAt.Sub(*d.LastSeen).Round(time.Second)
			if age < 0 {
				age = 0
			}
			detail = fmt.Sprintf(" (seen %s ago)", age)
		case d.ProbeOK != nil && *d.ProbeOK:
			detail = " (probe ok)"
		case d.ProbeOK != nil && !*d.ProbeOK:
			detail = " (probe down)"
		}
		fmt.Fprintf(&b, "\n- %s%s: %s | working: %d, pending: %d%s",
			d.ID, rolePart, d.Status, d.Working, d.Pending, detail)
	}
	return b.String()
}
