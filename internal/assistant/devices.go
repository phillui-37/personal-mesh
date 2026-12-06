package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// DeviceStatus represents the live availability state of a mesh device or worker.
type DeviceStatus string

const (
	DeviceIdle    DeviceStatus = "idle"
	DeviceBusy    DeviceStatus = "busy"
	DeviceOffline DeviceStatus = "offline"

	defaultDeviceStaleAfter = 3 * time.Minute
	maxDevicesTaskScan      = 100
	maxDevicesDaguScan      = 50
)

// DeviceInfo describes one mesh device/worker and its live task workload.
type DeviceInfo struct {
	contracts.DeviceProfileInfo
	ID            string       `json:"id"`
	Role          string       `json:"role,omitempty"`
	Status        DeviceStatus `json:"status"`
	Health        string       `json:"health,omitempty"`
	HealthReason  string       `json:"health_reason,omitempty"`
	Working       int          `json:"working"`
	Pending       int          `json:"pending"`
	LastSeen      *time.Time   `json:"last_seen,omitempty"`
	ProbeOK       *bool        `json:"probe_ok,omitempty"`
	CodeWorker    bool         `json:"code_worker,omitempty"`
	CurrentJob    string       `json:"current_job,omitempty"`
	LastJob       string       `json:"last_job,omitempty"`
	LastJobStatus string       `json:"last_job_status,omitempty"`
	LastJobAt     *time.Time   `json:"last_job_at,omitempty"`
}

// DeviceFleetSnapshot captures all known mesh devices and aggregate working/pending task counts.
type DeviceFleetSnapshot struct {
	daguDiscovery bool              // Dagu history is bounded and cannot disprove worker membership.
	TaskNodes     map[string]string `json:"task_nodes,omitempty"`
	Devices       []DeviceInfo      `json:"devices"`
	TotalWorking  int               `json:"total_working"`
	TotalPending  int               `json:"total_pending"`
	Partial       bool              `json:"partial,omitempty"`
	CheckedAt     time.Time         `json:"checked_at"`
}

// DeviceStatusProvider builds a live fleet snapshot for deterministic Lane 1 commands like /devices.
type DeviceStatusProvider func(ctx context.Context) (DeviceFleetSnapshot, error)

// DeviceActivityTracker records authenticated device activity in memory for lightweight presence detection.
type DeviceActivityTracker struct {
	mu          sync.RWMutex
	roles       map[string]string
	owners      map[string]string
	codeWorkers map[string]bool
	lastSee     map[string]time.Time
}

// NewDeviceActivityTracker initializes a tracker seeded with configured device token identities.
// Synthetic internal roles (verifier, scheduler) are omitted from user-facing device listings.
func NewDeviceActivityTracker(deviceTokens map[string]DeviceIdentity) *DeviceActivityTracker {
	t := &DeviceActivityTracker{
		roles:       make(map[string]string),
		owners:      make(map[string]string),
		codeWorkers: make(map[string]bool),
		lastSee:     make(map[string]time.Time),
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
		t.owners[devID] = strings.TrimSpace(id.OwnerID)
		if id.CodeWorker || role == "worker" {
			t.codeWorkers[devID] = true
		}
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
	ID         string
	Role       string
	OwnerID    string
	CodeWorker bool
	LastSeen   *time.Time
}

func (t *DeviceActivityTracker) list(ownerFilter string) []trackedDevice {
	if t == nil {
		return nil
	}
	ownerFilter = strings.TrimSpace(ownerFilter)
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]trackedDevice, 0, len(t.roles))
	for id, role := range t.roles {
		owner := t.owners[id]
		if ownerFilter != "" && owner != "" && !strings.EqualFold(owner, ownerFilter) {
			continue
		}
		entry := trackedDevice{ID: id, Role: role, OwnerID: owner, CodeWorker: t.codeWorkers[id]}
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
	CircuitBreaker *WorkerCircuitBreaker
	OwnerID        string
	RouteProbeURLs map[string]string
	ProbeTokens    map[string]string
	DaguBaseURL    string
	DaguToken      string
	StaleAfter     time.Duration
	ProbeTimeout   time.Duration
	HTTPClient     *http.Client
}

type daguRunLite struct {
	Name        string `json:"name"`
	DAGRunID    string `json:"dagRunId"`
	StatusLabel string `json:"statusLabel"`
	WorkerID    string `json:"workerId"`
	FinishedAt  string `json:"finishedAt"`
	StartedAt   string `json:"startedAt"`
	QueuedAt    string `json:"queuedAt"`
}

func safeNoRedirectClient(base *http.Client, timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 1500 * time.Millisecond
	}
	if base == nil {
		return &http.Client{
			Timeout: timeout,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	cp := *base
	if cp.Timeout <= 0 || cp.Timeout > timeout {
		cp.Timeout = timeout
	}
	cp.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &cp
}

// BuildDeviceFleetSnapshot collects device presence (activity tracker + parallel route probes + Dagu runs)
// and active/pending task counts under tight timeouts without blocking Lane 1.
func BuildDeviceFleetSnapshot(ctx context.Context, store PriorityQueueStore, cfg DeviceFleetConfig, now time.Time) (DeviceFleetSnapshot, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	staleAfter := cfg.StaleAfter
	if staleAfter <= 0 {
		staleAfter = defaultDeviceStaleAfter
	}
	probeTimeout := cfg.ProbeTimeout
	if probeTimeout <= 0 {
		probeTimeout = 1500 * time.Millisecond
	}
	client := safeNoRedirectClient(cfg.HTTPClient, probeTimeout)

	byID := make(map[string]*DeviceInfo)
	online := make(map[string]bool)

	// 1. Seed configured devices scoped to OwnerID (when provided) and check heartbeat freshness.
	for _, td := range cfg.Tracker.list(cfg.OwnerID) {
		info := &DeviceInfo{
			ID:         td.ID,
			Role:       td.Role,
			Status:     DeviceOffline,
			LastSeen:   td.LastSeen,
			CodeWorker: td.CodeWorker,
		}
		if td.LastSeen != nil && now.Sub(*td.LastSeen) <= staleAfter {
			online[td.ID] = true
		}
		byID[td.ID] = info
	}

	// 2. Run route probes AND Dagu active-run query concurrently under the same bounded deadline.
	type probeRes struct {
		route string
		ok    bool
	}
	probeCh := make(chan probeRes, len(cfg.RouteProbeURLs))
	var daguRuns []daguRunLite
	var daguPartial bool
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
			pctx, cancel := context.WithTimeout(ctx, probeTimeout)
			defer cancel()
			req, err := http.NewRequestWithContext(pctx, http.MethodGet, targetURL, nil)
			if err != nil {
				probeCh <- probeRes{route: routeName, ok: false}
				return
			}
			if tok != "" {
				req.Header.Set("Authorization", "Bearer "+tok)
			}
			resp, err := client.Do(req)
			if err != nil {
				probeCh <- probeRes{route: routeName, ok: false}
				return
			}
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			probeCh <- probeRes{route: routeName, ok: resp.StatusCode >= 200 && resp.StatusCode < 300}
		}(rName, u, strings.TrimSpace(cfg.ProbeTokens[rName]))
	}

	if base := strings.TrimRight(strings.TrimSpace(cfg.DaguBaseURL), "/"); base != "" {
		wg.Add(1)
		go func(daguBase, tok string) {
			defer wg.Done()
			daguRuns, daguPartial = fetchDaguActiveRuns(ctx, client, daguBase, tok, probeTimeout)
		}(base, strings.TrimSpace(cfg.DaguToken))
	}

	wg.Wait()
	close(probeCh)

	for pr := range probeCh {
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
			// Clear probe-only transient blips while keeping execution/meltdown circuit breakers intact.
			if cfg.CircuitBreaker != nil {
				cfg.CircuitBreaker.RecordProbeSuccess(targetID)
			}
		} else if cfg.CircuitBreaker != nil {
			cfg.CircuitBreaker.RecordProbeFailure(targetID, "health probe failed", now)
		}
	}

	daguRunningByRunID := make(map[string]string) // dagRunId -> matched deviceID
	daguQueuedByRunID := make(map[string]string)  // dagRunId -> matched deviceID
	for _, r := range daguRuns {
		st := strings.ToLower(strings.TrimSpace(r.StatusLabel))
		worker := strings.TrimSpace(r.WorkerID)
		dagName := strings.TrimSpace(r.Name)
		devID := ""
		if worker != "" && !strings.EqualFold(worker, "none") {
			devID = matchWorkerToDevice(byID, worker)
			if _, exists := byID[devID]; !exists {
				byID[devID] = &DeviceInfo{ID: devID, Role: "worker", Status: DeviceOffline}
			}
			byID[devID].CodeWorker = true
		}
		switch st {
		case "running":
			if devID != "" {
				online[devID] = true
				if byID[devID].CurrentJob == "" && dagName != "" {
					byID[devID].CurrentJob = dagName
				}
			}
			if r.DAGRunID != "" {
				daguRunningByRunID[r.DAGRunID] = devID
			}
		case "queued", "not_started":
			if r.DAGRunID != "" {
				daguQueuedByRunID[r.DAGRunID] = devID
			}
		default:
			if devID != "" && dagName != "" && byID[devID].LastJob == "" {
				byID[devID].LastJob = dagName
				byID[devID].LastJobStatus = st
				for _, tsRaw := range []string{r.FinishedAt, r.StartedAt, r.QueuedAt} {
					if ts, perr := time.Parse(time.RFC3339, strings.TrimSpace(tsRaw)); perr == nil {
						cp := ts.UTC()
						byID[devID].LastJobAt = &cp
						if now.Sub(cp) <= staleAfter {
							online[devID] = true
						}
						break
					}
				}
			}
		}
	}
	for _, info := range byID {
		if info.Role == "worker" {
			info.CodeWorker = true
		}
	}

	// 3. Inspect non-terminal assistant tasks and attribute working/pending counts cleanly without double-counting.
	totalWorking := 0
	totalPending := 0
	partial := daguPartial
	taskNodes := make(map[string]string)
	consumedRuns := make(map[string]bool)

	if store != nil {
		activeTasks, err := store.ListTasks(ctx, TaskFilter{ExcludeTerminal: true, Limit: maxDevicesTaskScan + 1})
		if err != nil {
			return DeviceFleetSnapshot{}, fmt.Errorf("list tasks for /devices: %w", err)
		}
		if len(activeTasks) > maxDevicesTaskScan {
			partial = true
			activeTasks = activeTasks[:maxDevicesTaskScan]
		}
		for _, task := range activeTasks {
			actions, aerr := store.ListOutboxByTask(ctx, task.ID)
			if aerr != nil {
				return DeviceFleetSnapshot{}, fmt.Errorf("list outbox for task %s: %w", task.ID, aerr)
			}
			isWorking := task.Status == contracts.TaskActive
			matchedDev := ""
			runningDev, queuedDev := "", ""
			linkedRunningCount := 0
			linkedQueuedCount := 0
			workerlessRunning, workerlessQueued := 0, 0

			// Scan ALL outbox actions so multi-action tasks never double-count sibling runs.
			for _, act := range actions {
				if dev, ok := daguRunningByRunID[act.ActionID]; ok {
					isWorking = true
					consumedRuns[act.ActionID] = true
					linkedRunningCount++
					if dev != "" {
						if byID[dev] != nil {
							byID[dev].Working++
						}
						if runningDev == "" {
							runningDev = dev
						}
					} else {
						workerlessRunning++
					}
					continue
				}
				if dev, ok := daguQueuedByRunID[act.ActionID]; ok {
					consumedRuns[act.ActionID] = true
					linkedQueuedCount++
					if dev != "" {
						if byID[dev] != nil {
							byID[dev].Pending++
						}
						if queuedDev == "" {
							queuedDev = dev
						}
					} else {
						workerlessQueued++
					}
					continue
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
			// Prefer observed execution over queued runs and requested selectors.
			if runningDev != "" {
				matchedDev = runningDev
			} else if queuedDev != "" {
				matchedDev = queuedDev
			}
			if matchedDev != "" {
				taskNodes[task.ID] = matchedDev
			} else {
				matchedDev = taskNodeFallback(byID, task)
			}

			if linkedRunningCount > 0 || linkedQueuedCount > 0 {
				// Dagu can report a linked run before assigning a worker. Count
				// those runs on the task's resolved node when it is in the fleet.
				if node := byID[matchedDev]; node != nil {
					node.Working += workerlessRunning
					node.Pending += workerlessQueued
				}
				totalWorking += linkedRunningCount
				totalPending += linkedQueuedCount
				continue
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

	// 4. Finalize idle / busy / offline status and health state per device and sort deterministically.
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
		if info.Status == DeviceOffline {
			info.Health = "offline"
		} else {
			info.Health = "healthy"
		}
		if cfg.CircuitBreaker != nil {
			hs := cfg.CircuitBreaker.State(id, now)
			if hs.Health != "healthy" {
				info.Health = hs.Health
				info.HealthReason = hs.Reason
			}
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
		daguDiscovery: strings.TrimSpace(cfg.DaguBaseURL) != "",
		Devices:       devices,
		TaskNodes:     taskNodes,
		TotalWorking:  totalWorking,
		TotalPending:  totalPending,
		Partial:       partial,
		CheckedAt:     now,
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

var taskSummaryWorker = regexp.MustCompile(`\bworker=([A-Za-z0-9._-]+)`)

// Keep task-only attribution aligned with Cockpit's inferTaskNode.
func taskNodeFallback(byID map[string]*DeviceInfo, task contracts.Task) string {
	if match := taskSummaryWorker.FindStringSubmatch(task.Summary); match != nil {
		return matchWorkerToDevice(byID, match[1])
	}
	if task.OriginChannel != nil && task.OriginChannel.Channel == "web" && strings.TrimSpace(task.Pool) == "" {
		switch task.Status {
		case contracts.TaskWaitingWorker, contracts.TaskWaitingConsumer, contracts.TaskWaitingApproval:
		default:
			addr := strings.TrimSpace(task.OriginChannel.Address)
			for id := range byID {
				if strings.EqualFold(id, addr) {
					return id
				}
			}
		}
	}
	return "control-plane"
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

func fetchDaguActiveRuns(ctx context.Context, client *http.Client, baseURL, token string, timeout time.Duration) ([]daguRunLite, bool) {
	qctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	url := fmt.Sprintf("%s/api/v1/dag-runs?limit=%d", baseURL, maxDevicesDaguScan)
	req, err := http.NewRequestWithContext(qctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, false
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, false
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, false
	}
	var payload struct {
		DAGRuns []daguRunLite `json:"dagRuns"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, false
	}
	return payload.DAGRuns, len(payload.DAGRuns) >= maxDevicesDaguScan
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
	partialSuffix := ""
	if snap.Partial {
		partialSuffix = " (partial)"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Devices: %d (%d busy, %d idle, %d offline) | Tasks: %d working, %d pending%s",
		len(snap.Devices), busy, idle, offline, snap.TotalWorking, snap.TotalPending, partialSuffix)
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
		healthPart := ""
		if d.Health == "unhealthy" || d.Health == "degraded" {
			if d.HealthReason != "" {
				healthPart = fmt.Sprintf(" [%s: %s]", d.Health, d.HealthReason)
			} else {
				healthPart = " [" + d.Health + "]"
			}
		}
		fmt.Fprintf(&b, "\n- %s%s: %s%s | working: %d, pending: %d%s",
			d.ID, rolePart, d.Status, healthPart, d.Working, d.Pending, detail)
	}
	return b.String()
}
