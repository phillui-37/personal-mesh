package guards

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// DefaultGamingGuardReason is the canonical guard reason when a blocked process is active.
const DefaultGamingGuardReason = "gaming_guard_active"
const DefaultMaxFutureSkew = 5 * time.Second

// Guard evaluates whether a node may admit new inference or execution requests.
type Guard interface {
	Status(ctx context.Context) contracts.GuardStatus
}

// GuardBusyErrorPayload returns the canonical OpenAI-compatible 503 error payload for a non-ready guard.
func GuardBusyErrorPayload(status contracts.GuardStatus) contracts.OpenAIErrorPayload {
	reason := status.Reason
	if reason == "" {
		reason = string(status.State)
	}
	return contracts.OpenAIErrorPayload{
		Error: contracts.OpenAIErrorDetail{
			Message: "node admission guard is not ready",
			Type:    "service_unavailable",
			Code:    "node_guard_busy",
			Reason:  reason,
		},
	}
}

func isValidGuardState(s contracts.GuardState) bool {
	switch s {
	case contracts.GuardReady, contracts.GuardBusy, contracts.GuardDraining, contracts.GuardOffline:
		return true
	default:
		return false
	}
}

// StaticGuard returns a configured, runtime-toggleable GuardStatus.
type StaticGuard struct {
	mu     sync.RWMutex
	state  contracts.GuardState
	reason string
	now    func() time.Time
}

// NewStaticGuard creates a StaticGuard with the given initial state and optional reason.
func NewStaticGuard(state contracts.GuardState, reason string) *StaticGuard {
	if !isValidGuardState(state) {
		state = contracts.GuardOffline
	}
	return &StaticGuard{
		state:  state,
		reason: reason,
		now:    time.Now,
	}
}

func (g *StaticGuard) WithClock(now func() time.Time) *StaticGuard {
	if now != nil {
		g.mu.Lock()
		g.now = now
		g.mu.Unlock()
	}
	return g
}

// Set updates the guard's state and reason safely for concurrent callers.
func (g *StaticGuard) Set(state contracts.GuardState, reason string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !isValidGuardState(state) {
		state = contracts.GuardOffline
	}
	g.state = state
	g.reason = reason
}

// Status implements Guard.
func (g *StaticGuard) Status(_ context.Context) contracts.GuardStatus {
	g.mu.RLock()
	state := g.state
	reason := g.reason
	nowFn := g.now
	g.mu.RUnlock()
	if nowFn == nil {
		nowFn = time.Now
	}
	return contracts.GuardStatus{
		State:     state,
		Reason:    reason,
		CheckedAt: nowFn().UTC(),
	}
}

// FileGuard reads a JSON or single-line state file on each Status check.
// JSON format: {"state":"busy","reason":"gaming_guard_active"}
// Plain text format: "ready" or "busy:gaming_guard_active"
type FileGuard struct {
	path                string
	missingState        contracts.GuardState
	missingReason       string
	maxAge              time.Duration
	maxFutureSkew       time.Duration
	maxFutureSkewSet    bool
	invalidConfigReason string
	now                 func() time.Time
}

type optionalTimestamp struct {
	present bool
	null    bool
	value   time.Time
}

func (t *optionalTimestamp) UnmarshalJSON(data []byte) error {
	t.present = true
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		t.null = true
		return nil
	}
	return json.Unmarshal(data, &t.value)
}

type fileGuardReadPayload struct {
	State     contracts.GuardState `json:"state"`
	Reason    string               `json:"reason"`
	UpdatedAt optionalTimestamp    `json:"updated_at"`
}

type fileGuardWritePayload struct {
	State     contracts.GuardState `json:"state"`
	Reason    string               `json:"reason,omitempty"`
	UpdatedAt *time.Time           `json:"updated_at,omitempty"`
}

func readGuardFileSnapshot(path string) ([]byte, time.Time, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, time.Time{}, err
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, time.Time{}, err
	}
	return raw, fi.ModTime().UTC(), nil
}

// FileGuardOption customizes FileGuard behavior.
type FileGuardOption func(*FileGuard)

func WithFailClosedOnMissing(reason string) FileGuardOption {
	return func(g *FileGuard) {
		g.missingState = contracts.GuardOffline
		g.missingReason = strings.TrimSpace(reason)
		if g.missingReason == "" {
			g.missingReason = "guard_file_missing"
		}
	}
}

func WithMaxAge(maxAge time.Duration) FileGuardOption {
	return func(g *FileGuard) {
		if maxAge < 0 {
			g.invalidConfigReason = "guard_config_invalid"
		} else {
			g.maxAge = maxAge
		}
	}
}

func WithMaxFutureSkew(skew time.Duration) FileGuardOption {
	return func(g *FileGuard) {
		g.maxFutureSkewSet = true
		if skew < 0 {
			g.invalidConfigReason = "guard_config_invalid"
		} else {
			g.maxFutureSkew = skew
		}
	}
}

// WithMissingState configures the state returned when the guard file does not exist.
func WithMissingState(state contracts.GuardState, reason string) FileGuardOption {
	return func(g *FileGuard) {
		if isValidGuardState(state) {
			g.missingState = state
			g.missingReason = reason
		}
	}
}

// WithFileClock overrides the clock used for CheckedAt timestamps.
func WithFileClock(now func() time.Time) FileGuardOption {
	return func(g *FileGuard) {
		if now != nil {
			g.now = now
		}
	}
}

// NewFileGuard creates a FileGuard reading from path. By default, a missing file reports GuardReady.
func NewFileGuard(path string, opts ...FileGuardOption) *FileGuard {
	g := &FileGuard{
		path:          path,
		missingState:  contracts.GuardReady,
		maxFutureSkew: DefaultMaxFutureSkew,
		now:           time.Now,
	}
	for _, opt := range opts {
		opt(g)
	}
	if g.maxFutureSkewSet && g.maxAge <= 0 {
		g.invalidConfigReason = "guard_config_invalid"
	}
	return g
}

// Status implements Guard. Corrupted or unreadable files fail closed as GuardOffline.
func (g *FileGuard) Status(_ context.Context) contracts.GuardStatus {
	if g.invalidConfigReason != "" {
		return contracts.GuardStatus{
			State:     contracts.GuardOffline,
			Reason:    g.invalidConfigReason,
			CheckedAt: g.now().UTC(),
		}
	}
	if strings.TrimSpace(g.path) == "" {
		return contracts.GuardStatus{
			State:     contracts.GuardOffline,
			Reason:    "guard_file_path_empty",
			CheckedAt: g.now().UTC(),
		}
	}
	raw, fileModTime, err := readGuardFileSnapshot(g.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return contracts.GuardStatus{
				State:     g.missingState,
				Reason:    g.missingReason,
				CheckedAt: g.now().UTC(),
			}
		}
		return contracts.GuardStatus{
			State:     contracts.GuardOffline,
			Reason:    "guard_file_read_error",
			CheckedAt: g.now().UTC(),
		}
	}
	checkedAt := g.now().UTC()

	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return contracts.GuardStatus{
			State:     contracts.GuardOffline,
			Reason:    "guard_file_empty",
			CheckedAt: checkedAt,
		}
	}

	if strings.HasPrefix(trimmed, "{") {
		var payload fileGuardReadPayload
		dec := json.NewDecoder(strings.NewReader(trimmed))
		failClosed := func() contracts.GuardStatus {
			return contracts.GuardStatus{State: contracts.GuardOffline, Reason: "guard_file_invalid", CheckedAt: checkedAt}
		}
		token, err := dec.Token()
		if err != nil {
			return failClosed()
		}
		if delim, ok := token.(json.Delim); !ok || delim != '{' {
			return failClosed()
		}
		seen := make(map[string]struct{})
		for dec.More() {
			token, err = dec.Token()
			if err != nil {
				return failClosed()
			}
			key, ok := token.(string)
			if !ok {
				return failClosed()
			}
			var field string
			switch {
			case strings.EqualFold(key, "state"):
				field = "state"
				if _, exists := seen[field]; exists {
					return failClosed()
				}
				err = dec.Decode(&payload.State)
			case strings.EqualFold(key, "reason"):
				field = "reason"
				if _, exists := seen[field]; exists {
					return failClosed()
				}
				err = dec.Decode(&payload.Reason)
			case strings.EqualFold(key, "updated_at"):
				field = "updated_at"
				if _, exists := seen[field]; exists {
					return failClosed()
				}
				err = dec.Decode(&payload.UpdatedAt)
			default:
				return failClosed()
			}
			if err != nil {
				return failClosed()
			}
			seen[field] = struct{}{}
		}
		if _, err := dec.Token(); err != nil || !isValidGuardState(payload.State) {
			return failClosed()
		}
		if strings.TrimSpace(trimmed[dec.InputOffset():]) != "" {
			return contracts.GuardStatus{
				State:     contracts.GuardOffline,
				Reason:    "guard_file_invalid",
				CheckedAt: checkedAt,
			}
		}
		if g.maxAge > 0 {
			var timestamp time.Time
			if payload.UpdatedAt.present {
				if payload.UpdatedAt.null || payload.UpdatedAt.value.IsZero() {
					return contracts.GuardStatus{State: contracts.GuardOffline, Reason: "guard_file_stale", CheckedAt: checkedAt}
				}
				timestamp = payload.UpdatedAt.value.UTC()
			} else {
				timestamp = fileModTime
			}
			if !g.isFresh(checkedAt, timestamp) {
				return contracts.GuardStatus{State: contracts.GuardOffline, Reason: "guard_file_stale", CheckedAt: checkedAt}
			}
		}
		return contracts.GuardStatus{
			State:     payload.State,
			Reason:    strings.TrimSpace(payload.Reason),
			CheckedAt: checkedAt,
		}
	}

	statePart, reasonPart, _ := strings.Cut(trimmed, ":")
	state := contracts.GuardState(strings.ToLower(strings.TrimSpace(statePart)))
	if !isValidGuardState(state) {
		return contracts.GuardStatus{
			State:     contracts.GuardOffline,
			Reason:    "guard_file_invalid",
			CheckedAt: checkedAt,
		}
	}
	if g.maxAge > 0 {
		if !g.isFresh(checkedAt, fileModTime) {
			return contracts.GuardStatus{State: contracts.GuardOffline, Reason: "guard_file_stale", CheckedAt: checkedAt}
		}
	}
	return contracts.GuardStatus{
		State:     state,
		Reason:    strings.TrimSpace(reasonPart),
		CheckedAt: checkedAt,
	}
}

func (g *FileGuard) isFresh(checkedAt, ts time.Time) bool {
	earliest := checkedAt.Add(-g.maxAge)
	latest := checkedAt.Add(g.maxFutureSkew)
	return !ts.Before(earliest) && !ts.After(latest)
}

// WriteFileGuardState writes a JSON guard state file for FileGuard using a same-directory
// temporary file and rename. This provides atomic replacement on POSIX/Linux; os.Rename
// replacement atomicity is not guaranteed on Windows.
func WriteFileGuardState(path string, state contracts.GuardState, reason string) error {
	return writeFileGuardPayload(path, fileGuardWritePayload{State: state, Reason: reason})
}

// WriteFileGuardStateAt writes a timestamped JSON guard state file for FileGuard using a
// same-directory temporary file and rename. This provides atomic replacement on POSIX/Linux;
// os.Rename replacement atomicity is not guaranteed on Windows.
func WriteFileGuardStateAt(path string, state contracts.GuardState, reason string, updatedAt time.Time) error {
	ts := updatedAt.UTC()
	return writeFileGuardPayload(path, fileGuardWritePayload{State: state, Reason: reason, UpdatedAt: &ts})
}

func writeFileGuardPayload(path string, payload fileGuardWritePayload) error {
	state := payload.State
	if !isValidGuardState(state) {
		return fmt.Errorf("invalid guard state %q", state)
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".guard-state-*")
	if err != nil {
		return fmt.Errorf("create temp guard file: %w", err)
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

// ProcessLister returns currently running process image names.
type ProcessLister func(ctx context.Context) ([]string, error)

// ProcessGuard denies admission when any configured blocked process is running.
type ProcessGuard struct {
	blocked    map[string]struct{}
	busyReason string
	lister     ProcessLister
	now        func() time.Time
}

// ProcessGuardOption customizes ProcessGuard.
type ProcessGuardOption func(*ProcessGuard)

// WithProcessLister sets a custom process lister (useful for deterministic testing).
func WithProcessLister(lister ProcessLister) ProcessGuardOption {
	return func(g *ProcessGuard) {
		if lister != nil {
			g.lister = lister
		}
	}
}

// WithBusyReason overrides the GuardStatus.Reason returned when a blocked process is active.
func WithBusyReason(reason string) ProcessGuardOption {
	return func(g *ProcessGuard) {
		if strings.TrimSpace(reason) != "" {
			g.busyReason = strings.TrimSpace(reason)
		}
	}
}

// WithProcessClock overrides the clock used for CheckedAt timestamps.
func WithProcessClock(now func() time.Time) ProcessGuardOption {
	return func(g *ProcessGuard) {
		if now != nil {
			g.now = now
		}
	}
}

// NewProcessGuard creates a ProcessGuard blocking admission when any process in blockedProcesses is active.
func NewProcessGuard(blockedProcesses []string, opts ...ProcessGuardOption) *ProcessGuard {
	blocked := make(map[string]struct{}, len(blockedProcesses))
	for _, name := range blockedProcesses {
		if norm := normalizeProcessName(name); norm != "" {
			blocked[norm] = struct{}{}
		}
	}
	g := &ProcessGuard{
		blocked:    blocked,
		busyReason: DefaultGamingGuardReason,
		lister:     DefaultProcessLister,
		now:        time.Now,
	}
	for _, opt := range opts {
		opt(g)
	}
	return g
}

// Status implements Guard.
func (g *ProcessGuard) Status(ctx context.Context) contracts.GuardStatus {
	checkedAt := g.now().UTC()
	if len(g.blocked) == 0 {
		return contracts.GuardStatus{
			State:     contracts.GuardReady,
			CheckedAt: checkedAt,
		}
	}
	procs, err := g.lister(ctx)
	if err != nil {
		return contracts.GuardStatus{
			State:     contracts.GuardOffline,
			Reason:    "process_probe_failed",
			CheckedAt: checkedAt,
		}
	}
	for _, proc := range procs {
		if _, match := g.blocked[normalizeProcessName(proc)]; match {
			return contracts.GuardStatus{
				State:     contracts.GuardBusy,
				Reason:    g.busyReason,
				CheckedAt: checkedAt,
			}
		}
	}
	return contracts.GuardStatus{
		State:     contracts.GuardReady,
		CheckedAt: checkedAt,
	}
}

func normalizeProcessName(name string) string {
	s := strings.TrimSpace(name)
	if s == "" {
		return ""
	}
	// Keep base filename if a full path is supplied.
	if idx := strings.LastIndexAny(s, `/\`); idx >= 0 {
		s = s[idx+1:]
	}
	s = strings.ToLower(s)
	s = strings.TrimSuffix(s, ".exe")
	return s
}

// DefaultProcessLister inspects running processes using OS-native stdlib mechanisms.
func DefaultProcessLister(ctx context.Context) ([]string, error) {
	switch runtime.GOOS {
	case "linux":
		return listLinuxProcNames()
	case "windows":
		return listWindowsTasklist(ctx)
	default:
		return listUnixPS(ctx)
	}
}

func listLinuxProcNames() ([]string, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, fmt.Errorf("read /proc: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("/proc", e.Name(), "comm"))
		if err != nil {
			continue
		}
		if name := strings.TrimSpace(string(raw)); name != "" {
			names = append(names, name)
		}
	}
	return names, nil
}

func listWindowsTasklist(ctx context.Context) ([]string, error) {
	out, err := exec.CommandContext(ctx, "tasklist", "/FO", "CSV", "/NH").Output()
	if err != nil {
		return nil, fmt.Errorf("tasklist: %w", err)
	}
	lines := strings.Split(string(out), "\n")
	names := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || !strings.HasPrefix(line, `"`) {
			continue
		}
		rest := line[1:]
		end := strings.IndexByte(rest, '"')
		if end > 0 {
			names = append(names, rest[:end])
		}
	}
	return names, nil
}

func listUnixPS(ctx context.Context) ([]string, error) {
	out, err := exec.CommandContext(ctx, "ps", "-eo", "comm=").Output()
	if err != nil {
		return nil, fmt.Errorf("ps: %w", err)
	}
	lines := strings.Split(string(out), "\n")
	names := make([]string, 0, len(lines))
	for _, line := range lines {
		if name := strings.TrimSpace(line); name != "" {
			names = append(names, name)
		}
	}
	return names, nil
}

// CompositeGuard evaluates multiple guards in order and returns the first non-ready status.
type CompositeGuard struct {
	guards []Guard
	now    func() time.Time
}

// NewCompositeGuard combines multiple guards; all must report GuardReady for admission.
func NewCompositeGuard(guards ...Guard) *CompositeGuard {
	filtered := make([]Guard, 0, len(guards))
	for _, g := range guards {
		if g != nil {
			filtered = append(filtered, g)
		}
	}
	return &CompositeGuard{guards: filtered, now: time.Now}
}

// Status implements Guard.
func (c *CompositeGuard) Status(ctx context.Context) contracts.GuardStatus {
	for _, g := range c.guards {
		st := g.Status(ctx)
		if st.State != contracts.GuardReady {
			return st
		}
	}
	return contracts.GuardStatus{
		State:     contracts.GuardReady,
		CheckedAt: c.now().UTC(),
	}
}
