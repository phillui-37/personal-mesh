package logagent

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
)

const (
	stateFileName = "log_agent_state.json"
	spoolFileName = "log_agent_spool.jsonl"

	maxBackoff = 60 * time.Second
)

type fileCheckpoint struct {
	Offset        int64     `json:"offset"`
	Size          int64     `json:"size"`
	FirstLineHash string    `json:"first_line_hash,omitempty"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type agentState struct {
	Files map[string]fileCheckpoint `json:"files"`
}

// TickStats reports outcomes of a single collect + ship cycle (useful for tests & --once).
type TickStats struct {
	Collected int `json:"collected"`
	Sent      int `json:"sent"`
	Spooled   int `json:"spooled"`
	Dropped   int `json:"dropped"`
}

// Worker is an opt-in per-device log collector and shipper.
// It tails local allowlisted component log files, scrubs secrets on-device,
// buffers offline in a bounded local spool, and pushes batches to assistant-core.
type Worker struct {
	cfg     Config
	token   string
	secrets []string
	client  *http.Client
	logger  *slog.Logger
	clock   func() time.Time

	mu           sync.Mutex
	state        agentState
	stateLoaded  bool
	backoffUntil time.Time
	backoffDur   time.Duration
	lastErrKey   string
}

// NewWorker constructs a per-device log worker.
func NewWorker(cfg Config, authToken string, secrets []string, logger *slog.Logger) (*Worker, error) {
	cfg.ApplyDefaults()
	if err := cfg.Validate(false); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.ServerURL) == "" {
		return nil, errors.New("log_agent server_url is required")
	}
	if strings.TrimSpace(cfg.DeviceID) == "" {
		return nil, errors.New("log_agent device_id is required")
	}
	if strings.TrimSpace(cfg.StateDir) == "" {
		return nil, errors.New("log_agent state_dir is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	allSecrets := append([]string(nil), secrets...)
	if tok := strings.TrimSpace(authToken); tok != "" {
		allSecrets = append(allSecrets, tok)
	}
	return &Worker{
		cfg:     cfg,
		token:   strings.TrimSpace(authToken),
		secrets: allSecrets,
		client: &http.Client{
			Timeout: time.Duration(cfg.HTTPTimeoutMS) * time.Millisecond,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		logger: logger,
		clock:  time.Now,
		state:  agentState{Files: make(map[string]fileCheckpoint)},
	}, nil
}

// Run starts the background polling loop until ctx is canceled, performing one
// best-effort flush on shutdown. Never returns a fatal error on transient network issues.
func (w *Worker) Run(ctx context.Context) {
	if w == nil || !w.cfg.Enabled {
		return
	}
	_, _ = w.Tick(ctx)
	ticker := time.NewTicker(w.cfg.PollInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, _ = w.Tick(flushCtx)
			cancel()
			return
		case <-ticker.C:
			_, _ = w.Tick(ctx)
		}
	}
}

// Tick runs one bounded collection pass across all configured local sources,
// appends entries to the bounded local spool, and attempts to flush batches upstream.
func (w *Worker) Tick(ctx context.Context) (TickStats, error) {
	var stats TickStats
	if w == nil || !w.cfg.Enabled {
		return stats, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := os.MkdirAll(w.cfg.StateDir, 0o700); err != nil {
		return stats, fmt.Errorf("create log_agent state_dir: %w", err)
	}
	if !w.stateLoaded {
		w.loadStateLocked()
		w.stateLoaded = true
	}

	now := w.clock().UTC()
	var collected []assistant.ComponentLogEntry

	comps := make([]string, 0, len(w.cfg.Sources))
	for comp := range w.cfg.Sources {
		comps = append(comps, comp)
	}
	sort.Strings(comps)

	stateDirty := false
	for _, rawComp := range comps {
		comp := strings.ToLower(strings.TrimSpace(rawComp))
		srcPath := strings.TrimSpace(w.cfg.Sources[rawComp])
		entries, changed, err := w.collectSourceLocked(comp, srcPath, now)
		if err != nil {
			w.logTransitionLocked("source:"+comp, "log_agent source read skipped", "component", comp, "error", err.Error())
			continue
		}
		if changed {
			stateDirty = true
		}
		collected = append(collected, entries...)
	}
	stats.Collected = len(collected)

	spoolEntries, err := w.readSpoolLocked()
	if err != nil {
		w.logTransitionLocked("spool_read", "log_agent spool read failed", "error", err.Error())
		spoolEntries = nil
	}
	if len(collected) > 0 {
		spoolEntries = append(spoolEntries, collected...)
	}

	// Enforce bounded local spool size (drop oldest entries on overflow).
	spoolEntries, dropped := trimEntriesToMaxBytes(spoolEntries, w.cfg.MaxSpoolBytes)
	stats.Dropped = dropped

	// Attempt delivery if not currently in backoff.
	if len(spoolEntries) > 0 && (w.backoffUntil.IsZero() || !now.Before(w.backoffUntil)) {
		for len(spoolEntries) > 0 {
			n := w.cfg.BatchSize
			if n > len(spoolEntries) {
				n = len(spoolEntries)
			}
			batch := spoolEntries[:n]
			status, shipErr := w.shipBatch(ctx, batch)
			if shipErr == nil {
				stats.Sent += len(batch)
				spoolEntries = spoolEntries[n:]
				w.backoffDur = 0
				w.backoffUntil = time.Time{}
				w.lastErrKey = ""
				continue
			}
			if status == http.StatusBadRequest {
				// Drop malformed batch so a poison record never wedges the spool.
				stats.Dropped += len(batch)
				spoolEntries = spoolEntries[n:]
				w.logTransitionLocked("http_400", "log_agent dropped rejected batch", "error", shipErr.Error())
				continue
			}
			// Transient failure (offline, 503 disabled, 429 rate limited, 5xx) -> keep spooled & back off.
			w.advanceBackoffLocked(now)
			w.logTransitionLocked(fmt.Sprintf("ship_%d", status), "log_agent upstream unavailable; keeping logs in local spool", "status", status, "spooled", len(spoolEntries), "backoff_sec", int(w.backoffDur.Seconds()), "error", shipErr.Error())
			break
		}
	}

	stats.Spooled = len(spoolEntries)
	if err := w.writeSpoolLocked(spoolEntries); err != nil {
		w.logTransitionLocked("spool_write", "log_agent spool write failed", "error", err.Error())
	}
	if stateDirty {
		if err := w.saveStateLocked(); err != nil {
			w.logTransitionLocked("state_write", "log_agent checkpoint write failed", "error", err.Error())
		}
	}
	return stats, nil
}

func (w *Worker) logTransitionLocked(key, msg string, attrs ...any) {
	if w.lastErrKey == key {
		return
	}
	w.lastErrKey = key
	args := append([]any{"log_agent_internal", true}, attrs...)
	w.logger.Warn(msg, args...)
}

func (w *Worker) advanceBackoffLocked(now time.Time) {
	if w.backoffDur <= 0 {
		w.backoffDur = 2 * time.Second
	} else {
		w.backoffDur *= 2
		if w.backoffDur > maxBackoff {
			w.backoffDur = maxBackoff
		}
	}
	w.backoffUntil = now.Add(w.backoffDur)
}

func (w *Worker) collectSourceLocked(component, rawPath string, now time.Time) ([]assistant.ComponentLogEntry, bool, error) {
	absPath, err := filepath.Abs(rawPath)
	if err != nil {
		return nil, false, err
	}
	parentDir := filepath.Dir(absPath)
	resolvedDir, err := filepath.EvalSymlinks(parentDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if filepath.Clean(resolvedDir) != filepath.Clean(parentDir) {
		return nil, false, errors.New("log source directory must not contain symlinks")
	}
	baseName := filepath.Base(absPath)
	root, err := os.OpenRoot(resolvedDir)
	if err != nil {
		return nil, false, err
	}
	defer root.Close()

	linfo, err := root.Lstat(baseName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !linfo.Mode().IsRegular() {
		return nil, false, errors.New("log source must be a regular file (symlinks rejected)")
	}
	f, err := root.Open(baseName)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()

	size := linfo.Size()
	firstHash := readFileHeaderHash(f)

	cp, seen := w.state.Files[component]
	offset := cp.Offset
	if !seen {
		if w.cfg.StartAtEnd {
			offset = size
		} else if size > defaultInitialTailBytes {
			offset = size - defaultInitialTailBytes
		} else {
			offset = 0
		}
	} else {
		// Detect truncation or log rotation cleanly across OSes.
		if size < cp.Offset || (cp.FirstLineHash != "" && firstHash != "" && firstHash != cp.FirstLineHash) {
			offset = 0
		}
	}

	if size <= offset {
		if !seen || cp.Size != size || cp.FirstLineHash != firstHash {
			w.state.Files[component] = fileCheckpoint{
				Offset:        offset,
				Size:          size,
				FirstLineHash: firstHash,
				UpdatedAt:     now,
			}
			return nil, true, nil
		}
		return nil, false, nil
	}

	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return nil, false, err
	}
	toRead := size - offset
	if toRead > w.cfg.MaxReadBytesTick {
		toRead = w.cfg.MaxReadBytesTick
	}
	buf := make([]byte, toRead)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, false, err
	}
	buf = buf[:n]

	// Only consume complete lines ending in '\n' so partial writes aren't split.
	lastNL := bytes.LastIndexByte(buf, '\n')
	if lastNL < 0 {
		// Wait until the line finishes (unless line exceeds read window, then flush it).
		if int64(len(buf)) < w.cfg.MaxReadBytesTick {
			return nil, false, nil
		}
		lastNL = len(buf) - 1
	}
	consumed := buf[:lastNL+1]
	newOffset := offset + int64(len(consumed))

	// If we jumped mid-file on first sight, drop the leading partial line.
	dropFirst := !seen && offset > 0

	minRank := levelRank(w.cfg.MinLevel)
	var entries []assistant.ComponentLogEntry
	scanner := bufio.NewScanner(bytes.NewReader(consumed))
	scanner.Buffer(make([]byte, 0, 16<<10), 256<<10)
	first := true
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if first {
			first = false
			if dropFirst {
				continue
			}
		}
		if line == "" {
			continue
		}
		// Anti-feedback-loop guard: never re-ship log_agent's own internal diagnostics.
		if strings.Contains(line, `"log_agent_internal":true`) || strings.Contains(line, `log_agent_internal=true`) {
			continue
		}
		entry, ok := parseLogLine(component, baseName, line, w.secrets, now)
		if !ok {
			continue
		}
		if levelRank(entry.Level) < minRank {
			continue
		}
		entries = append(entries, entry)
	}

	w.state.Files[component] = fileCheckpoint{
		Offset:        newOffset,
		Size:          size,
		FirstLineHash: firstHash,
		UpdatedAt:     now,
	}
	return entries, true, nil
}

func readFileHeaderHash(f *os.File) string {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return ""
	}
	head := make([]byte, 256)
	n, _ := f.Read(head)
	if n == 0 {
		return ""
	}
	sum := sha256.Sum256(head[:n])
	return hex.EncodeToString(sum[:8])
}

func parseLogLine(component, sourceFile, line string, secrets []string, now time.Time) (assistant.ComponentLogEntry, bool) {
	entry := assistant.ComponentLogEntry{
		Component:  component,
		Timestamp:  now,
		Level:      "INFO",
		SourceFile: sourceFile,
	}
	if strings.HasPrefix(line, "{") && strings.HasSuffix(line, "}") {
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err == nil && len(obj) > 0 {
			if internal, ok := obj["log_agent_internal"].(bool); ok && internal {
				return assistant.ComponentLogEntry{}, false
			}
			for _, tk := range []string{"time", "ts", "timestamp"} {
				if rawTS, ok := obj[tk].(string); ok && strings.TrimSpace(rawTS) != "" {
					if parsed, perr := time.Parse(time.RFC3339Nano, strings.TrimSpace(rawTS)); perr == nil {
						entry.Timestamp = parsed.UTC()
					} else if parsed, perr := time.Parse(time.RFC3339, strings.TrimSpace(rawTS)); perr == nil {
						entry.Timestamp = parsed.UTC()
					}
					delete(obj, tk)
					break
				}
			}
			for _, lk := range []string{"level", "lvl", "severity"} {
				if rawLvl, ok := obj[lk].(string); ok && strings.TrimSpace(rawLvl) != "" {
					entry.Level = normalizeLevel(rawLvl)
					delete(obj, lk)
					break
				}
			}
			for _, mk := range []string{"msg", "message"} {
				if rawMsg, ok := obj[mk].(string); ok {
					entry.Message = assistant.ScrubComponentLogText(rawMsg, secrets)
					delete(obj, mk)
					break
				}
			}
			if len(obj) > 0 {
				if attrsBytes, err := json.Marshal(obj); err == nil {
					entry.AttrsJSON = assistant.ScrubComponentLogText(string(attrsBytes), secrets)
				}
			}
			if strings.TrimSpace(entry.Message) == "" {
				entry.Message = assistant.ScrubComponentLogText(line, secrets)
			}
			return entry, true
		}
	}

	// Plain-text log line (e.g. x-bridge log.Printf or stderr traceback).
	scrubbed := assistant.ScrubComponentLogText(line, secrets)
	fields := strings.Fields(scrubbed)
	if len(fields) > 0 {
		if parsed, err := time.Parse(time.RFC3339Nano, fields[0]); err == nil {
			entry.Timestamp = parsed.UTC()
		} else if parsed, err := time.Parse(time.RFC3339, fields[0]); err == nil {
			entry.Timestamp = parsed.UTC()
		}
	}
	upper := strings.ToUpper(scrubbed)
	switch {
	case strings.Contains(upper, " ERROR ") || strings.Contains(upper, " FATAL ") || strings.Contains(upper, " PANIC ") || strings.HasPrefix(upper, "ERROR"):
		entry.Level = "ERROR"
	case strings.Contains(upper, " WARN ") || strings.Contains(upper, " WARNING ") || strings.HasPrefix(upper, "WARN"):
		entry.Level = "WARN"
	case strings.Contains(upper, " DEBUG ") || strings.HasPrefix(upper, "DEBUG"):
		entry.Level = "DEBUG"
	}
	entry.Message = scrubbed
	return entry, true
}

func normalizeLevel(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "TRACE", "DEBUG":
		return "DEBUG"
	case "WARN", "WARNING":
		return "WARN"
	case "ERR", "ERROR", "FATAL", "PANIC", "CRITICAL":
		return "ERROR"
	default:
		return "INFO"
	}
}

func levelRank(raw string) int {
	switch normalizeLevel(raw) {
	case "DEBUG":
		return 0
	case "INFO":
		return 1
	case "WARN":
		return 2
	case "ERROR":
		return 3
	default:
		return 1
	}
}

func (w *Worker) shipBatch(ctx context.Context, entries []assistant.ComponentLogEntry) (int, error) {
	endpoint := strings.TrimRight(strings.TrimSpace(w.cfg.ServerURL), "/") +
		"/v1/devices/" + url.PathEscape(strings.TrimSpace(w.cfg.DeviceID)) + "/logs/ingest"
	payload, err := json.Marshal(assistant.ComponentLogIngestRequest{Entries: entries})
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.token != "" {
		req.Header.Set("Authorization", "Bearer "+w.token)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp.StatusCode, nil
	}
	return resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
}

func (w *Worker) statePath() string {
	return filepath.Join(w.cfg.StateDir, stateFileName)
}

func (w *Worker) spoolPath() string {
	return filepath.Join(w.cfg.StateDir, spoolFileName)
}

func (w *Worker) loadStateLocked() {
	raw, err := os.ReadFile(w.statePath())
	if err != nil {
		w.state = agentState{Files: make(map[string]fileCheckpoint)}
		return
	}
	var st agentState
	if err := json.Unmarshal(raw, &st); err != nil || st.Files == nil {
		w.state = agentState{Files: make(map[string]fileCheckpoint)}
		return
	}
	w.state = st
}

func (w *Worker) saveStateLocked() error {
	raw, err := json.MarshalIndent(w.state, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(w.statePath(), raw, 0o600)
}

func (w *Worker) readSpoolLocked() ([]assistant.ComponentLogEntry, error) {
	f, err := os.Open(w.spoolPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var out []assistant.ComponentLogEntry
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 16<<10), 256<<10)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var e assistant.ComponentLogEntry
		if err := json.Unmarshal(line, &e); err == nil {
			out = append(out, e)
		}
	}
	return out, scanner.Err()
}

func (w *Worker) writeSpoolLocked(entries []assistant.ComponentLogEntry) error {
	if len(entries) == 0 {
		if err := os.Remove(w.spoolPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, e := range entries {
		if err := enc.Encode(e); err != nil {
			return err
		}
	}
	return atomicWriteFile(w.spoolPath(), buf.Bytes(), 0o600)
}

func trimEntriesToMaxBytes(entries []assistant.ComponentLogEntry, maxBytes int64) ([]assistant.ComponentLogEntry, int) {
	if len(entries) == 0 || maxBytes <= 0 {
		return entries, 0
	}
	sizes := make([]int64, len(entries))
	var total int64
	for i, e := range entries {
		b, _ := json.Marshal(e)
		sizes[i] = int64(len(b) + 1)
		total += sizes[i]
	}
	drop := 0
	for total > maxBytes && drop < len(entries) {
		total -= sizes[drop]
		drop++
	}
	if drop == 0 {
		return entries, 0
	}
	return entries[drop:], drop
}

func atomicWriteFile(target string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(target)
	tmp, err := os.CreateTemp(dir, ".logagent-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}
