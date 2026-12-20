package assistant

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

var safeLogBasenameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

const (
	maxCockpitLogTailBytes int64 = 64 << 10
	defaultCockpitLogLines       = 80
	maxCockpitLogLines           = 200
)

// LogIngestConfig configures opt-in centralized log ingestion from per-device log workers.
// Disabled by default so dynamic/ephemeral components opt in explicitly.
type LogIngestConfig struct {
	Enabled              bool   `json:"enabled,omitempty"`
	MinLevel             string `json:"min_level,omitempty"`
	RetentionDays        int    `json:"retention_days,omitempty"`
	MaxEntriesPerSource  int    `json:"max_entries_per_source,omitempty"`
	MaxBatchEntries      int    `json:"max_batch_entries,omitempty"`
	MaxRequestsPerMinute int    `json:"max_requests_per_minute,omitempty"`
}

// Normalized returns a copy with safe positive defaults applied.
func (c LogIngestConfig) Normalized() LogIngestConfig {
	out := c
	out.MinLevel = strings.ToLower(strings.TrimSpace(out.MinLevel))
	if out.MinLevel == "" {
		out.MinLevel = "info"
	}
	if out.RetentionDays <= 0 {
		out.RetentionDays = 7
	}
	if out.MaxEntriesPerSource <= 0 {
		out.MaxEntriesPerSource = 10000
	}
	if out.MaxBatchEntries <= 0 {
		out.MaxBatchEntries = 200
	}
	if out.MaxRequestsPerMinute <= 0 {
		out.MaxRequestsPerMinute = 120
	}
	return out
}

// Validate checks bounds for LogIngestConfig whenever enabled or explicitly tuned.
func (c LogIngestConfig) Validate() error {
	if lvl := strings.ToLower(strings.TrimSpace(c.MinLevel)); lvl != "" {
		switch lvl {
		case "debug", "info", "warn", "error":
		default:
			return fmt.Errorf("cockpit.log_ingest.min_level must be debug, info, warn, or error (got %q)", c.MinLevel)
		}
	}
	if c.RetentionDays < 0 || c.RetentionDays > 90 {
		return errors.New("cockpit.log_ingest.retention_days must be between 1 and 90")
	}
	if c.MaxEntriesPerSource < 0 || (c.MaxEntriesPerSource > 0 && (c.MaxEntriesPerSource < 100 || c.MaxEntriesPerSource > 200000)) {
		return errors.New("cockpit.log_ingest.max_entries_per_source must be between 100 and 200000")
	}
	if c.MaxBatchEntries < 0 || c.MaxBatchEntries > 500 {
		return errors.New("cockpit.log_ingest.max_batch_entries must be between 1 and 500")
	}
	if c.MaxRequestsPerMinute < 0 || c.MaxRequestsPerMinute > 6000 {
		return errors.New("cockpit.log_ingest.max_requests_per_minute must be between 1 and 6000")
	}
	return nil
}

// CockpitConfig configures the owner-only Infra Cockpit service probes, optional external
// telemetry monitor link, config-driven allowlisted log files, and opt-in centralized log ingest.
type CockpitConfig struct {
	Enabled         bool              `json:"enabled,omitempty"`
	LogDir          string            `json:"log_dir,omitempty"`
	LogFiles        map[string]string `json:"log_files,omitempty"`
	LogIngest       LogIngestConfig   `json:"log_ingest,omitempty"`
	MonitorLabel    string            `json:"monitor_label,omitempty"`
	MonitorURL      string            `json:"monitor_url,omitempty"`
	ServiceProbes   map[string]string `json:"service_probes,omitempty"`
	AllowedDaguDAGs []string          `json:"allowed_dagu_dags,omitempty"`
}

// CockpitServiceStatus summarizes one loopback service probe result.
type CockpitServiceStatus struct {
	Name       string `json:"name"`
	OK         bool   `json:"ok"`
	HTTPStatus int    `json:"http_status,omitempty"`
	LatencyMS  int64  `json:"latency_ms"`
	Error      string `json:"error,omitempty"`
}

// CockpitOverview is returned by GET /v1/cockpit/overview.
type CockpitOverview struct {
	Enabled          bool                   `json:"enabled"`
	LogIngestEnabled bool                   `json:"log_ingest_enabled"`
	MonitorLabel     string                 `json:"monitor_label,omitempty"`
	MonitorURL       string                 `json:"monitor_url,omitempty"`
	Services         []CockpitServiceStatus `json:"services"`
	AllowedLogs      []string               `json:"allowed_logs"`
	AllowedDAGs      []string               `json:"allowed_dags"`
	Commands         []OwnerCommandSpec     `json:"commands"`
	CheckedAt        time.Time              `json:"checked_at"`
}

// CockpitLogTail is returned by GET /v1/cockpit/logs.
type CockpitLogTail struct {
	Service   string    `json:"service"`
	Lines     []string  `json:"lines"`
	Truncated bool      `json:"truncated"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

func effectiveCockpitLogFiles(configured map[string]string) map[string]string {
	if len(configured) == 0 {
		return map[string]string{"assistant-core": "assistant-core.log"}
	}
	out := make(map[string]string, len(configured))
	for k, v := range configured {
		key := strings.ToLower(strings.TrimSpace(k))
		val := strings.TrimSpace(v)
		if key != "" && val != "" {
			out[key] = val
		}
	}
	return out
}

// ValidateCockpitConfig ensures every configured probe targets a loopback address only
// (preventing SSRF), log_files entries are single-segment safe basenames, and monitor_url
// uses http:// or https:// only.
func ValidateCockpitConfig(cfg CockpitConfig) error {
	if err := cfg.LogIngest.Validate(); err != nil {
		return err
	}
	if !cfg.Enabled {
		return nil
	}
	if rawMon := strings.TrimSpace(cfg.MonitorURL); rawMon != "" {
		parsed, err := url.Parse(rawMon)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return errors.New("cockpit.monitor_url must be a valid http:// or https:// URL")
		}
	}
	for key, fileName := range cfg.LogFiles {
		k := strings.TrimSpace(key)
		f := strings.TrimSpace(fileName)
		if k == "" || !safeLogBasenameRe.MatchString(f) || strings.Contains(f, "..") {
			return fmt.Errorf("cockpit.log_files[%q] must be a safe single-segment filename", key)
		}
	}
	for name, rawURL := range cfg.ServiceProbes {
		if strings.TrimSpace(name) == "" {
			return errors.New("cockpit.service_probes keys must be non-empty")
		}
		parsed, err := url.Parse(strings.TrimSpace(rawURL))
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("cockpit.service_probes[%q] must be a valid http(s) URL", name)
		}
		host := parsed.Hostname()
		if !strings.EqualFold(host, "localhost") {
			ip := net.ParseIP(host)
			if ip == nil || !ip.IsLoopback() {
				return fmt.Errorf("cockpit.service_probes[%q] must target loopback only", name)
			}
		}
	}
	return nil
}

// ProbeCockpitOverview runs bounded parallel-safe loopback health probes for configured services.
// Redirects are disabled and dial addresses are verified to be loopback-only to prevent SSRF.
func ProbeCockpitOverview(ctx context.Context, cfg CockpitConfig, client *http.Client) CockpitOverview {
	var probeClient *http.Client
	if client == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.DialContext = SafeDialContext(true)
		probeClient = &http.Client{
			Timeout:       2 * time.Second,
			Transport:     tr,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	} else {
		cp := *client
		cp.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		probeClient = &cp
	}
	names := make([]string, 0, len(cfg.ServiceProbes))
	for name := range cfg.ServiceProbes {
		names = append(names, name)
	}
	sort.Strings(names)

	statuses := make([]CockpitServiceStatus, 0, len(names)+1)
	statuses = append(statuses, CockpitServiceStatus{
		Name:       "assistant-core",
		OK:         true,
		HTTPStatus: http.StatusOK,
		LatencyMS:  0,
	})
	for _, name := range names {
		target := strings.TrimSpace(cfg.ServiceProbes[name])
		start := time.Now()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			statuses = append(statuses, CockpitServiceStatus{Name: name, OK: false, Error: "invalid probe URL"})
			continue
		}
		resp, err := probeClient.Do(req)
		elapsed := time.Since(start).Milliseconds()
		if err != nil {
			statuses = append(statuses, CockpitServiceStatus{Name: name, OK: false, LatencyMS: elapsed, Error: "unreachable"})
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		ok := resp.StatusCode >= 200 && resp.StatusCode < 400
		statuses = append(statuses, CockpitServiceStatus{
			Name:       name,
			OK:         ok,
			HTTPStatus: resp.StatusCode,
			LatencyMS:  elapsed,
		})
	}

	allowedFiles := effectiveCockpitLogFiles(cfg.LogFiles)
	logNames := make([]string, 0, len(allowedFiles))
	for k := range allowedFiles {
		logNames = append(logNames, k)
	}
	sort.Strings(logNames)

	dags := append([]string(nil), cfg.AllowedDaguDAGs...)
	sort.Strings(dags)

	return CockpitOverview{
		Enabled:          cfg.Enabled,
		LogIngestEnabled: cfg.LogIngest.Enabled,
		MonitorLabel:     strings.TrimSpace(cfg.MonitorLabel),
		MonitorURL:       strings.TrimSpace(cfg.MonitorURL),
		Services:         statuses,
		AllowedLogs:      logNames,
		AllowedDAGs:      dags,
		Commands:         OwnerCommandCatalog(),
		CheckedAt:        time.Now().UTC(),
	}
}

// ReadCockpitLogTail safely reads the trailing lines of an allowlisted log file inside logDir
// through a symlink-safe descriptor (openat O_NOFOLLOW on Linux) and redacts any supplied secrets.
func ReadCockpitLogTail(logDir string, logFiles map[string]string, service string, maxLines int, secrets []string) (CockpitLogTail, error) {
	svc := strings.ToLower(strings.TrimSpace(service))
	allowedFiles := effectiveCockpitLogFiles(logFiles)
	fileName, ok := allowedFiles[svc]
	if !ok || !safeLogBasenameRe.MatchString(fileName) || strings.Contains(fileName, "..") {
		return CockpitLogTail{}, fmt.Errorf("%w: unsupported log service %q", ErrInvalidMutation, service)
	}
	dir := strings.TrimSpace(logDir)
	if dir == "" {
		return CockpitLogTail{}, errors.New("cockpit log_dir is not configured")
	}
	if maxLines <= 0 {
		maxLines = defaultCockpitLogLines
	}
	if maxLines > maxCockpitLogLines {
		maxLines = maxCockpitLogLines
	}

	absDir, err := filepath.Abs(dir)
	if err != nil {
		return CockpitLogTail{}, fmt.Errorf("resolve log_dir: %w", err)
	}
	resolvedDir, err := filepath.EvalSymlinks(absDir)
	if err != nil {
		return CockpitLogTail{}, fmt.Errorf("verify log_dir: %w", err)
	}
	if filepath.Clean(resolvedDir) != filepath.Clean(absDir) {
		return CockpitLogTail{}, errors.New("cockpit log_dir must not contain symlinks")
	}

	f, err := openLogFileNoFollow(resolvedDir, fileName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return CockpitLogTail{Service: svc, Lines: []string{}}, nil
		}
		return CockpitLogTail{}, fmt.Errorf("open log file: %w", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return CockpitLogTail{}, fmt.Errorf("stat log file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return CockpitLogTail{}, errors.New("log target must be a regular file")
	}

	truncated := false
	size := info.Size()
	if size > maxCockpitLogTailBytes {
		if _, err := f.Seek(size-maxCockpitLogTailBytes, io.SeekStart); err != nil {
			return CockpitLogTail{}, fmt.Errorf("seek log tail: %w", err)
		}
		truncated = true
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxCockpitLogTailBytes))
	if err != nil {
		return CockpitLogTail{}, fmt.Errorf("read log tail: %w", err)
	}
	text := strings.ReplaceAll(string(raw), "\r\n", "\n")
	for _, s := range secrets {
		if len(s) >= 6 {
			text = strings.ReplaceAll(text, s, "[redacted]")
		}
	}
	allLines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	if truncated && len(allLines) > 1 {
		// Drop partial leading line after mid-file seek.
		allLines = allLines[1:]
	}
	if len(allLines) == 1 && allLines[0] == "" {
		allLines = []string{}
	}
	if len(allLines) > maxLines {
		allLines = allLines[len(allLines)-maxLines:]
		truncated = true
	}
	return CockpitLogTail{
		Service:   svc,
		Lines:     allLines,
		Truncated: truncated,
		UpdatedAt: info.ModTime().UTC(),
	}, nil
}
