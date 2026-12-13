package xbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	DefaultListenAddr = "127.0.0.1:19830"
	DefaultCacheTTL   = 60 * time.Second
	DefaultTimeout    = 35 * time.Second
	DefaultLimit      = 10
	MaxLimit          = 100
)

var reValidHandle = regexp.MustCompile(`^[A-Za-z0-9_]{1,32}$`)

// Runner executes opencli commands and returns stdout bytes.
type Runner interface {
	Run(ctx context.Context, args ...string) ([]byte, error)
}

// ExecRunner invokes the local opencli CLI binary.
type ExecRunner struct {
	Binary string
}

// ResolveOpenCLIBinary locates the opencli executable on PATH (preferring opencli.cmd on Windows).
func ResolveOpenCLIBinary(override string) string {
	if s := strings.TrimSpace(override); s != "" {
		return s
	}
	if runtime.GOOS == "windows" {
		if p, err := exec.LookPath("opencli.cmd"); err == nil {
			return p
		}
	}
	if p, err := exec.LookPath("opencli"); err == nil {
		return p
	}
	if runtime.GOOS == "windows" {
		return "opencli.cmd"
	}
	return "opencli"
}

func (r ExecRunner) Run(ctx context.Context, args ...string) ([]byte, error) {
	bin := ResolveOpenCLIBinary(r.Binary)
	cmd := exec.CommandContext(ctx, bin, args...)
	configureCommand(cmd)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		if stdout.Len() > 0 {
			// OpenCLI writes structured JSON error envelopes to stdout on nonzero exit.
			return stdout.Bytes(), err
		}
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("%w: %s", err, msg)
		}
		return nil, err
	}
	return stdout.Bytes(), nil
}

// ValidateLoopbackListenAddr ensures the bridge binds only to a loopback address.
func ValidateLoopbackListenAddr(addr string) error {
	host, port, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	if port == "" {
		return fmt.Errorf("listen address %q requires a port", addr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("listen address %q must bind to loopback (127.0.0.1, ::1, or localhost)", addr)
	}
	return nil
}

// Options configures a Bridge HTTP handler.
type Options struct {
	Runner   Runner
	CacheTTL time.Duration
	Timeout  time.Duration
	Now      func() time.Time
}

type cacheEntry struct {
	expiresAt time.Time
	body      []byte
}

type healthzCacheEntry struct {
	expiresAt time.Time
	status    int
	payload   map[string]any
}

// Bridge serves RSS 2.0 feeds backed by a user's local OpenCLI Chrome bridge.
type Bridge struct {
	runner   Runner
	cacheTTL time.Duration
	timeout  time.Duration
	nowFn    func() time.Time

	crawlMu      sync.Mutex
	cacheMu      sync.Mutex
	cache        map[string]cacheEntry
	healthzMu    sync.Mutex
	healthzCache *healthzCacheEntry
}

// New constructs a new loopback X RSS bridge handler.
func New(opts Options) *Bridge {
	runner := opts.Runner
	if runner == nil {
		runner = ExecRunner{}
	}
	ttl := opts.CacheTTL
	if ttl < 0 {
		ttl = 0
	}
	if ttl == 0 && opts.CacheTTL == 0 {
		ttl = DefaultCacheTTL
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Bridge{
		runner:   runner,
		cacheTTL: ttl,
		timeout:  timeout,
		nowFn:    nowFn,
		cache:    make(map[string]cacheEntry),
	}
}

func (b *Bridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	path := strings.TrimRight(r.URL.Path, "/")
	switch {
	case path == "/healthz":
		b.handleHealthz(w, r)
	case strings.HasPrefix(path, "/twitter/user/"):
		b.handleUserFeed(w, r, strings.TrimPrefix(path, "/twitter/user/"))
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not found"})
	}
}

type openCLIDaemonStatusEnvelope struct {
	OK   bool `json:"ok"`
	Data struct {
		Running            bool `json:"running"`
		ExtensionConnected bool `json:"extensionConnected"`
	} `json:"data"`
}

type openCLIDoctorEnvelope struct {
	OK   bool `json:"ok"`
	Data struct {
		DaemonRunning      bool `json:"daemonRunning"`
		ExtensionConnected bool `json:"extensionConnected"`
	} `json:"data"`
}

func (b *Bridge) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	raw, err := b.runner.Run(ctx, "daemon", "status")
	var env openCLIDaemonStatusEnvelope
	if parseErr := decodeJSONEnvelope(raw, &env); parseErr != nil || err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok":                  false,
			"daemon_running":      false,
			"extension_connected": false,
		})
		return
	}
	if env.OK && env.Data.Running {
		ok := env.Data.ExtensionConnected
		code := http.StatusOK
		if !ok {
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, map[string]any{
			"ok":                  ok,
			"daemon_running":      true,
			"extension_connected": env.Data.ExtensionConnected,
		})
		return
	}
	if !env.OK {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok":                  false,
			"daemon_running":      false,
			"extension_connected": false,
		})
		return
	}

	// OpenCLI v2 auto-stops its daemon when idle and restarts it on demand.
	// Verify real Chrome extension connectivity via `opencli doctor` (cached for cacheTTL)
	// so idle periods do not trigger false 503 health failures.
	if b.cacheTTL > 0 {
		now := b.nowFn()
		b.healthzMu.Lock()
		cached := b.healthzCache
		b.healthzMu.Unlock()
		if cached != nil && now.Before(cached.expiresAt) {
			writeJSON(w, cached.status, cached.payload)
			return
		}
	}

	b.crawlMu.Lock()
	dctx, dcancel := context.WithTimeout(r.Context(), 20*time.Second)
	docRaw, docErr := b.runner.Run(dctx, "doctor")
	dcancel()
	b.crawlMu.Unlock()

	var docEnv openCLIDoctorEnvelope
	docParseErr := decodeJSONEnvelope(docRaw, &docEnv)
	ok := docErr == nil && docParseErr == nil && docEnv.OK && docEnv.Data.DaemonRunning && docEnv.Data.ExtensionConnected
	code := http.StatusOK
	if !ok {
		code = http.StatusServiceUnavailable
	}
	payload := map[string]any{
		"ok":                  ok,
		"daemon_running":      docEnv.Data.DaemonRunning,
		"extension_connected": docEnv.Data.ExtensionConnected,
		"daemon_idle":         true,
	}
	if b.cacheTTL > 0 {
		b.healthzMu.Lock()
		b.healthzCache = &healthzCacheEntry{
			expiresAt: b.nowFn().Add(b.cacheTTL),
			status:    code,
			payload:   payload,
		}
		b.healthzMu.Unlock()
	}
	writeJSON(w, code, payload)
}

type openCLITweet struct {
	ID        string `json:"id"`
	Author    string `json:"author"`
	Name      string `json:"name"`
	Text      string `json:"text"`
	CreatedAt string `json:"created_at"`
	URL       string `json:"url"`
}

type openCLITweetsEnvelope struct {
	OK    bool           `json:"ok"`
	Data  []openCLITweet `json:"data"`
	Error *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

func (b *Bridge) handleUserFeed(w http.ResponseWriter, r *http.Request, rawHandle string) {
	decoded, err := url.PathUnescape(rawHandle)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid handle encoding"})
		return
	}
	handle := strings.TrimPrefix(strings.TrimSpace(decoded), "@")
	if !reValidHandle.MatchString(handle) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid handle"})
		return
	}
	limit := DefaultLimit
	if rawLimit := strings.TrimSpace(r.URL.Query().Get("limit")); rawLimit != "" {
		if n, perr := strconv.Atoi(rawLimit); perr == nil {
			limit = n
		}
	}
	if limit < 1 {
		limit = 1
	}
	if limit > MaxLimit {
		limit = MaxLimit
	}

	cacheKey := fmt.Sprintf("%s:%d", strings.ToLower(handle), limit)
	if b.cacheTTL > 0 {
		now := b.nowFn()
		b.cacheMu.Lock()
		entry, hit := b.cache[cacheKey]
		b.cacheMu.Unlock()
		if hit && now.Before(entry.expiresAt) {
			writeRSS(w, r, entry.body)
			return
		}
	}

	b.crawlMu.Lock()
	ctx, cancel := context.WithTimeout(r.Context(), b.timeout)
	raw, runErr := b.runner.Run(ctx, "twitter", "tweets", handle, "--limit", strconv.Itoa(limit))
	cancel()
	b.crawlMu.Unlock()

	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		writeJSON(w, http.StatusGatewayTimeout, map[string]any{"error": "opencli twitter tweets timed out"})
		return
	}

	var env openCLITweetsEnvelope
	parseErr := decodeJSONEnvelope(raw, &env)
	if runErr != nil || parseErr != nil || !env.OK {
		codeStr := "OPENCLI_ERROR"
		msg := "opencli twitter tweets failed"
		if env.Error != nil {
			if strings.TrimSpace(env.Error.Code) != "" {
				codeStr = strings.TrimSpace(env.Error.Code)
			}
			if strings.TrimSpace(env.Error.Message) != "" {
				msg = strings.TrimSpace(env.Error.Message)
			}
		} else if runErr != nil {
			msg = runErr.Error()
		} else if parseErr != nil {
			msg = parseErr.Error()
		}
		status := http.StatusBadGateway
		if codeStr == "AUTH_REQUIRED" {
			status = http.StatusUnauthorized
		}
		writeJSON(w, status, map[string]any{"error": msg, "code": codeStr})
		return
	}

	body, err := BuildRSS(handle, env.Data)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to encode rss"})
		return
	}
	if b.cacheTTL > 0 {
		b.cacheMu.Lock()
		b.cache[cacheKey] = cacheEntry{
			expiresAt: b.nowFn().Add(b.cacheTTL),
			body:      body,
		}
		b.cacheMu.Unlock()
		b.healthzMu.Lock()
		b.healthzCache = nil
		b.healthzMu.Unlock()
	}
	writeRSS(w, r, body)
}

type rssDoc struct {
	XMLName xml.Name   `xml:"rss"`
	Version string     `xml:"version,attr"`
	Channel rssChannel `xml:"channel"`
}

type rssChannel struct {
	Title       string    `xml:"title"`
	Link        string    `xml:"link"`
	Description string    `xml:"description"`
	Items       []rssItem `xml:"item"`
}

type rssGUID struct {
	IsPermaLink string `xml:"isPermaLink,attr"`
	Value       string `xml:",chardata"`
}

type rssItem struct {
	Title       string  `xml:"title"`
	Link        string  `xml:"link"`
	GUID        rssGUID `xml:"guid"`
	Description string  `xml:"description"`
	PubDate     string  `xml:"pubDate,omitempty"`
}

// BuildRSS encodes normalized OpenCLI tweets as an RSS 2.0 XML document.
func BuildRSS(handle string, tweets []openCLITweet) ([]byte, error) {
	items := make([]rssItem, 0, len(tweets))
	for _, tw := range tweets {
		text := normalizeWhitespace(tw.Text)
		if text == "" {
			continue
		}
		author := strings.TrimSpace(tw.Author)
		if author == "" {
			author = handle
		}
		tid := strings.TrimSpace(tw.ID)
		link := strings.TrimSpace(tw.URL)
		if link == "" && tid != "" {
			link = fmt.Sprintf("https://x.com/%s/status/%s", author, tid)
		}
		guid := tid
		if guid == "" {
			guid = link
		}
		items = append(items, rssItem{
			Title:       truncateRunes(text, 96),
			Link:        link,
			GUID:        rssGUID{IsPermaLink: "false", Value: guid},
			Description: text,
			PubDate:     formatTwitterPubDate(tw.CreatedAt),
		})
	}
	doc := rssDoc{
		Version: "2.0",
		Channel: rssChannel{
			Title:       "@" + handle + " on X",
			Link:        "https://x.com/" + handle,
			Description: "Recent posts from @" + handle + " via OpenCLI",
			Items:       items,
		},
	}
	encoded, err := xml.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	out := append([]byte(xml.Header), encoded...)
	return append(out, '\n'), nil
}

func formatTwitterPubDate(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	layouts := []string{
		time.RubyDate,
		time.RFC3339,
		time.RFC3339Nano,
		time.RFC1123Z,
		time.RFC1123,
	}
	for _, layout := range layouts {
		if ts, err := time.Parse(layout, s); err == nil {
			return ts.UTC().Format(time.RFC1123Z)
		}
	}
	return ""
}

func decodeJSONEnvelope(raw []byte, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty opencli output")
	}
	if err := json.Unmarshal(trimmed, dst); err == nil {
		return nil
	}
	if idx := bytes.IndexByte(trimmed, '{'); idx > 0 {
		return json.Unmarshal(trimmed[idx:], dst)
	}
	return errors.New("invalid opencli json output")
}

func normalizeWhitespace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return strings.TrimRight(string(r[:max-1]), " ") + "…"
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, _ := json.Marshal(payload)
	body = append(body, '\n')
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func writeRSS(w http.ResponseWriter, r *http.Request, body []byte) {
	w.Header().Set("Content-Type", "application/rss+xml; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}
