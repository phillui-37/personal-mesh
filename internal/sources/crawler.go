package sources

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	KindBlog = "blog"
	KindRSS  = "rss"
	KindX    = "x"

	DefaultScope               = "info-sources"
	DefaultMaxItems            = 5
	MaxItemsHardCap            = 100
	DefaultXIntervalSeconds    = 3600    // 1 hour default for X accounts
	DefaultFeedIntervalSeconds = 86400   // 24 hours default for Blog / RSS sources
	MinIntervalSeconds         = 300     // 5 minutes minimum per-source crawl interval
	MaxIntervalSeconds         = 2592000 // 30 days maximum per-source crawl interval
	ErrorRetryCooldown         = 15 * time.Minute
	maxBodyBytes               = 2 << 20 // 2 MiB bounded fetch
	maxSummaryRunes            = 1200
	defaultFetchDelay          = 15 * time.Second
	defaultBridgeTimeout       = 45 * time.Second
	crawlerDeviceID            = "info-crawler"
)

// MemoryApplier is the minimal ledger interface required to store crawled items idempotently.
type MemoryApplier interface {
	ApplyMutation(ctx context.Context, req contracts.MemoryMutationRequest) (contracts.MemoryMutationReceipt, error)
}

// Source defines one personal information source crawled into shared memory on its own schedule.
type Source struct {
	ID              string   `json:"id"`
	Kind            string   `json:"kind"` // "blog", "rss", or "x"
	Name            string   `json:"name,omitempty"`
	URL             string   `json:"url,omitempty"`
	FeedURL         string   `json:"feed_url,omitempty"`
	Handle          string   `json:"handle,omitempty"`
	Scope           string   `json:"scope,omitempty"`
	Tags            []string `json:"tags,omitempty"`
	MaxItems        int      `json:"max_items,omitempty"`
	IntervalSeconds int      `json:"interval_seconds,omitempty"`
	Enabled         *bool    `json:"enabled,omitempty"`
}

// IsEnabled reports whether the source is active (defaults to true when omitted).
func (s Source) IsEnabled() bool {
	return s.Enabled == nil || *s.Enabled
}

// EffectiveIntervalSeconds returns the source's crawl interval in seconds,
// falling back to kind-specific defaults (hourly for X, daily for Blog/RSS).
func (s Source) EffectiveIntervalSeconds() int {
	if s.IntervalSeconds > 0 {
		return s.IntervalSeconds
	}
	if strings.EqualFold(strings.TrimSpace(s.Kind), KindX) {
		return DefaultXIntervalSeconds
	}
	return DefaultFeedIntervalSeconds
}

// EffectiveInterval returns the source's crawl interval as a time.Duration.
func (s Source) EffectiveInterval() time.Duration {
	return time.Duration(s.EffectiveIntervalSeconds()) * time.Second
}

// RegistryFile is the JSON file schema stored outside the repository for private sources.
type RegistryFile struct {
	Sources []Source `json:"sources"`
}

// CrawledItem represents one normalized article/post extracted from a source.
type CrawledItem struct {
	ExternalID  string    `json:"external_id"`
	Title       string    `json:"title"`
	Link        string    `json:"link"`
	Summary     string    `json:"summary"`
	PublishedAt time.Time `json:"published_at,omitempty"`
}

// SourceCrawlError records a per-source non-fatal crawl failure.
type SourceCrawlError struct {
	SourceID string `json:"source_id"`
	Kind     string `json:"kind"`
	Error    string `json:"error"`
}

// SourceCrawlOutcome captures the per-source result for crawl state updates.
type SourceCrawlOutcome struct {
	Succeeded bool      `json:"succeeded"`
	Added     int       `json:"added"`
	Fetched   int       `json:"fetched"`
	Error     string    `json:"error,omitempty"`
	CheckedAt time.Time `json:"checked_at"`
}

// CrawlReport summarizes one crawl run across enabled (or due) sources.
type CrawlReport struct {
	CheckedAt      time.Time                     `json:"checked_at"`
	SourcesChecked int                           `json:"sources_checked"`
	SourcesSkipped int                           `json:"sources_skipped,omitempty"`
	ItemsFetched   int                           `json:"items_fetched"`
	Added          int                           `json:"added"`
	Deduplicated   int                           `json:"deduplicated"`
	Errors         []SourceCrawlError            `json:"errors,omitempty"`
	SourceOutcomes map[string]SourceCrawlOutcome `json:"-"`
}

// CrawlOptions configures fetch credentials, bridges, due filtering, and safety boundaries.
type CrawlOptions struct {
	HTTPClient        *http.Client
	XBearerToken      string
	XFeedBaseURL      string   // Primary RSS bridge template, e.g. "http://127.0.0.1:19830/twitter/user/{handle}"
	XFeedFallbackURLs []string // Ordered fallback RSS bridge templates tried when XFeedBaseURL fails
	XAPIBaseURL       string   // Defaults to "https://api.x.com"
	DefaultScope      string
	MaxItemsPerSource int
	OnlyDue           bool                        // When true, skip sources not yet due per State + EffectiveInterval
	State             map[string]SourceCrawlState // Previous crawl timestamps keyed by source ID
	AllowPrivateHosts bool                        // Test-only opt-in to allow loopback httptest servers
	Now               func() time.Time
}

var (
	reValidID     = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	reValidHandle = regexp.MustCompile(`^[A-Za-z0-9_]{1,32}$`)
	reLinkTag     = regexp.MustCompile(`(?is)<link\b[^>]*>`)
	reAttr        = regexp.MustCompile(`(?is)([a-zA-Z_:][-a-zA-Z0-9_:.]*)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>` + "`" + `]+))`)
	reTitleTag    = regexp.MustCompile(`(?is)<title\b[^>]*>(.*?)</title>`)
	reMetaTag     = regexp.MustCompile(`(?is)<meta\b[^>]*>`)
	reScriptStyle = regexp.MustCompile(`(?is)<(script|style|noscript|svg|nav|footer)\b[^>]*>.*?</(script|style|noscript|svg|nav|footer)>`)
	reBlockText   = regexp.MustCompile(`(?is)<(?:p|h1|h2|h3|li)\b[^>]*>(.*?)</(?:p|h1|h2|h3|li)>`)
	reAnyTag      = regexp.MustCompile(`(?is)<[^>]+>`)
	reWhitespace  = regexp.MustCompile(`\s+`)
)

// ValidateSources normalizes and validates a slice of Source definitions.
func ValidateSources(in []Source) ([]Source, error) {
	seen := make(map[string]struct{}, len(in))
	out := make([]Source, 0, len(in))
	for i, src := range in {
		src.ID = strings.ToLower(strings.TrimSpace(src.ID))
		src.Kind = strings.ToLower(strings.TrimSpace(src.Kind))
		src.Name = strings.TrimSpace(src.Name)
		src.URL = strings.TrimSpace(src.URL)
		src.FeedURL = strings.TrimSpace(src.FeedURL)
		src.Handle = strings.TrimPrefix(strings.TrimSpace(src.Handle), "@")
		src.Scope = strings.TrimSpace(src.Scope)
		if !reValidID.MatchString(src.ID) {
			return nil, fmt.Errorf("sources[%d].id %q must match %s", i, src.ID, reValidID.String())
		}
		if _, dup := seen[src.ID]; dup {
			return nil, fmt.Errorf("sources[%d].id %q is duplicated", i, src.ID)
		}
		seen[src.ID] = struct{}{}
		switch src.Kind {
		case KindBlog:
			if src.URL == "" && src.FeedURL == "" {
				return nil, fmt.Errorf("sources[%d] (%s): blog source requires url or feed_url", i, src.ID)
			}
		case KindRSS:
			if src.FeedURL == "" && src.URL == "" {
				return nil, fmt.Errorf("sources[%d] (%s): rss source requires feed_url or url", i, src.ID)
			}
			if src.FeedURL == "" {
				src.FeedURL = src.URL
			}
		case KindX:
			if src.Handle == "" && src.FeedURL == "" && src.URL == "" {
				return nil, fmt.Errorf("sources[%d] (%s): x source requires handle, feed_url, or url", i, src.ID)
			}
			if src.Handle == "" && src.URL != "" {
				if h := extractHandleFromXURL(src.URL); h != "" {
					src.Handle = h
				}
			}
			if src.Handle != "" && !reValidHandle.MatchString(src.Handle) {
				return nil, fmt.Errorf("sources[%d] (%s): invalid x handle %q", i, src.ID, src.Handle)
			}
		default:
			return nil, fmt.Errorf("sources[%d] (%s): unsupported kind %q (supported: blog, rss, x)", i, src.ID, src.Kind)
		}
		if src.URL != "" {
			if err := validateHTTPURL(src.URL); err != nil {
				return nil, fmt.Errorf("sources[%d] (%s).url: %w", i, src.ID, err)
			}
		}
		if src.FeedURL != "" {
			if err := validateHTTPURL(src.FeedURL); err != nil {
				return nil, fmt.Errorf("sources[%d] (%s).feed_url: %w", i, src.ID, err)
			}
		}
		if src.Name == "" {
			if src.Handle != "" {
				src.Name = "@" + src.Handle
			} else {
				src.Name = src.ID
			}
		}
		if src.MaxItems < 0 || src.MaxItems > MaxItemsHardCap {
			return nil, fmt.Errorf("sources[%d] (%s).max_items must be between 0 and %d", i, src.ID, MaxItemsHardCap)
		}
		if src.IntervalSeconds < 0 || (src.IntervalSeconds > 0 && (src.IntervalSeconds < MinIntervalSeconds || src.IntervalSeconds > MaxIntervalSeconds)) {
			return nil, fmt.Errorf("sources[%d] (%s).interval_seconds must be 0 (default) or between %d and %d", i, src.ID, MinIntervalSeconds, MaxIntervalSeconds)
		}
		out = append(out, src)
	}
	return out, nil
}

// LoadSourcesFile loads and validates a private JSON sources registry file.
// If the file does not exist yet, it returns an empty slice without error.
func LoadSourcesFile(path string) ([]Source, error) {
	p := strings.TrimSpace(path)
	if p == "" {
		return nil, errors.New("sources_file path is empty")
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []Source{}, nil
		}
		return nil, fmt.Errorf("read sources file: %w", err)
	}
	if strings.TrimSpace(string(raw)) == "" {
		return []Source{}, nil
	}
	var reg RegistryFile
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&reg); err != nil {
		return nil, fmt.Errorf("decode sources file: %w", err)
	}
	return ValidateSources(reg.Sources)
}

// SaveSourcesFile validates and atomically writes the private JSON sources registry file.
func SaveSourcesFile(path string, sources []Source) ([]Source, error) {
	p := strings.TrimSpace(path)
	if p == "" {
		return nil, errors.New("sources_file path is empty")
	}
	valid, err := ValidateSources(sources)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir sources dir: %w", err)
	}
	payload, err := json.MarshalIndent(RegistryFile{Sources: valid}, "", "  ")
	if err != nil {
		return nil, err
	}
	payload = append(payload, '\n')
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, payload, 0o600); err != nil {
		return nil, fmt.Errorf("write sources temp file: %w", err)
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return nil, fmt.Errorf("replace sources file: %w", err)
	}
	return valid, nil
}

// CrawlToMemory fetches all enabled sources and stores each new item idempotently into the shared memory ledger.
func CrawlToMemory(ctx context.Context, ledger MemoryApplier, ownerID string, sources []Source, opts CrawlOptions) (CrawlReport, error) {
	if ledger == nil {
		return CrawlReport{}, errors.New("memory ledger is required")
	}
	ownerID = strings.TrimSpace(ownerID)
	if ownerID == "" {
		return CrawlReport{}, errors.New("owner_id is required")
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	report := CrawlReport{
		CheckedAt:      nowFn().UTC(),
		SourceOutcomes: make(map[string]SourceCrawlOutcome),
	}
	valid, err := ValidateSources(sources)
	if err != nil {
		return report, err
	}
	defaultScope := strings.TrimSpace(opts.DefaultScope)
	if defaultScope == "" {
		defaultScope = DefaultScope
	}
	defaultMax := opts.MaxItemsPerSource
	if defaultMax <= 0 {
		defaultMax = DefaultMaxItems
	}
	if defaultMax > MaxItemsHardCap {
		defaultMax = MaxItemsHardCap
	}
	client := safeCrawlerClient(opts.HTTPClient, opts.AllowPrivateHosts)
	if opts.HTTPClient == nil {
		defer client.CloseIdleConnections()
	}

	for _, src := range valid {
		if !src.IsEnabled() {
			continue
		}
		if opts.OnlyDue && !IsSourceDue(src, opts.State[src.ID], report.CheckedAt) {
			report.SourcesSkipped++
			continue
		}
		report.SourcesChecked++
		limit := src.MaxItems
		if limit <= 0 {
			limit = defaultMax
		}
		items, fetchErr := fetchSourceItems(ctx, client, src, limit, opts)
		if fetchErr != nil {
			report.Errors = append(report.Errors, SourceCrawlError{
				SourceID: src.ID,
				Kind:     src.Kind,
				Error:    fetchErr.Error(),
			})
			report.SourceOutcomes[src.ID] = SourceCrawlOutcome{
				Succeeded: false,
				Error:     fetchErr.Error(),
				CheckedAt: report.CheckedAt,
			}
			continue
		}
		if len(items) > limit {
			items = items[:limit]
		}
		report.ItemsFetched += len(items)
		scope := src.Scope
		if scope == "" {
			scope = defaultScope
		}
		tags := mergeSourceTags(src)
		srcAdded := 0
		srcStoreErr := ""
		for _, item := range items {
			mutID := deterministicMutationID(src.ID, item)
			subject := formatSubject(src.Name, item.Title)
			body := formatContentBody(item, report.CheckedAt)
			var sentAt *time.Time
			sourceTZ := ""
			if !item.PublishedAt.IsZero() {
				ts := item.PublishedAt.UTC()
				sentAt = &ts
				sourceTZ = "UTC"
			}
			receipt, mErr := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
				SchemaVersion:     "1",
				OwnerID:           ownerID,
				DeviceID:          crawlerDeviceID,
				ClientMutationID:  mutID,
				Operation:         contracts.MutationCreate,
				RecordType:        contracts.ClaimRecordImport,
				Scope:             scope,
				Subject:           subject,
				ClaimStatus:       contracts.ClaimSupported,
				VerificationState: contracts.VerifyImported,
				DataClass:         contracts.DataClassPublic,
				Tags:              tags,
				ContentBody:       body,
				Actor:             crawlerDeviceID,
				SourceType:        "info_source:" + src.Kind,
				SourceID:          src.ID,
				Imported:          true,
				SourceSentAt:      sentAt,
				SourceTimezone:    sourceTZ,
			})
			if mErr != nil {
				srcStoreErr = fmt.Sprintf("store item %q: %v", item.Title, mErr)
				report.Errors = append(report.Errors, SourceCrawlError{
					SourceID: src.ID,
					Kind:     src.Kind,
					Error:    srcStoreErr,
				})
				continue
			}
			if receipt.Replayed {
				report.Deduplicated++
			} else {
				report.Added++
				srcAdded++
			}
		}
		report.SourceOutcomes[src.ID] = SourceCrawlOutcome{
			Succeeded: srcStoreErr == "",
			Added:     srcAdded,
			Fetched:   len(items),
			Error:     srcStoreErr,
			CheckedAt: report.CheckedAt,
		}
	}
	return report, nil
}

func fetchSourceItems(ctx context.Context, client *http.Client, src Source, limit int, opts CrawlOptions) ([]CrawledItem, error) {
	switch src.Kind {
	case KindRSS:
		return fetchFeedItems(ctx, client, src.FeedURL, opts.AllowPrivateHosts)
	case KindBlog:
		if src.FeedURL != "" {
			return fetchFeedItems(ctx, client, src.FeedURL, opts.AllowPrivateHosts)
		}
		raw, ct, finalURL, err := fetchURL(ctx, client, src.URL, opts.AllowPrivateHosts, "")
		if err != nil {
			return nil, err
		}
		if looksLikeFeed(ct, raw) {
			return ParseFeed(raw, finalURL)
		}
		if discovered := DiscoverFeedURL(raw, finalURL); discovered != "" {
			if items, derr := fetchFeedItems(ctx, client, discovered, opts.AllowPrivateHosts); derr == nil && len(items) > 0 {
				return items, nil
			}
		}
		return ExtractBlogFallback(raw, finalURL), nil
	case KindX:
		if src.FeedURL != "" {
			return fetchFeedItems(ctx, client, src.FeedURL, opts.AllowPrivateHosts)
		}
		templates := collectXBridgeTemplates(opts.XFeedBaseURL, opts.XFeedFallbackURLs)
		if len(templates) > 0 && src.Handle != "" {
			var bridgeErrs []string
			for _, tmpl := range templates {
				if ctxErr := ctx.Err(); ctxErr != nil {
					bridgeErrs = append(bridgeErrs, ctxErr.Error())
					break
				}
				bridgeURL := expandXBridgeURL(tmpl, src.Handle, limit)
				var items []CrawledItem
				var err error
				if isLoopbackURL(bridgeURL) {
					items, err = fetchLoopbackBridgeFeed(ctx, opts.HTTPClient, bridgeURL)
				} else {
					items, err = fetchFeedItems(ctx, client, bridgeURL, opts.AllowPrivateHosts)
				}
				if err == nil {
					return items, nil
				}
				bridgeErrs = append(bridgeErrs, fmt.Sprintf("%s: %v", sanitizePublicURL(bridgeURL), err))
			}
			if tok := strings.TrimSpace(opts.XBearerToken); tok != "" && ctx.Err() == nil {
				items, apiErr := fetchXAPIv2(ctx, client, src.Handle, limit, tok, opts.XAPIBaseURL, opts.AllowPrivateHosts)
				if apiErr == nil {
					return items, nil
				}
				bridgeErrs = append(bridgeErrs, fmt.Sprintf("x api v2: %v", apiErr))
			}
			return nil, fmt.Errorf("x source %q failed across %d endpoint(s): %s", src.ID, len(bridgeErrs), strings.Join(bridgeErrs, "; "))
		}
		if tok := strings.TrimSpace(opts.XBearerToken); tok != "" && src.Handle != "" {
			return fetchXAPIv2(ctx, client, src.Handle, limit, tok, opts.XAPIBaseURL, opts.AllowPrivateHosts)
		}
		return nil, fmt.Errorf("x source %q requires feed_url, info_sources.x_feed_base_url, or x_bearer_token_env", src.ID)
	default:
		return nil, fmt.Errorf("unsupported kind %q", src.Kind)
	}
}

func fetchFeedItems(ctx context.Context, client *http.Client, feedURL string, allowPrivate bool) ([]CrawledItem, error) {
	raw, _, finalURL, err := fetchURL(ctx, client, feedURL, allowPrivate, "")
	if err != nil {
		return nil, err
	}
	return ParseFeed(raw, finalURL)
}

func appendLimitQueryParam(rawURL string, limit int) string {
	if limit <= 0 {
		return rawURL
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	q := u.Query()
	if strings.TrimSpace(q.Get("limit")) == "" {
		q.Set("limit", fmt.Sprintf("%d", limit))
		u.RawQuery = q.Encode()
	}
	return u.String()
}

func isLoopbackURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	ip := net.ParseIP(strings.TrimSpace(u.Hostname()))
	return ip != nil && ip.IsLoopback()
}

func fetchLoopbackBridgeFeed(ctx context.Context, base *http.Client, bridgeURL string) ([]CrawledItem, error) {
	if !isLoopbackURL(bridgeURL) {
		return nil, fmt.Errorf("loopback x bridge requires literal loopback IP, got %s", sanitizePublicURL(bridgeURL))
	}
	cp := http.Client{Timeout: defaultBridgeTimeout}
	if base != nil {
		cp = *base
		if cp.Timeout <= 0 || cp.Timeout < defaultBridgeTimeout {
			cp.Timeout = defaultBridgeTimeout
		}
	}
	cp.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return errors.New("loopback x bridge refused redirect")
	}
	raw, _, finalURL, err := fetchURL(ctx, &cp, bridgeURL, true, "")
	if err != nil {
		return nil, err
	}
	return ParseFeed(raw, finalURL)
}

func fetchXAPIv2(ctx context.Context, client *http.Client, handle string, limit int, bearer, apiBase string, allowPrivate bool) ([]CrawledItem, error) {
	base := strings.TrimRight(strings.TrimSpace(apiBase), "/")
	if base == "" {
		base = "https://api.x.com"
	}
	userURL, err := url.JoinPath(base, "2", "users", "by", "username", handle)
	if err != nil {
		return nil, fmt.Errorf("build x user lookup url: %w", err)
	}
	uRaw, _, _, err := fetchURL(ctx, client, userURL, allowPrivate, bearer)
	if err != nil {
		return nil, fmt.Errorf("x user lookup: %w", err)
	}
	var userResp struct {
		Data struct {
			ID       string `json:"id"`
			Username string `json:"username"`
		} `json:"data"`
	}
	if err := json.Unmarshal(uRaw, &userResp); err != nil || strings.TrimSpace(userResp.Data.ID) == "" {
		return nil, fmt.Errorf("x user lookup returned no user id for @%s", handle)
	}
	maxResults := limit
	if maxResults < 5 {
		maxResults = 5 // X API v2 minimum max_results is 5
	}
	if maxResults > MaxItemsHardCap {
		maxResults = MaxItemsHardCap
	}
	tweetsBase, err := url.JoinPath(base, "2", "users", userResp.Data.ID, "tweets")
	if err != nil {
		return nil, fmt.Errorf("build x timeline url: %w", err)
	}
	tweetsURL := fmt.Sprintf("%s?max_results=%d&exclude=retweets,replies&tweet.fields=created_at", tweetsBase, maxResults)
	tRaw, _, _, err := fetchURL(ctx, client, tweetsURL, allowPrivate, bearer)
	if err != nil {
		return nil, fmt.Errorf("x timeline fetch: %w", err)
	}
	var tResp struct {
		Data []struct {
			ID        string `json:"id"`
			Text      string `json:"text"`
			CreatedAt string `json:"created_at"`
		} `json:"data"`
	}
	if err := json.Unmarshal(tRaw, &tResp); err != nil {
		return nil, fmt.Errorf("decode x timeline: %w", err)
	}
	items := make([]CrawledItem, 0, len(tResp.Data))
	for _, tw := range tResp.Data {
		text := normalizeWhitespace(tw.Text)
		if text == "" {
			continue
		}
		var pub time.Time
		if ts, perr := time.Parse(time.RFC3339, strings.TrimSpace(tw.CreatedAt)); perr == nil {
			pub = ts.UTC()
		}
		items = append(items, CrawledItem{
			ExternalID:  tw.ID,
			Title:       truncateRunes(text, 96),
			Link:        fmt.Sprintf("https://x.com/%s/status/%s", handle, tw.ID),
			Summary:     truncateRunes(text, maxSummaryRunes),
			PublishedAt: pub,
		})
	}
	return items, nil
}

// ParseFeed parses RSS 2.0 or Atom 1.0 XML bytes into normalized CrawledItems.
func ParseFeed(data []byte, baseURL string) ([]CrawledItem, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, errors.New("empty feed response")
	}

	// Try RSS 2.0 first.
	var rss struct {
		XMLName xml.Name `xml:"rss"`
		Channel struct {
			Items []struct {
				Title       string `xml:"title"`
				Link        string `xml:"link"`
				GUID        string `xml:"guid"`
				Description string `xml:"description"`
				Encoded     string `xml:"http://purl.org/rss/1.0/modules/content/ encoded"`
				PubDate     string `xml:"pubDate"`
			} `xml:"item"`
		} `xml:"channel"`
	}
	if err := xml.Unmarshal(data, &rss); err == nil {
		items := make([]CrawledItem, 0, len(rss.Channel.Items))
		for _, it := range rss.Channel.Items {
			title := cleanPlainText(it.Title)
			link := resolveLink(baseURL, strings.TrimSpace(it.Link))
			summary := cleanPlainText(it.Description)
			if summary == "" {
				summary = cleanPlainText(it.Encoded)
			}
			extID := strings.TrimSpace(it.GUID)
			if extID == "" {
				extID = link
			}
			if title == "" && summary == "" {
				continue
			}
			if title == "" {
				title = truncateRunes(summary, 96)
			}
			items = append(items, CrawledItem{
				ExternalID:  extID,
				Title:       truncateRunes(title, 180),
				Link:        link,
				Summary:     truncateRunes(summary, maxSummaryRunes),
				PublishedAt: parseFeedTime(it.PubDate),
			})
		}
		return items, nil
	}

	// Try Atom 1.0.
	var atom struct {
		XMLName xml.Name `xml:"feed"`
		Entries []struct {
			ID      string `xml:"id"`
			Title   string `xml:"title"`
			Summary string `xml:"summary"`
			Content string `xml:"content"`
			Updated string `xml:"updated"`
			Pub     string `xml:"published"`
			Links   []struct {
				Href string `xml:"href,attr"`
				Rel  string `xml:"rel,attr"`
			} `xml:"link"`
		} `xml:"entry"`
	}
	if err := xml.Unmarshal(data, &atom); err == nil {
		items := make([]CrawledItem, 0, len(atom.Entries))
		for _, e := range atom.Entries {
			link := ""
			for _, l := range e.Links {
				if l.Href == "" {
					continue
				}
				if l.Rel == "" || l.Rel == "alternate" {
					link = resolveLink(baseURL, strings.TrimSpace(l.Href))
					break
				}
				if link == "" {
					link = resolveLink(baseURL, strings.TrimSpace(l.Href))
				}
			}
			title := cleanPlainText(e.Title)
			summary := cleanPlainText(e.Summary)
			if summary == "" {
				summary = cleanPlainText(e.Content)
			}
			extID := strings.TrimSpace(e.ID)
			if extID == "" {
				extID = link
			}
			ts := parseFeedTime(e.Pub)
			if ts.IsZero() {
				ts = parseFeedTime(e.Updated)
			}
			if title == "" && summary == "" {
				continue
			}
			if title == "" {
				title = truncateRunes(summary, 96)
			}
			items = append(items, CrawledItem{
				ExternalID:  extID,
				Title:       truncateRunes(title, 180),
				Link:        link,
				Summary:     truncateRunes(summary, maxSummaryRunes),
				PublishedAt: ts,
			})
		}
		return items, nil
	}

	return nil, errors.New("response is neither valid RSS 2.0 nor Atom 1.0 with items")
}

// DiscoverFeedURL inspects HTML bytes for an alternate RSS or Atom feed <link> tag.
func DiscoverFeedURL(htmlBytes []byte, pageURL string) string {
	for _, tag := range reLinkTag.FindAllString(string(htmlBytes), 40) {
		attrs := parseTagAttrs(tag)
		rel := strings.ToLower(attrs["rel"])
		typ := strings.ToLower(attrs["type"])
		href := strings.TrimSpace(attrs["href"])
		if href == "" || !strings.Contains(rel, "alternate") {
			continue
		}
		if strings.Contains(typ, "rss") || strings.Contains(typ, "atom") || typ == "application/xml" || typ == "text/xml" {
			return resolveLink(pageURL, href)
		}
	}
	return ""
}

// ExtractBlogFallback produces a single clean digest item for blogs without RSS/Atom feeds.
func ExtractBlogFallback(htmlBytes []byte, pageURL string) []CrawledItem {
	raw := string(htmlBytes)
	title := ""
	if m := reTitleTag.FindStringSubmatch(raw); len(m) > 1 {
		title = cleanPlainText(m[1])
	}
	desc := ""
	for _, tag := range reMetaTag.FindAllString(raw, 40) {
		attrs := parseTagAttrs(tag)
		name := strings.ToLower(attrs["name"])
		prop := strings.ToLower(attrs["property"])
		if name == "description" || prop == "og:description" {
			desc = cleanPlainText(attrs["content"])
			if desc != "" {
				break
			}
		}
	}
	stripped := reScriptStyle.ReplaceAllString(raw, " ")
	var parts []string
	if desc != "" {
		parts = append(parts, desc)
	}
	for _, m := range reBlockText.FindAllStringSubmatch(stripped, 12) {
		txt := cleanPlainText(m[1])
		if len(txt) < 20 {
			continue
		}
		parts = append(parts, txt)
		if len(strings.Join(parts, "\n")) >= maxSummaryRunes {
			break
		}
	}
	summary := truncateRunes(strings.Join(parts, "\n"), maxSummaryRunes)
	safeURL := sanitizePublicURL(pageURL)
	if title == "" {
		title = safeURL
	}
	if summary == "" {
		return nil
	}
	h := sha256.Sum256([]byte(title + "\n" + summary))
	return []CrawledItem{{
		ExternalID: safeURL + "#" + hex.EncodeToString(h[:8]),
		Title:      truncateRunes(title, 180),
		Link:       safeURL,
		Summary:    summary,
	}}
}

func sanitizePublicURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return ""
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	return u.String()
}

func fetchURL(ctx context.Context, client *http.Client, rawURL string, allowPrivate bool, bearer string) ([]byte, string, string, error) {
	if err := validateTargetURL(rawURL, allowPrivate); err != nil {
		return nil, "", "", err
	}
	parsedOrigin, _ := url.Parse(strings.TrimSpace(rawURL))
	if bearer != "" && !allowPrivate && !strings.EqualFold(parsedOrigin.Scheme, "https") {
		return nil, "", "", errors.New("bearer-authenticated requests require https")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, "", "", err
	}
	req.Header.Set("User-Agent", "personal-mesh-info-crawler/1.0")
	req.Header.Set("Accept", "application/rss+xml, application/atom+xml, application/xml, text/xml, text/html, application/json;q=0.9")
	useClient := client
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
		// Clone client with strict same-origin / no-downgrade redirect guard for bearer calls.
		cp := *client
		baseCheck := client.CheckRedirect
		cp.CheckRedirect = func(next *http.Request, via []*http.Request) error {
			if baseCheck != nil {
				if err := baseCheck(next, via); err != nil {
					return err
				}
			}
			if !strings.EqualFold(next.URL.Scheme, parsedOrigin.Scheme) || !strings.EqualFold(next.URL.Host, parsedOrigin.Host) {
				return errors.New("bearer-authenticated request refused cross-origin or scheme-downgrade redirect")
			}
			return nil
		}
		useClient = &cp
	}
	resp, err := useClient.Do(req)
	if err != nil {
		return nil, "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", "", fmt.Errorf("HTTP %d fetching %s", resp.StatusCode, sanitizePublicURL(rawURL))
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return nil, "", "", err
	}
	if len(body) > maxBodyBytes {
		body = body[:maxBodyBytes]
	}
	finalURL := rawURL
	if resp.Request != nil && resp.Request.URL != nil {
		finalURL = resp.Request.URL.String()
	}
	return body, resp.Header.Get("Content-Type"), finalURL, nil
}

// PublicHTTPClient resolves each destination once and only dials a validated IP.
// Callers handling credentials must also restrict redirects to trusted origins.
func PublicHTTPClient() *http.Client {
	return safeCrawlerClient(nil, false)
}

func safeCrawlerClient(base *http.Client, allowPrivate bool) *http.Client {
	cp := http.Client{Timeout: defaultFetchDelay}
	if base != nil {
		cp = *base
		if cp.Timeout <= 0 {
			cp.Timeout = defaultFetchDelay
		}
	}
	if cp.Transport == nil && !allowPrivate {
		dialer := &net.Dialer{Timeout: 8 * time.Second}
		cp.Transport = &http.Transport{
			IdleConnTimeout:     30 * time.Second,
			MaxIdleConnsPerHost: 4,
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
				if err != nil {
					return nil, err
				}
				if len(ips) == 0 {
					return nil, errors.New("no addresses for destination")
				}
				for _, ip := range ips {
					if isDisallowedIP(ip.IP) {
						return nil, fmt.Errorf("blocked private or loopback address for host %q", host)
					}
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].IP.String(), port))
			},
		}
	}
	cp.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 5 {
			return errors.New("too many redirects")
		}
		if len(via) > 0 && strings.EqualFold(via[0].URL.Scheme, "https") && !strings.EqualFold(req.URL.Scheme, "https") {
			return errors.New("refused https to http redirect downgrade")
		}
		return validateTargetURL(req.URL.String(), allowPrivate)
	}
	return &cp
}

func validateHTTPURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return fmt.Errorf("unsupported scheme %q (must be http or https)", u.Scheme)
	}
	if strings.TrimSpace(u.Host) == "" {
		return errors.New("missing host")
	}
	return nil
}

// ValidatePublicURL rejects local host names and IP literals before DNS.
// Use PublicHTTPClient to enforce the same IP policy at connection time.
func ValidatePublicURL(raw string) error {
	return validateTargetURL(raw, false)
}

func validateTargetURL(raw string, allowPrivate bool) error {
	if err := validateHTTPURL(raw); err != nil {
		return err
	}
	if allowPrivate {
		return nil
	}
	u, _ := url.Parse(strings.TrimSpace(raw))
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if host == "" || strings.Contains(host, "%") || host == "localhost" || strings.HasSuffix(host, ".localhost") || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
		return fmt.Errorf("blocked local host %q", host)
	}
	if ip := net.ParseIP(host); ip != nil && isDisallowedIP(ip) {
		return fmt.Errorf("blocked private or loopback IP %q", host)
	}
	return nil
}

func isDisallowedIP(ip net.IP) bool {
	// RFC 6598 shared address space is used by private overlay networks.
	if v4 := ip.To4(); v4 != nil && v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127 {
		return true
	}
	return !ip.IsGlobalUnicast() || ip.IsPrivate()
}

func looksLikeFeed(contentType string, raw []byte) bool {
	ct := strings.ToLower(contentType)
	if strings.Contains(ct, "rss") || strings.Contains(ct, "atom") || strings.Contains(ct, "xml") {
		return true
	}
	head := strings.ToLower(strings.TrimSpace(string(raw[:min(len(raw), 512)])))
	return strings.Contains(head, "<rss") || strings.Contains(head, "<feed")
}

func extractHandleFromXURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return ""
	}
	host := strings.ToLower(u.Hostname())
	if host != "x.com" && host != "www.x.com" && host != "twitter.com" && host != "www.twitter.com" {
		return ""
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) == 0 {
		return ""
	}
	return strings.TrimPrefix(parts[0], "@")
}

func parseTagAttrs(tag string) map[string]string {
	out := make(map[string]string)
	for _, m := range reAttr.FindAllStringSubmatch(tag, -1) {
		k := strings.ToLower(m[1])
		v := m[2]
		if v == "" {
			v = m[3]
		}
		if v == "" {
			v = m[4]
		}
		out[k] = html.UnescapeString(v)
	}
	return out
}

func resolveLink(baseURL, href string) string {
	if href == "" {
		return ""
	}
	ref, err := url.Parse(href)
	if err != nil {
		return ""
	}
	if ref.IsAbs() {
		return ref.String()
	}
	base, err := url.Parse(baseURL)
	if err != nil {
		return href
	}
	return base.ResolveReference(ref).String()
}

func cleanPlainText(s string) string {
	noTags := reAnyTag.ReplaceAllString(s, " ")
	return normalizeWhitespace(html.UnescapeString(noTags))
}

func normalizeWhitespace(s string) string {
	return strings.TrimSpace(reWhitespace.ReplaceAllString(s, " "))
}

func truncateRunes(s string, max int) string {
	runes := []rune(s)
	if len(runes) <= max {
		return s
	}
	return strings.TrimSpace(string(runes[:max-1])) + "…"
}

func parseFeedTime(raw string) time.Time {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}
	}
	formats := []string{
		time.RFC3339,
		time.RFC3339Nano,
		time.RFC1123Z,
		time.RFC1123,
		time.RFC822Z,
		time.RFC822,
		"Mon, 2 Jan 2006 15:04:05 -0700",
		"Mon, 2 Jan 2006 15:04:05 MST",
		"2006-01-02",
	}
	for _, layout := range formats {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

func deterministicMutationID(sourceID string, item CrawledItem) string {
	key := strings.TrimSpace(item.ExternalID)
	if key == "" {
		key = strings.TrimSpace(item.Link)
	}
	if key == "" {
		key = strings.TrimSpace(item.Title)
	}
	sum := sha256.Sum256([]byte(sourceID + "|" + key))
	return "info-crawl:" + hex.EncodeToString(sum[:12])
}

func formatSubject(sourceName, title string) string {
	t := strings.TrimSpace(title)
	if sourceName != "" {
		return truncateRunes(fmt.Sprintf("[%s] %s", sourceName, t), 200)
	}
	return truncateRunes(t, 200)
}

func formatContentBody(item CrawledItem, _ time.Time) string {
	var b strings.Builder
	if s := strings.TrimSpace(item.Summary); s != "" {
		b.WriteString(s)
	} else {
		b.WriteString(strings.TrimSpace(item.Title))
	}
	if safeLink := sanitizePublicURL(item.Link); safeLink != "" {
		b.WriteString("\nSource: ")
		b.WriteString(safeLink)
	}
	if !item.PublishedAt.IsZero() {
		b.WriteString("\nPublished: ")
		b.WriteString(item.PublishedAt.UTC().Format(time.RFC3339))
	}
	return b.String()
}

func mergeSourceTags(src Source) []string {
	raw := []string{"info-source", "source:" + src.Kind, src.ID}
	raw = append(raw, src.Tags...)
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, t := range raw {
		norm := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(t, "#")))
		if norm == "" {
			continue
		}
		if _, ok := seen[norm]; ok {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	return out
}
