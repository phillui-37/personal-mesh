package sources

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// SourceCrawlState persists per-source crawl timestamps and error status in a
// dedicated sidecar file so scheduled crawls never churn info-sources.json sha256.
type SourceCrawlState struct {
	LastCrawledAt time.Time `json:"last_crawled_at,omitempty"`
	LastAttemptAt time.Time `json:"last_attempt_at,omitempty"`
	LastError     string    `json:"last_error,omitempty"`
	LastAdded     int       `json:"last_added,omitempty"`
}

// CrawlStateFile is the on-disk JSON schema for the per-source crawl state sidecar.
type CrawlStateFile struct {
	Sources map[string]SourceCrawlState `json:"sources"`
}

// SourceStatus is the read-only schedule/status summary surfaced to Cockpit and IM.
type SourceStatus struct {
	EffectiveIntervalSeconds int       `json:"effective_interval_seconds"`
	LastCrawledAt            time.Time `json:"last_crawled_at,omitempty"`
	LastAttemptAt            time.Time `json:"last_attempt_at,omitempty"`
	NextCrawlAt              time.Time `json:"next_crawl_at,omitempty"`
	LastError                string    `json:"last_error,omitempty"`
	LastAdded                int       `json:"last_added,omitempty"`
	Due                      bool      `json:"due"`
}

// StateFilePathForSources derives the sibling crawl state path next to a sources_file.
func StateFilePathForSources(sourcesPath string) string {
	p := strings.TrimSpace(sourcesPath)
	if p == "" {
		return ""
	}
	if strings.HasSuffix(strings.ToLower(p), ".json") {
		return p[:len(p)-len(".json")] + ".state.json"
	}
	return p + ".state.json"
}

// LoadCrawlStateFile loads per-source crawl state from path, returning an empty map if absent.
func LoadCrawlStateFile(path string) (map[string]SourceCrawlState, error) {
	p := strings.TrimSpace(path)
	if p == "" {
		return map[string]SourceCrawlState{}, nil
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]SourceCrawlState{}, nil
		}
		return nil, fmt.Errorf("read sources state file: %w", err)
	}
	if strings.TrimSpace(string(raw)) == "" {
		return map[string]SourceCrawlState{}, nil
	}
	var sf CrawlStateFile
	if err := json.Unmarshal(raw, &sf); err != nil {
		return nil, fmt.Errorf("decode sources state file: %w", err)
	}
	if sf.Sources == nil {
		return map[string]SourceCrawlState{}, nil
	}
	return sf.Sources, nil
}

// SaveCrawlStateFile atomically persists per-source crawl state with 0600 permissions.
func SaveCrawlStateFile(path string, state map[string]SourceCrawlState) error {
	p := strings.TrimSpace(path)
	if p == "" {
		return errors.New("sources state path is empty")
	}
	if state == nil {
		state = map[string]SourceCrawlState{}
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return fmt.Errorf("mkdir sources state dir: %w", err)
	}
	payload, err := json.MarshalIndent(CrawlStateFile{Sources: state}, "", "  ")
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, payload, 0o600); err != nil {
		return fmt.Errorf("write sources state temp file: %w", err)
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("replace sources state file: %w", err)
	}
	return nil
}

// IsSourceDue reports whether src should be crawled at now given its prior state.
// Failed crawls leave LastCrawledAt unchanged so the source retries after a bounded
// cooldown (min(ErrorRetryCooldown, effectiveInterval)) instead of waiting a full period
// or hammering an offline bridge every minute.
func IsSourceDue(src Source, st SourceCrawlState, now time.Time) bool {
	if !src.IsEnabled() {
		return false
	}
	now = now.UTC()
	interval := src.EffectiveInterval()
	if st.LastError != "" && !st.LastAttemptAt.IsZero() {
		cooldown := ErrorRetryCooldown
		if interval < cooldown {
			cooldown = interval
		}
		if now.Before(st.LastAttemptAt.UTC().Add(cooldown)) {
			return false
		}
	}
	if st.LastCrawledAt.IsZero() {
		return true
	}
	return !now.Before(st.LastCrawledAt.UTC().Add(interval))
}

// AnySourceDue reports whether at least one enabled source is due at now.
func AnySourceDue(list []Source, state map[string]SourceCrawlState, now time.Time) bool {
	for _, src := range list {
		if IsSourceDue(src, state[src.ID], now) {
			return true
		}
	}
	return false
}

// NextCrawlAt computes the next scheduled crawl timestamp for src given prior state.
func NextCrawlAt(src Source, st SourceCrawlState, now time.Time) time.Time {
	now = now.UTC()
	interval := src.EffectiveInterval()
	if st.LastError != "" && !st.LastAttemptAt.IsZero() {
		cooldown := ErrorRetryCooldown
		if interval < cooldown {
			cooldown = interval
		}
		retryAt := st.LastAttemptAt.UTC().Add(cooldown)
		if st.LastCrawledAt.IsZero() || !now.Before(st.LastCrawledAt.UTC().Add(interval)) {
			return retryAt
		}
	}
	if st.LastCrawledAt.IsZero() {
		return now
	}
	return st.LastCrawledAt.UTC().Add(interval)
}

// BuildSourceStatuses computes UI/IM status summaries keyed by source ID.
func BuildSourceStatuses(list []Source, state map[string]SourceCrawlState, now time.Time) map[string]SourceStatus {
	out := make(map[string]SourceStatus, len(list))
	for _, src := range list {
		st := state[src.ID]
		status := SourceStatus{
			EffectiveIntervalSeconds: src.EffectiveIntervalSeconds(),
			LastCrawledAt:            st.LastCrawledAt,
			LastAttemptAt:            st.LastAttemptAt,
			LastError:                st.LastError,
			LastAdded:                st.LastAdded,
			Due:                      IsSourceDue(src, st, now),
		}
		if src.IsEnabled() {
			status.NextCrawlAt = NextCrawlAt(src, st, now)
		}
		out[src.ID] = status
	}
	return out
}

// MergeCrawlOutcomes applies report outcomes to prev state, pruning deleted source IDs.
// Only successful source crawls advance LastCrawledAt; failed crawls record LastError
// and LastAttemptAt while preserving LastCrawledAt so they retry automatically.
func MergeCrawlOutcomes(list []Source, prev map[string]SourceCrawlState, outcomes map[string]SourceCrawlOutcome) map[string]SourceCrawlState {
	validIDs := make(map[string]struct{}, len(list))
	for _, src := range list {
		validIDs[src.ID] = struct{}{}
	}
	next := make(map[string]SourceCrawlState, len(list))
	for id, st := range prev {
		if _, ok := validIDs[id]; ok {
			next[id] = st
		}
	}
	for id, outcome := range outcomes {
		if _, ok := validIDs[id]; !ok {
			continue
		}
		st := next[id]
		ts := outcome.CheckedAt.UTC()
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		st.LastAttemptAt = ts
		if outcome.Succeeded {
			st.LastCrawledAt = ts
			st.LastError = ""
			st.LastAdded = outcome.Added
		} else {
			st.LastError = strings.TrimSpace(outcome.Error)
		}
		next[id] = st
	}
	return next
}

// ParseIntervalToken parses a user-friendly frequency token (e.g. "hourly", "daily",
// "weekly", "default", "6h", "30m", or integer seconds) into interval_seconds (0 = default).
func ParseIntervalToken(raw string) (int, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "", "default", "auto":
		return 0, nil
	case "hourly", "1h", "hour":
		return 3600, nil
	case "daily", "1d", "24h", "day":
		return 86400, nil
	case "weekly", "7d", "week":
		return 604800, nil
	}
	var secs int
	if strings.HasSuffix(s, "d") {
		days, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
		if err != nil || days <= 0 {
			return 0, fmt.Errorf("invalid interval %q", raw)
		}
		secs = days * 86400
	} else if n, err := strconv.Atoi(s); err == nil {
		secs = n
	} else if d, err := time.ParseDuration(s); err == nil {
		if d <= 0 || d%time.Second != 0 {
			return 0, fmt.Errorf("invalid interval %q", raw)
		}
		secs = int(d / time.Second)
	} else {
		return 0, fmt.Errorf("unsupported interval %q (use default, hourly, 6h, daily, weekly, or seconds %d..%d)", raw, MinIntervalSeconds, MaxIntervalSeconds)
	}
	if secs == 0 {
		return 0, nil
	}
	if secs < MinIntervalSeconds || secs > MaxIntervalSeconds {
		return 0, fmt.Errorf("interval must be between %d and %d seconds (5m..30d)", MinIntervalSeconds, MaxIntervalSeconds)
	}
	return secs, nil
}

// FormatIntervalHuman formats an interval in seconds into a concise label.
func FormatIntervalHuman(secs int) string {
	switch {
	case secs <= 0:
		return "default"
	case secs == 3600:
		return "hourly"
	case secs == 86400:
		return "daily"
	case secs == 604800:
		return "weekly"
	case secs%86400 == 0:
		return fmt.Sprintf("every %dd", secs/86400)
	case secs%3600 == 0:
		return fmt.Sprintf("every %dh", secs/3600)
	case secs%60 == 0:
		return fmt.Sprintf("every %dm", secs/60)
	default:
		return fmt.Sprintf("every %ds", secs)
	}
}

func collectXBridgeTemplates(primary string, fallbacks []string) []string {
	out := make([]string, 0, 1+len(fallbacks))
	seen := make(map[string]struct{}, 1+len(fallbacks))
	add := func(raw string) {
		s := strings.TrimSpace(raw)
		if s == "" {
			return
		}
		if _, ok := seen[s]; ok {
			return
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	add(primary)
	for _, fb := range fallbacks {
		add(fb)
	}
	return out
}

func expandXBridgeURL(tmpl, handle string, limit int) string {
	bridgeURL := strings.ReplaceAll(tmpl, "{handle}", url.PathEscape(handle))
	if !strings.Contains(tmpl, "{handle}") {
		bridgeURL = strings.TrimRight(tmpl, "/") + "/" + url.PathEscape(handle)
	}
	return appendLimitQueryParam(bridgeURL, limit)
}
