package assistant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxComponentLogBodyBytes  int64 = 512 << 10
	maxComponentLogMessageLen       = 8192
	maxComponentLogAttrsLen         = 8192
	defaultComponentLogLimit        = 80
	maxComponentLogQueryLimit       = 500
)

var safeComponentNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// ComponentLogEntry is one structured or plain-text log record pushed by an opt-in
// per-device log worker and stored for bounded server-side inspection in Cockpit.
type ComponentLogEntry struct {
	ID         int64     `json:"id,omitempty"`
	DeviceID   string    `json:"device_id,omitempty"`
	Component  string    `json:"component"`
	Timestamp  time.Time `json:"ts"`
	IngestedAt time.Time `json:"ingested_at,omitempty"`
	Level      string    `json:"level"`
	Message    string    `json:"message"`
	AttrsJSON  string    `json:"attrs_json,omitempty"`
	SourceFile string    `json:"source_file,omitempty"`
}

// ComponentLogIngestRequest is the JSON body accepted by POST /v1/devices/{device_id}/logs/ingest.
type ComponentLogIngestRequest struct {
	Entries []ComponentLogEntry `json:"entries"`
}

// ComponentLogIngestResponse summarizes one accepted ingest batch.
type ComponentLogIngestResponse struct {
	DeviceID     string `json:"device_id"`
	Accepted     int    `json:"accepted"`
	DroppedLevel int    `json:"dropped_level"`
	Trimmed      int64  `json:"trimmed,omitempty"`
}

// ComponentLogSource describes one known (device_id, component) log stream and its
// live device presence so Cockpit can distinguish offline historical logs from live streams.
type ComponentLogSource struct {
	DeviceID       string     `json:"device_id"`
	Component      string     `json:"component"`
	DeviceStatus   string     `json:"device_status"`
	DeviceLastSeen *time.Time `json:"device_last_seen,omitempty"`
	LastLogAt      time.Time  `json:"last_log_at"`
	LastIngestedAt time.Time  `json:"last_ingested_at"`
	LastLevel      string     `json:"last_level"`
	EntryCount     int64      `json:"entry_count"`
}

// ComponentLogSourcesResponse is returned by GET /v1/cockpit/logs/sources.
type ComponentLogSourcesResponse struct {
	IngestEnabled       bool                 `json:"ingest_enabled"`
	MinLevel            string               `json:"min_level"`
	RetentionDays       int                  `json:"retention_days"`
	MaxEntriesPerSource int                  `json:"max_entries_per_source"`
	Sources             []ComponentLogSource `json:"sources"`
	LegacyServices      []string             `json:"legacy_services"`
	CheckedAt           time.Time            `json:"checked_at"`
}

// ComponentLogQueryFilter defines server-side indexed filtering for GET /v1/cockpit/logs/query.
type ComponentLogQueryFilter struct {
	DeviceID   string
	Component  string
	Level      string
	ExactLevel bool
	Query      string
	Since      time.Time
	Until      time.Time
	BeforeID   int64
	Limit      int
}

// ComponentLogQueryResponse is returned by GET /v1/cockpit/logs/query.
type ComponentLogQueryResponse struct {
	IngestEnabled bool                `json:"ingest_enabled"`
	DeviceID      string              `json:"device_id,omitempty"`
	Component     string              `json:"component,omitempty"`
	DeviceStatus  string              `json:"device_status,omitempty"`
	LastLogAt     *time.Time          `json:"last_log_at,omitempty"`
	Entries       []ComponentLogEntry `json:"entries"`
	NextBeforeID  int64               `json:"next_before_id,omitempty"`
	HasMore       bool                `json:"has_more"`
}

// ComponentLogPruneReport summarizes one retention pruning run on the component log store.
type ComponentLogPruneReport struct {
	ExpiredPruned int64 `json:"expired_pruned"`
	CappedPruned  int64 `json:"capped_pruned"`
	VacuumRan     bool  `json:"vacuum_ran,omitempty"`
}

// ComponentLogStore persists opt-in device component logs in PostgreSQL or SQLite
// (either shared assistant DB or dedicated logs.db).
type ComponentLogStore struct {
	db      *sql.DB
	dialect DBDialect
}

// NewComponentLogStore wraps a SQL database handle initialized with component_logs tables.
func NewComponentLogStore(db *sql.DB, dialect DBDialect) *ComponentLogStore {
	if db == nil {
		return nil
	}
	return &ComponentLogStore{db: db, dialect: dialect}
}

func normalizeComponentLogLevel(raw string) string {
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

func componentLogLevelRank(level string) int {
	switch normalizeComponentLogLevel(level) {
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

func componentLogLevelsAtOrAbove(level string) []string {
	rank := componentLogLevelRank(level)
	all := []string{"DEBUG", "INFO", "WARN", "ERROR"}
	out := make([]string, 0, len(all))
	for _, lv := range all {
		if componentLogLevelRank(lv) >= rank {
			out = append(out, lv)
		}
	}
	return out
}

func validateComponentName(raw string) (string, error) {
	c := strings.ToLower(strings.TrimSpace(raw))
	if !safeComponentNameRe.MatchString(c) || strings.Contains(c, "..") {
		return "", fmt.Errorf("%w: invalid component name %q", ErrInvalidMutation, raw)
	}
	return c, nil
}

func sanitizeLogSourceFile(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	base := filepath.Base(strings.ReplaceAll(raw, "\\", "/"))
	if !safeLogBasenameRe.MatchString(base) || strings.Contains(base, "..") {
		return ""
	}
	return base
}

// ScrubComponentLogText strips ANSI sequences and redacts token patterns plus literal server secrets.
func ScrubComponentLogText(text string, secrets []string) string {
	if text == "" {
		return ""
	}
	out := ansiEscapeRe.ReplaceAllString(text, "")
	out = bearerHeaderRe.ReplaceAllString(out, "${1}[REDACTED]")
	out = ghTokenRe.ReplaceAllString(out, "[REDACTED]")
	out = apiKeyPrefixRe.ReplaceAllString(out, "[REDACTED]")
	out = telegramBotURLRe.ReplaceAllString(out, "bot[REDACTED]")
	out = urlUserInfoRe.ReplaceAllString(out, "${1}[REDACTED]@")
	out = kvSecretRe.ReplaceAllString(out, "${1}[REDACTED]${3}")
	for _, sec := range secrets {
		if len(sec) >= 6 {
			out = strings.ReplaceAll(out, sec, "[REDACTED]")
		}
	}
	return out
}

func sanitizeAttrsJSON(raw string, secrets []string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return "{}"
	}
	scrubbed := ScrubComponentLogText(trimmed, secrets)
	if len(scrubbed) > maxComponentLogAttrsLen {
		return "{}"
	}
	if !json.Valid([]byte(scrubbed)) {
		return "{}"
	}
	return scrubbed
}

func parseDBTimestamp(raw any) time.Time {
	switch v := raw.(type) {
	case time.Time:
		return v.UTC()
	case string:
		return parseTimestampString(v)
	case []byte:
		return parseTimestampString(string(v))
	default:
		return time.Time{}
	}
}

func parseTimestampString(s string) time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

// ParseLogSinceParam parses either an RFC3339 timestamp or a relative window ("15m", "1h", "24h", "7d").
func ParseLogSinceParam(raw string, now time.Time) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.EqualFold(raw, "all") {
		return time.Time{}, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC(), nil
	}
	lower := strings.ToLower(raw)
	if strings.HasSuffix(lower, "d") {
		days, err := strconv.Atoi(strings.TrimSuffix(lower, "d"))
		if err != nil || days <= 0 || days > 365 {
			return time.Time{}, fmt.Errorf("%w: invalid since window %q", ErrInvalidMutation, raw)
		}
		return now.UTC().Add(-time.Duration(days) * 24 * time.Hour), nil
	}
	d, err := time.ParseDuration(lower)
	if err != nil || d <= 0 || d > 365*24*time.Hour {
		return time.Time{}, fmt.Errorf("%w: invalid since window %q", ErrInvalidMutation, raw)
	}
	return now.UTC().Add(-d), nil
}

// IngestBatch validates, filters by minLevel, double-redacts, persists a batch of component logs,
// updates component_log_sources, and enforces per-source row caps.
func (s *ComponentLogStore) IngestBatch(
	ctx context.Context,
	deviceID string,
	entries []ComponentLogEntry,
	cfg LogIngestConfig,
	secrets []string,
	now time.Time,
) (ComponentLogIngestResponse, error) {
	if s == nil || s.db == nil {
		return ComponentLogIngestResponse{}, errors.New("component log store is unavailable")
	}
	devID := strings.TrimSpace(deviceID)
	if devID == "" || len(devID) > 128 {
		return ComponentLogIngestResponse{}, fmt.Errorf("%w: valid device_id is required", ErrInvalidMutation)
	}
	normCfg := cfg.Normalized()
	if len(entries) > normCfg.MaxBatchEntries {
		return ComponentLogIngestResponse{}, fmt.Errorf("%w: batch exceeds max_batch_entries (%d)", ErrInvalidMutation, normCfg.MaxBatchEntries)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	minRank := componentLogLevelRank(normCfg.MinLevel)

	type preparedRow struct {
		component  string
		ts         time.Time
		level      string
		message    string
		attrsJSON  string
		sourceFile string
	}
	type sourceAgg struct {
		lastTS    time.Time
		lastLevel string
		count     int64
	}
	rows := make([]preparedRow, 0, len(entries))
	agg := make(map[string]*sourceAgg)
	droppedLevel := 0

	for _, entry := range entries {
		comp, err := validateComponentName(entry.Component)
		if err != nil {
			return ComponentLogIngestResponse{}, err
		}
		lvl := normalizeComponentLogLevel(entry.Level)
		if componentLogLevelRank(lvl) < minRank {
			droppedLevel++
			continue
		}
		msg := strings.TrimRight(ScrubComponentLogText(strings.ReplaceAll(entry.Message, "\r\n", "\n"), secrets), "\n")
		msg = truncateUTF8Bytes(msg, maxComponentLogMessageLen)
		if strings.TrimSpace(msg) == "" {
			continue
		}
		ts := entry.Timestamp.UTC()
		if ts.IsZero() || ts.After(now.Add(10*time.Minute)) {
			ts = now
		}
		attrs := sanitizeAttrsJSON(entry.AttrsJSON, secrets)
		srcFile := sanitizeLogSourceFile(entry.SourceFile)

		rows = append(rows, preparedRow{
			component:  comp,
			ts:         ts,
			level:      lvl,
			message:    msg,
			attrsJSON:  attrs,
			sourceFile: srcFile,
		})
		a := agg[comp]
		if a == nil {
			a = &sourceAgg{lastTS: ts, lastLevel: lvl}
			agg[comp] = a
		}
		a.count++
		if !ts.Before(a.lastTS) {
			a.lastTS = ts
			a.lastLevel = lvl
		}
	}

	resp := ComponentLogIngestResponse{
		DeviceID:     devID,
		Accepted:     len(rows),
		DroppedLevel: droppedLevel,
	}
	if len(rows) == 0 {
		return resp, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ComponentLogIngestResponse{}, fmt.Errorf("begin component log ingest tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO component_logs (device_id, component, ts, ingested_at, level, message, attrs_json, source_file)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`)
	if err != nil {
		return ComponentLogIngestResponse{}, fmt.Errorf("prepare component log insert: %w", err)
	}
	defer stmt.Close()

	for _, r := range rows {
		if _, err := stmt.ExecContext(ctx, devID, r.component, r.ts, now, r.level, r.message, r.attrsJSON, r.sourceFile); err != nil {
			return ComponentLogIngestResponse{}, fmt.Errorf("insert component log: %w", err)
		}
	}

	for comp, a := range agg {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO component_log_sources (device_id, component, last_log_at, last_ingested_at, last_level, entry_count)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (device_id, component) DO UPDATE SET
				last_log_at = CASE WHEN excluded.last_log_at > component_log_sources.last_log_at THEN excluded.last_log_at ELSE component_log_sources.last_log_at END,
				last_ingested_at = excluded.last_ingested_at,
				last_level = excluded.last_level,
				entry_count = component_log_sources.entry_count + excluded.entry_count
		`, devID, comp, a.lastTS, now, a.lastLevel, a.count); err != nil {
			return ComponentLogIngestResponse{}, fmt.Errorf("upsert component log source: %w", err)
		}
		trimmed, err := trimSourceCapTx(ctx, tx, devID, comp, normCfg.MaxEntriesPerSource)
		if err != nil {
			return ComponentLogIngestResponse{}, err
		}
		resp.Trimmed += trimmed
	}

	if err := tx.Commit(); err != nil {
		return ComponentLogIngestResponse{}, fmt.Errorf("commit component log ingest tx: %w", err)
	}
	return resp, nil
}

func trimSourceCapTx(ctx context.Context, tx *sql.Tx, deviceID, component string, maxEntries int) (int64, error) {
	if maxEntries <= 0 {
		return 0, nil
	}
	var total int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM component_logs WHERE device_id = $1 AND component = $2
	`, deviceID, component).Scan(&total); err != nil {
		return 0, fmt.Errorf("count component log cap: %w", err)
	}
	excess := total - int64(maxEntries)
	if excess <= 0 {
		return 0, nil
	}
	res, err := tx.ExecContext(ctx, `
		DELETE FROM component_logs
		WHERE id IN (
			SELECT id FROM component_logs
			WHERE device_id = $1 AND component = $2
			ORDER BY ts ASC, id ASC
			LIMIT $3
		)
	`, deviceID, component, excess)
	if err != nil {
		return 0, fmt.Errorf("trim component log cap: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// ListSources returns all known (device_id, component) metadata rows ordered by most recent log timestamp.
func (s *ComponentLogStore) ListSources(ctx context.Context) ([]ComponentLogSource, error) {
	if s == nil || s.db == nil {
		return []ComponentLogSource{}, nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT device_id, component, last_log_at, last_ingested_at, last_level, entry_count
		FROM component_log_sources
		ORDER BY last_log_at DESC, device_id ASC, component ASC
	`)
	if err != nil {
		if isMissingTableErr(err) {
			return []ComponentLogSource{}, nil
		}
		return nil, fmt.Errorf("list component log sources: %w", err)
	}
	defer rows.Close()

	out := make([]ComponentLogSource, 0)
	for rows.Next() {
		var src ComponentLogSource
		var rawLastLog, rawLastIngested any
		if err := rows.Scan(&src.DeviceID, &src.Component, &rawLastLog, &rawLastIngested, &src.LastLevel, &src.EntryCount); err != nil {
			return nil, fmt.Errorf("scan component log source: %w", err)
		}
		src.LastLogAt = parseDBTimestamp(rawLastLog)
		src.LastIngestedAt = parseDBTimestamp(rawLastIngested)
		out = append(out, src)
	}
	return out, rows.Err()
}

// Query executes a bounded server-side indexed log query ordered newest-first with cursor pagination.
func (s *ComponentLogStore) Query(ctx context.Context, filter ComponentLogQueryFilter) ([]ComponentLogEntry, int64, bool, error) {
	if s == nil || s.db == nil {
		return []ComponentLogEntry{}, 0, false, nil
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = defaultComponentLogLimit
	}
	if limit > maxComponentLogQueryLimit {
		limit = maxComponentLogQueryLimit
	}

	var conds []string
	var args []any
	addArg := func(val any) string {
		args = append(args, val)
		return fmt.Sprintf("$%d", len(args))
	}

	if dev := strings.TrimSpace(filter.DeviceID); dev != "" && !strings.EqualFold(dev, "all") {
		conds = append(conds, "device_id = "+addArg(dev))
	}
	if comp := strings.ToLower(strings.TrimSpace(filter.Component)); comp != "" && comp != "all" {
		conds = append(conds, "component = "+addArg(comp))
	}
	if lvl := strings.TrimSpace(filter.Level); lvl != "" && !strings.EqualFold(lvl, "all") {
		if filter.ExactLevel {
			conds = append(conds, "level = "+addArg(normalizeComponentLogLevel(lvl)))
		} else {
			levels := componentLogLevelsAtOrAbove(lvl)
			placeholders := make([]string, 0, len(levels))
			for _, lv := range levels {
				placeholders = append(placeholders, addArg(lv))
			}
			conds = append(conds, "level IN ("+strings.Join(placeholders, ",")+")")
		}
	}
	if !filter.Since.IsZero() {
		conds = append(conds, "ts >= "+addArg(filter.Since.UTC()))
	}
	if !filter.Until.IsZero() {
		conds = append(conds, "ts <= "+addArg(filter.Until.UTC()))
	}
	if filter.BeforeID > 0 {
		conds = append(conds, "id < "+addArg(filter.BeforeID))
	}
	if q := strings.TrimSpace(filter.Query); q != "" {
		likePattern := "%" + strings.ToLower(q) + "%"
		p1 := addArg(likePattern)
		p2 := addArg(likePattern)
		conds = append(conds, fmt.Sprintf("(LOWER(message) LIKE %s OR LOWER(attrs_json) LIKE %s)", p1, p2))
	}

	whereClause := ""
	if len(conds) > 0 {
		whereClause = " WHERE " + strings.Join(conds, " AND ")
	}
	limitArg := addArg(limit + 1)

	querySQL := `
		SELECT id, device_id, component, ts, ingested_at, level, message, attrs_json, source_file
		FROM component_logs` + whereClause + `
		ORDER BY ts DESC, id DESC
		LIMIT ` + limitArg

	rows, err := s.db.QueryContext(ctx, querySQL, args...)
	if err != nil {
		if isMissingTableErr(err) {
			return []ComponentLogEntry{}, 0, false, nil
		}
		return nil, 0, false, fmt.Errorf("query component logs: %w", err)
	}
	defer rows.Close()

	entries := make([]ComponentLogEntry, 0, limit+1)
	for rows.Next() {
		var e ComponentLogEntry
		var rawTS, rawIngested any
		if err := rows.Scan(&e.ID, &e.DeviceID, &e.Component, &rawTS, &rawIngested, &e.Level, &e.Message, &e.AttrsJSON, &e.SourceFile); err != nil {
			return nil, 0, false, fmt.Errorf("scan component log row: %w", err)
		}
		e.Timestamp = parseDBTimestamp(rawTS)
		e.IngestedAt = parseDBTimestamp(rawIngested)
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, false, err
	}

	hasMore := false
	if len(entries) > limit {
		hasMore = true
		entries = entries[:limit]
	}
	var nextBeforeID int64
	if hasMore && len(entries) > 0 {
		nextBeforeID = entries[len(entries)-1].ID
	}
	return entries, nextBeforeID, hasMore, nil
}

// Prune deletes expired component log rows older than retentionDays and enforces maxEntriesPerSource.
func (s *ComponentLogStore) Prune(ctx context.Context, retentionDays, maxEntriesPerSource int, dryRun, runVacuum bool, now time.Time) (ComponentLogPruneReport, error) {
	if s == nil || s.db == nil {
		return ComponentLogPruneReport{}, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if retentionDays <= 0 {
		retentionDays = 7
	}
	cutoff := now.UTC().AddDate(0, 0, -retentionDays)
	var rep ComponentLogPruneReport

	if dryRun {
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM component_logs WHERE ts < $1`, cutoff).Scan(&rep.ExpiredPruned); err != nil {
			if isMissingTableErr(err) {
				return rep, nil
			}
			return rep, fmt.Errorf("dry-run prune component logs: %w", err)
		}
		return rep, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return rep, fmt.Errorf("begin prune component logs tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `DELETE FROM component_logs WHERE ts < $1`, cutoff)
	if err != nil {
		if isMissingTableErr(err) {
			return rep, nil
		}
		return rep, fmt.Errorf("prune expired component logs: %w", err)
	}
	if n, rerr := res.RowsAffected(); rerr == nil {
		rep.ExpiredPruned = n
	}

	if maxEntriesPerSource > 0 {
		sources, serr := s.listSourceKeysTx(ctx, tx)
		if serr != nil {
			return rep, serr
		}
		for _, pair := range sources {
			trimmed, terr := trimSourceCapTx(ctx, tx, pair[0], pair[1], maxEntriesPerSource)
			if terr != nil {
				return rep, terr
			}
			rep.CappedPruned += trimmed
		}
	}

	if err := tx.Commit(); err != nil {
		return rep, fmt.Errorf("commit prune component logs tx: %w", err)
	}

	if runVacuum && (rep.ExpiredPruned > 0 || rep.CappedPruned > 0) {
		var stmts []string
		switch s.dialect {
		case DialectSQLite:
			stmts = []string{`PRAGMA wal_checkpoint(TRUNCATE)`, `PRAGMA optimize`, `VACUUM`}
		case DialectPostgres:
			stmts = []string{`VACUUM (ANALYZE) component_logs`}
		}
		for _, stmt := range stmts {
			if _, err := s.db.ExecContext(ctx, stmt); err != nil && !isMissingTableErr(err) {
				return rep, fmt.Errorf("vacuum component logs (%s): %w", stmt, err)
			}
		}
		rep.VacuumRan = len(stmts) > 0
	}
	return rep, nil
}

func (s *ComponentLogStore) listSourceKeysTx(ctx context.Context, tx *sql.Tx) ([][2]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT device_id, component FROM component_log_sources`)
	if err != nil {
		if isMissingTableErr(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("list source keys for prune: %w", err)
	}
	defer rows.Close()
	var out [][2]string
	for rows.Next() {
		var d, c string
		if err := rows.Scan(&d, &c); err != nil {
			return nil, err
		}
		out = append(out, [2]string{d, c})
	}
	return out, rows.Err()
}

// DevicePresenceSnapshot enriches ComponentLogSource rows with live presence derived from
// the authenticated device activity tracker and recent log ingestion timestamps.
func EnrichComponentLogSources(sources []ComponentLogSource, tracker *DeviceActivityTracker, now time.Time) []ComponentLogSource {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	out := make([]ComponentLogSource, len(sources))
	copy(out, sources)

	var seenMap map[string]time.Time
	if tracker != nil {
		tracker.mu.RLock()
		seenMap = make(map[string]time.Time, len(tracker.lastSee))
		for k, v := range tracker.lastSee {
			seenMap[k] = v
		}
		tracker.mu.RUnlock()
	}

	for i := range out {
		var latest time.Time
		if seenMap != nil {
			if t, ok := seenMap[out[i].DeviceID]; ok && !t.IsZero() {
				latest = t.UTC()
			}
		}
		if out[i].LastIngestedAt.After(latest) {
			latest = out[i].LastIngestedAt.UTC()
		}
		if !latest.IsZero() {
			t := latest
			out[i].DeviceLastSeen = &t
		}
		switch {
		case !latest.IsZero() && now.Sub(latest) <= defaultDeviceStaleAfter:
			out[i].DeviceStatus = "online"
		case !latest.IsZero() && now.Sub(latest) <= 15*time.Minute:
			out[i].DeviceStatus = "stale"
		default:
			out[i].DeviceStatus = "offline"
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LastLogAt.Equal(out[j].LastLogAt) {
			return out[i].LastLogAt.After(out[j].LastLogAt)
		}
		if out[i].DeviceID != out[j].DeviceID {
			return out[i].DeviceID < out[j].DeviceID
		}
		return out[i].Component < out[j].Component
	})
	return out
}

// logIngestLimiter enforces a per-device fixed-window request rate limit for log ingestion.
type logIngestLimiter struct {
	mu      sync.Mutex
	windows map[string]*logRateWindow
}

type logRateWindow struct {
	minute int64
	count  int
}

func newLogIngestLimiter() *logIngestLimiter {
	return &logIngestLimiter{windows: make(map[string]*logRateWindow)}
}

func (l *logIngestLimiter) Allow(deviceID string, maxPerMin int, now time.Time) bool {
	if l == nil || maxPerMin <= 0 {
		return true
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	minKey := now.Unix() / 60
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.windows) > 512 {
		for k, w := range l.windows {
			if w.minute < minKey-1 {
				delete(l.windows, k)
			}
		}
	}
	w := l.windows[deviceID]
	if w == nil || w.minute != minKey {
		l.windows[deviceID] = &logRateWindow{minute: minKey, count: 1}
		return true
	}
	if w.count >= maxPerMin {
		return false
	}
	w.count++
	return true
}
