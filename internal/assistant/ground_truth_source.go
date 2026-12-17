package assistant

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/internal/dreaming"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"slices"
)

const (
	groundTruthMaxSnippetBytes = 480
	groundTruthScanCap         = 200
)

// StoreGroundTruthSource exposes strictly read-only, secret-scrubbed access to raw
// conversation turns (signals + outbox_actions) and task execution events (task_events)
// for Dreaming v2 fact verification and Lane 1 dual-track Wiki+Raw search.
type StoreGroundTruthSource struct {
	sqlStore *SQLStore
	memStore *MemoryStore
}

// NewStoreGroundTruthSource adapts a SQLStore or MemoryStore into a dreaming.GroundTruthSource.
func NewStoreGroundTruthSource(store any) *StoreGroundTruthSource {
	src := &StoreGroundTruthSource{}
	switch st := store.(type) {
	case *SQLStore:
		src.sqlStore = st
	case *MemoryStore:
		src.memStore = st
	}
	return src
}

func groundTruthClampLimit(limit int) int {
	if limit <= 0 {
		return dreaming.DefaultGroundTruthLimit
	}
	if limit > dreaming.MaxGroundTruthLimit {
		return dreaming.MaxGroundTruthLimit
	}
	return limit
}

func groundTruthMatches(haystack, query string) bool {
	tokens := strings.Fields(strings.ToLower(strings.TrimSpace(query)))
	if len(tokens) == 0 {
		return true
	}
	lower := strings.ToLower(haystack)
	for _, tok := range tokens {
		if !strings.Contains(lower, tok) {
			return false
		}
	}
	return true
}

func groundTruthSafeText(s string) bool {
	return !contracts.ContainsProhibitedSecret(s) && !ContainsSelfEvolveInjection(s)
}

// SearchTranscripts searches sanitized direct conversation turns newest-first.
func (s *StoreGroundTruthSource) SearchTranscripts(ctx context.Context, query string, since time.Time, limit int) ([]dreaming.GroundTruthRecord, error) {
	return s.SearchTranscriptsForRoute(ctx, "", "", query, since, limit)
}

// SearchTranscriptsForRoute searches sanitized direct conversation turns and delivered
// owner proactive_chat turns newest-first, enforcing route-scoped local_only isolation.
func (s *StoreGroundTruthSource) SearchTranscriptsForRoute(ctx context.Context, ownerID, modelRoute, query string, since time.Time, limit int) ([]dreaming.GroundTruthRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s == nil || (s.sqlStore == nil && s.memStore == nil) {
		return nil, nil
	}
	lim := groundTruthClampLimit(limit)
	var base []dreaming.GroundTruthRecord
	var err error
	if s.memStore != nil {
		base = s.searchTranscriptsMem(query, since, lim)
	} else {
		base, err = s.searchTranscriptsSQL(ctx, query, since, lim)
		if err != nil {
			return nil, err
		}
	}
	owner := strings.TrimSpace(ownerID)
	if s.sqlStore == nil || s.sqlStore.db == nil || owner == "" {
		return base, nil
	}
	// Fail closed: empty or unknown routes are never treated as local for local_only proactive turns.
	isLocal := IsLocalModelRoute(modelRoute)
	proactiveRecs, perr := s.searchProactiveTurnsSQL(ctx, owner, isLocal, query, since, lim)
	if perr != nil {
		// Fail closed if table is missing on legacy fixtures; otherwise propagate error.
		if isMissingTableErr(perr) {
			return base, nil
		}
		return nil, perr
	}
	if len(proactiveRecs) == 0 {
		return base, nil
	}
	combined := append(base, proactiveRecs...)
	slices.SortStableFunc(combined, func(a, b dreaming.GroundTruthRecord) int {
		if a.Timestamp.After(b.Timestamp) {
			return -1
		}
		if a.Timestamp.Before(b.Timestamp) {
			return 1
		}
		return strings.Compare(b.Ref, a.Ref)
	})
	if len(combined) > lim {
		combined = combined[:lim]
	}
	return combined, nil
}

func (s *StoreGroundTruthSource) searchProactiveTurnsSQL(ctx context.Context, ownerID string, isLocalRoute bool, query string, since time.Time, limit int) ([]dreaming.GroundTruthRecord, error) {
	q := `SELECT id, channel, text, local_only, delivered_at
	      FROM proactive_turns
	      WHERE owner_id = $1
	        AND kind = 'proactive_chat'
	        AND status = 'delivered'
	        AND delivered_at IS NOT NULL`
	args := []any{ownerID}
	if !isLocalRoute {
		q += ` AND local_only = FALSE`
	}
	if !since.IsZero() {
		args = append(args, since.UTC())
		q += fmt.Sprintf(` AND delivered_at >= $%d`, len(args))
	}
	args = append(args, groundTruthScanCap)
	q += fmt.Sprintf(` ORDER BY delivered_at DESC LIMIT $%d`, len(args))

	rows, err := s.sqlStore.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]dreaming.GroundTruthRecord, 0, limit)
	for rows.Next() && len(out) < limit {
		var id, channel, text string
		var localOnly bool
		var delAt time.Time
		if err := rows.Scan(&id, &channel, &text, &localOnly, &delAt); err != nil {
			return nil, err
		}
		if localOnly && !isLocalRoute {
			continue
		}
		text = strings.TrimSpace(text)
		if text == "" || !groundTruthSafeText(text) {
			continue
		}
		summary := historyTextLimit("Assistant (proactive): "+text, groundTruthMaxSnippetBytes)
		if !groundTruthMatches(summary+" "+channel, query) {
			continue
		}
		out = append(out, dreaming.GroundTruthRecord{
			Ref:       "proactive:" + id,
			Kind:      "proactive_chat",
			Timestamp: delAt.UTC(),
			Scope:     nonEmptyOr(strings.TrimSpace(channel), "proactive"),
			Summary:   summary,
		})
	}
	return out, rows.Err()
}

func (s *StoreGroundTruthSource) searchTranscriptsMem(query string, since time.Time, limit int) []dreaming.GroundTruthRecord {
	s.memStore.mu.Lock()
	defer s.memStore.mu.Unlock()
	out := make([]dreaming.GroundTruthRecord, 0, limit)
	scanned := 0
	for i := len(s.memStore.signals) - 1; i >= 0 && len(out) < limit && scanned < groundTruthScanCap; i-- {
		row := s.memStore.signals[i]
		if row.ProcessedAt == nil || !isInteractiveOwnerSignal(row.Signal) || row.DecisionTaskID == "" {
			continue
		}
		ts := row.ProcessedAt.UTC()
		if !since.IsZero() && ts.Before(since.UTC()) {
			break
		}
		scanned++
		ch := historyChannel(row.Signal)
		actID := replyActionID(row.DecisionTaskID, ch, row.Signal.Source, row.Signal.EventID)
		action := s.memStore.outbox[actID]
		if action == nil {
			continue
		}
		turn, ok := pairedTurn(row.Signal.Payload, action.Payload, groundTruthMaxSnippetBytes/2)
		if !ok || !groundTruthSafeText(turn.User) || !groundTruthSafeText(turn.Assistant) {
			continue
		}
		summary := historyTextLimit(fmt.Sprintf("User: %s | Assistant: %s", turn.User, turn.Assistant), groundTruthMaxSnippetBytes)
		if !groundTruthMatches(summary+" "+ch, query) {
			continue
		}
		out = append(out, dreaming.GroundTruthRecord{
			Ref:       fmt.Sprintf("turn:seq-%d", row.Seq),
			Kind:      "conversation_turn",
			Timestamp: ts,
			Scope:     ch,
			Summary:   summary,
		})
	}
	return out
}

func (s *StoreGroundTruthSource) searchTranscriptsSQL(ctx context.Context, query string, since time.Time, limit int) ([]dreaming.GroundTruthRecord, error) {
	q := `SELECT id, source, event_id, decision_task_id, payload,
	             COALESCE(NULLIF(TRIM(reply_target->>'channel'),''), provider), processed_at
	      FROM signals
	      WHERE lane = 'interactive'
	        AND event_kind IN ('', 'message', 'approval')
	        AND processed_at IS NOT NULL
	        AND decision_task_id <> ''`
	args := []any{}
	if !since.IsZero() {
		args = append(args, since.UTC())
		q += fmt.Sprintf(` AND processed_at >= $%d`, len(args))
	}
	args = append(args, groundTruthScanCap)
	q += fmt.Sprintf(` ORDER BY id DESC LIMIT $%d`, len(args))

	rows, err := s.sqlStore.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	type rowItem struct {
		seq         int64
		actionID    string
		channel     string
		inbound     []byte
		processedAt time.Time
	}
	var candidates []rowItem
	for rows.Next() {
		var seq int64
		var src, eventID, taskID, channel string
		var inbound []byte
		var processedAt sql.NullTime
		if err := rows.Scan(&seq, &src, &eventID, &taskID, &inbound, &channel, &processedAt); err != nil {
			rows.Close()
			return nil, err
		}
		if !processedAt.Valid {
			continue
		}
		ch := strings.TrimSpace(channel)
		candidates = append(candidates, rowItem{
			seq:         seq,
			actionID:    replyActionID(taskID, ch, src, eventID),
			channel:     ch,
			inbound:     inbound,
			processedAt: processedAt.Time.UTC(),
		})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	out := make([]dreaming.GroundTruthRecord, 0, limit)
	for _, c := range candidates {
		if len(out) >= limit {
			break
		}
		var replyPayload []byte
		err := s.sqlStore.db.QueryRowContext(ctx, `SELECT payload FROM outbox_actions WHERE action_id = $1`, c.actionID).Scan(&replyPayload)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		turn, ok := pairedTurn(c.inbound, replyPayload, groundTruthMaxSnippetBytes/2)
		if !ok || !groundTruthSafeText(turn.User) || !groundTruthSafeText(turn.Assistant) {
			continue
		}
		summary := historyTextLimit(fmt.Sprintf("User: %s | Assistant: %s", turn.User, turn.Assistant), groundTruthMaxSnippetBytes)
		if !groundTruthMatches(summary+" "+c.channel, query) {
			continue
		}
		out = append(out, dreaming.GroundTruthRecord{
			Ref:       fmt.Sprintf("turn:seq-%d", c.seq),
			Kind:      "conversation_turn",
			Timestamp: c.processedAt,
			Scope:     c.channel,
			Summary:   summary,
		})
	}
	return out, nil
}

// SearchTaskEvents searches sanitized task execution events (status transitions, failures, rationales).
func (s *StoreGroundTruthSource) SearchTaskEvents(ctx context.Context, query string, since time.Time, limit int) ([]dreaming.GroundTruthRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s == nil || (s.sqlStore == nil && s.memStore == nil) {
		return nil, nil
	}
	lim := groundTruthClampLimit(limit)
	if s.memStore != nil {
		return s.searchTaskEventsMem(query, since, lim), nil
	}
	return s.searchTaskEventsSQL(ctx, query, since, lim)
}

func (s *StoreGroundTruthSource) searchTaskEventsMem(query string, since time.Time, limit int) []dreaming.GroundTruthRecord {
	s.memStore.mu.Lock()
	defer s.memStore.mu.Unlock()
	type evWrap struct {
		ev    contracts.TaskEvent
		title string
	}
	var all []evWrap
	for taskID, evs := range s.memStore.taskEvents {
		title := ""
		if task := s.memStore.tasks[taskID]; task != nil {
			title = task.Title
		}
		for _, ev := range evs {
			all = append(all, evWrap{ev: ev, title: title})
		}
	}
	// Sort newest-first by CreatedAt then ID.
	for i := 0; i < len(all); i++ {
		for j := i + 1; j < len(all); j++ {
			if all[j].ev.CreatedAt.After(all[i].ev.CreatedAt) ||
				(all[j].ev.CreatedAt.Equal(all[i].ev.CreatedAt) && all[j].ev.ID > all[i].ev.ID) {
				all[i], all[j] = all[j], all[i]
			}
		}
	}
	out := make([]dreaming.GroundTruthRecord, 0, limit)
	for _, item := range all {
		if len(out) >= limit {
			break
		}
		ts := item.ev.CreatedAt.UTC()
		if !since.IsZero() && ts.Before(since.UTC()) {
			continue
		}
		raw := fmt.Sprintf("[%s->%s] %s: %s (source=%s)", item.ev.FromStatus, item.ev.ToStatus, item.title, item.ev.Rationale, item.ev.SignalSource)
		if !groundTruthSafeText(raw) {
			continue
		}
		summary := historyTextLimit(raw, groundTruthMaxSnippetBytes)
		if !groundTruthMatches(summary+" "+item.ev.TaskID, query) {
			continue
		}
		out = append(out, dreaming.GroundTruthRecord{
			Ref:       "task_event:" + item.ev.ID,
			Kind:      "task_event",
			Timestamp: ts,
			Scope:     "task:" + item.ev.TaskID,
			Summary:   summary,
		})
	}
	return out
}

func (s *StoreGroundTruthSource) searchTaskEventsSQL(ctx context.Context, query string, since time.Time, limit int) ([]dreaming.GroundTruthRecord, error) {
	q := `SELECT e.id, e.task_id, e.signal_source, e.from_status, e.to_status, e.rationale, e.created_at, COALESCE(t.title, '')
	      FROM task_events e
	      LEFT JOIN tasks t ON t.id = e.task_id
	      WHERE 1=1`
	args := []any{}
	if !since.IsZero() {
		args = append(args, since.UTC())
		q += fmt.Sprintf(` AND e.created_at >= $%d`, len(args))
	}
	args = append(args, groundTruthScanCap)
	q += fmt.Sprintf(` ORDER BY e.created_at DESC, e.id DESC LIMIT $%d`, len(args))

	rows, err := s.sqlStore.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]dreaming.GroundTruthRecord, 0, limit)
	for rows.Next() {
		var id, taskID, sigSrc, fromSt, toSt, rationale, title string
		var createdAt time.Time
		if err := rows.Scan(&id, &taskID, &sigSrc, &fromSt, &toSt, &rationale, &createdAt, &title); err != nil {
			return nil, err
		}
		raw := fmt.Sprintf("[%s->%s] %s: %s (source=%s)", fromSt, toSt, title, rationale, sigSrc)
		if !groundTruthSafeText(raw) {
			continue
		}
		summary := historyTextLimit(raw, groundTruthMaxSnippetBytes)
		if !groundTruthMatches(summary+" "+taskID, query) {
			continue
		}
		out = append(out, dreaming.GroundTruthRecord{
			Ref:       "task_event:" + id,
			Kind:      "task_event",
			Timestamp: createdAt.UTC(),
			Scope:     "task:" + taskID,
			Summary:   summary,
		})
		if len(out) >= limit {
			break
		}
	}
	return out, rows.Err()
}
