package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/phillui-37/personal-mesh/internal/dreaming"
)

type SignalHistoryStore interface {
	ListProcessedSignalsSince(context.Context, time.Time, int) ([]StoredSignal, error)
}

func (m *MemoryStore) ListProcessedSignalsSince(ctx context.Context, since time.Time, limit int) ([]StoredSignal, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []StoredSignal
	for _, row := range m.signals {
		if row.ProcessedAt != nil && row.ProcessedAt.After(since) {
			out = append(out, cloneStoredSignal(*row))
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}
func (s *SQLStore) ListProcessedSignalsSince(ctx context.Context, since time.Time, limit int) ([]StoredSignal, error) {
	q := `SELECT id,schema_version,source,event_id,emitted_at,actor,reply_target,kind,payload,received_at,processed_at,decision_task_id,provider,account_id,conversation_id FROM signals WHERE processed_at>$1 ORDER BY id`
	args := []any{since.UTC()}
	if limit > 0 {
		q += " LIMIT $2"
		args = append(args, limit)
	}
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return readSignalRows(rows)
}

// listObservedSignals assigns the poll cutoff only to rows visible to this poll.
// A writer can choose processed_at before the cutoff and commit after the poll.
// Observation stamps survive failed/skipped runs so the same range can be retried.
func (s *SQLStore) listObservedSignals(ctx context.Context, since, through time.Time) ([]StoredSignal, error) {
	if !through.After(since) {
		return nil, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `UPDATE signals SET dream_observed_ns = $1
		WHERE dream_observed_ns IS NULL AND processed_at <= $2`, through.UnixNano(), through.UTC()); err != nil {
		return nil, err
	}
	var lower int64
	if !since.IsZero() {
		lower = since.UnixNano()
	}
	rows, err := tx.QueryContext(ctx, `SELECT id,schema_version,source,event_id,emitted_at,actor,reply_target,kind,payload,received_at,processed_at,decision_task_id,provider,account_id,conversation_id
		FROM signals WHERE processed_at IS NOT NULL AND
		((dream_observed_ns > $1 AND dream_observed_ns <= $2) OR
		 (dream_observed_ns = 0 AND processed_at > $3 AND processed_at <= $4)) ORDER BY id`,
		lower, through.UnixNano(), since.UTC(), through.UTC())
	if err != nil {
		return nil, err
	}
	signals, err := readSignalRows(rows)
	if err != nil {
		return nil, err
	}
	return signals, tx.Commit()
}

type storeEpisodicSource struct {
	store      SignalHistoryStore
	additional []dreaming.EpisodicSource
}

func NewStoreEpisodicSource(store SignalHistoryStore, additional ...dreaming.EpisodicSource) dreaming.EpisodicSource {
	return storeEpisodicSource{store: store, additional: additional}
}
func (s storeEpisodicSource) ListSignalsSince(ctx context.Context, since time.Time) ([]dreaming.EpisodicEvent, error) {
	return s.ListSignalsThrough(ctx, since, time.Time{})
}

// ListSignalsThrough excludes arrivals newer than the dream run's cutoff
// from both sources, so neither can advance the shared watermark on its own.
func (s storeEpisodicSource) ListSignalsThrough(ctx context.Context, since, through time.Time) ([]dreaming.EpisodicEvent, error) {
	var rows []StoredSignal
	var err error
	if db, ok := s.store.(*SQLStore); ok && !through.IsZero() {
		rows, err = db.listObservedSignals(ctx, since, through)
	} else {
		rows, err = s.store.ListProcessedSignalsSince(ctx, since, 0)
	}
	if err != nil {
		return nil, err
	}
	var events []dreaming.EpisodicEvent
	for _, row := range rows {
		if !through.IsZero() && row.ProcessedAt.After(through) {
			continue
		}
		kind := dreaming.EpisodicSignalKind(row.Signal.Kind)
		switch kind {
		case "consumer_result":
			kind = dreaming.SignalTaskOutcome
		case dreaming.SignalTaskOutcome, dreaming.SignalUserCorrection, dreaming.SignalPolicyRequest, dreaming.SignalHeuristicNote:
		default:
			continue
		}
		// Only the curated statement is eligible for consolidation. Conversation bodies,
		// tool output and arbitrary metadata never become episodic text.
		var payload struct {
			Statement, Scope string
			Status           string
		}
		if json.Unmarshal(row.Signal.Payload, &payload) != nil {
			continue
		}
		if payload.Scope == "" {
			payload.Scope = "general"
		}
		if row.Signal.Kind == "consumer_result" || (kind == dreaming.SignalTaskOutcome && payload.Statement == "") {
			switch payload.Status {
			case "succeeded", "failed", "cancelled", "deferred":
				payload.Statement = "Task outcome: " + payload.Status
			default:
				continue
			}
		}
		if payload.Statement == "" {
			continue
		}
		events = append(events, dreaming.EpisodicEvent{ID: fmt.Sprintf("signal-%d", row.Seq), Kind: kind, Scope: payload.Scope, Text: payload.Statement, EmittedAt: *row.ProcessedAt})
	}
	for _, source := range s.additional {
		delta, err := source.ListSignalsSince(ctx, since)
		if err != nil {
			return nil, err
		}
		for _, event := range delta {
			if through.IsZero() || !event.EmittedAt.After(through) {
				events = append(events, event)
			}
		}
	}
	return events, nil
}
