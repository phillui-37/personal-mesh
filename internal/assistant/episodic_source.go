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

type storeEpisodicSource struct {
	store      SignalHistoryStore
	additional []dreaming.EpisodicSource
}

func NewStoreEpisodicSource(store SignalHistoryStore, additional ...dreaming.EpisodicSource) dreaming.EpisodicSource {
	return storeEpisodicSource{store: store, additional: additional}
}
func (s storeEpisodicSource) ListSignalsSince(ctx context.Context, since time.Time) ([]dreaming.EpisodicEvent, error) {
	rows, err := s.store.ListProcessedSignalsSince(ctx, since, 0)
	if err != nil {
		return nil, err
	}
	var events []dreaming.EpisodicEvent
	for _, row := range rows {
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
	// Read working memory after the persistent signal history so its events
	// cannot be overtaken by a later processed signal in this run's watermark.
	for _, source := range s.additional {
		delta, err := source.ListSignalsSince(ctx, since)
		if err != nil {
			return nil, err
		}
		events = append(events, delta...)
	}
	return events, nil
}
