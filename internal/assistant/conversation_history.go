package assistant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	historyTurns           = 8
	historyRecentTurns     = 2
	historyRecentMaxBytes  = 2000
	historyOlderMaxBytes   = 600
	historyTruncatedSuffix = "…[truncated]"
)

type ConversationTurn struct {
	User            string    `json:"user"`
	Assistant       string    `json:"assistant"`
	ProcessedAt     time.Time `json:"-"`
	LocalOnly       bool      `json:"-"`
	UntrustedSource bool      `json:"-"`
}

func filterTurnsForRoute(turns []ConversationTurn, isLocalRoute bool) []ConversationTurn {
	if len(turns) == 0 || isLocalRoute {
		return turns
	}
	out := make([]ConversationTurn, 0, len(turns))
	for _, t := range turns {
		if t.LocalOnly {
			continue
		}
		out = append(out, t)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func hasUntrustedTurn(turns []ConversationTurn) bool {
	for _, t := range turns {
		if t.UntrustedSource {
			return true
		}
	}
	return false
}

func filterTurnsAfterPersonaUpdate(turns []ConversationTurn, updatedAt time.Time) []ConversationTurn {
	if updatedAt.IsZero() || len(turns) == 0 {
		return turns
	}
	cutoff := updatedAt.UTC()
	filtered := make([]ConversationTurn, 0, len(turns))
	for _, turn := range turns {
		if !turn.ProcessedAt.IsZero() && turn.ProcessedAt.UTC().Before(cutoff) {
			continue
		}
		filtered = append(filtered, turn)
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func historyByteLimit(ageIndex int) int {
	if ageIndex < historyRecentTurns {
		return historyRecentMaxBytes
	}
	return historyOlderMaxBytes
}

// Bound each side of a conversation turn on a valid UTF-8 rune boundary, adding
// an explicit marker when truncated so Lane 1 never treats a cut-off turn as complete.
func historyTextLimit(text string, maxBytes int) string {
	text = strings.TrimSpace(text)
	if maxBytes <= 0 || len(text) <= maxBytes {
		return text
	}
	if maxBytes <= len(historyTruncatedSuffix) {
		end := maxBytes
		for end > 0 && !utf8.RuneStart(text[end]) {
			end--
		}
		return text[:end]
	}
	end := maxBytes - len(historyTruncatedSuffix)
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}
	return strings.TrimRight(text[:end], " \t\n\r") + historyTruncatedSuffix
}

func pairedTurn(inbound, payload []byte, maxBytes int) (ConversationTurn, bool) {
	var body struct {
		Text string `json:"text"`
	}
	var intent struct {
		Input ReplyPayload `json:"input"`
	}
	if json.Unmarshal(inbound, &body) != nil || json.Unmarshal(payload, &intent) != nil {
		return ConversationTurn{}, false
	}
	turn := ConversationTurn{
		User:      historyTextLimit(body.Text, maxBytes),
		Assistant: historyTextLimit(intent.Input.Text, maxBytes),
	}
	return turn, turn.User != "" && turn.Assistant != ""
}

func historyChannel(s contracts.Signal) string {
	if s.ReplyTarget != nil && strings.TrimSpace(s.ReplyTarget.Channel) != "" {
		return strings.TrimSpace(s.ReplyTarget.Channel)
	}
	return strings.TrimSpace(s.Provider)
}

func (m *MemoryStore) RecentConversationTurns(_ context.Context, current StoredSignal) ([]ConversationTurn, error) {
	s := current.Signal
	if strings.TrimSpace(s.ConversationID) == "" {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var turns []ConversationTurn
	for i := len(m.signals) - 1; i >= 0 && len(turns) < historyTurns; i-- {
		prev := m.signals[i]
		p := prev.Signal
		if prev.Seq >= current.Seq || prev.ProcessedAt == nil || !isInteractiveOwnerSignal(p) || p.ConversationID != s.ConversationID || p.Source != s.Source || p.Actor != s.Actor || p.AccountID != s.AccountID || p.Provider != s.Provider || p.ThreadID != s.ThreadID {
			continue
		}
		id := replyActionID(prev.DecisionTaskID, historyChannel(p), p.Source, p.EventID)
		if action := m.outbox[id]; action != nil {
			if turn, ok := pairedTurn(p.Payload, action.Payload, historyByteLimit(len(turns))); ok {
				turn.ProcessedAt = prev.ProcessedAt.UTC()
				turns = append(turns, turn)
			}
		}
	}
	slices.Reverse(turns)
	return turns, nil
}

func (s *SQLStore) RecentConversationTurns(ctx context.Context, current StoredSignal) ([]ConversationTurn, error) {
	sig := current.Signal
	if strings.TrimSpace(sig.ConversationID) == "" {
		return nil, nil
	}
	var turns []ConversationTurn
	before := current.Seq
	// Page backwards since processed signals may have no reply. Close each cursor
	// before looking up actions so the store also works with a single connection.
	for len(turns) < historyTurns {
		rows, err := s.db.QueryContext(ctx, `SELECT id, event_id, decision_task_id, payload, COALESCE(NULLIF(TRIM(reply_target->>'channel'),''),provider), processed_at
 FROM signals WHERE conversation_id=$1 AND source=$2 AND provider=$3 AND account_id=$4 AND actor=$5 AND thread_id=$6 AND id<$7
 AND lane='interactive' AND event_kind IN ('','message','approval') AND processed_at IS NOT NULL AND decision_task_id <> ''
 ORDER BY id DESC LIMIT $8`, sig.ConversationID, sig.Source, sig.Provider, sig.AccountID, sig.Actor, sig.ThreadID, before, historyTurns)
		if err != nil {
			return nil, err
		}
		type candidate struct {
			inbound     []byte
			id          string
			processedAt sql.NullTime
		}
		var batch []candidate
		for rows.Next() {
			var event, task, channel string
			var inbound []byte
			var processedAt sql.NullTime
			if err = rows.Scan(&before, &event, &task, &inbound, &channel, &processedAt); err != nil {
				rows.Close()
				return nil, err
			}
			batch = append(batch, candidate{inbound, replyActionID(task, strings.TrimSpace(channel), sig.Source, event), processedAt})
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
		for _, c := range batch {
			var payload []byte
			err = s.db.QueryRowContext(ctx, `SELECT payload FROM outbox_actions WHERE action_id=$1`, c.id).Scan(&payload)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if turn, ok := pairedTurn(c.inbound, payload, historyByteLimit(len(turns))); ok {
				if c.processedAt.Valid {
					turn.ProcessedAt = c.processedAt.Time.UTC()
				}
				turns = append(turns, turn)
				if len(turns) == historyTurns {
					break
				}
			}
		}
		if len(batch) < historyTurns {
			break
		}
	}
	slices.Reverse(turns)
	return turns, nil
}
