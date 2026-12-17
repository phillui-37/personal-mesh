package assistant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	ProactiveKindChat             = "proactive_chat"
	ProactiveKindApprovalAlert    = "approval_alert"
	ProactiveKindApprovalReminder = "approval_reminder"
	ProactiveKindSelfEvolveDigest = "self_evolve_digest"

	DeliveryModeFailover             = "failover"
	DeliveryModePrimaryWithWebMirror = "primary_with_web_mirror"

	maxSelfEvolveDigestItems = 3
)

var supportedProactiveChannels = []string{"telegram", "web"}

// ValidateProactiveChannelOrder validates a Cockpit-configured channel priority order.
// Rules: deduplicated supported channels only, and "web" MUST be the final fallback element.
func ValidateProactiveChannelOrder(order []string) ([]string, error) {
	if len(order) == 0 {
		return []string{"telegram", "web"}, nil
	}
	seen := make(map[string]bool, len(order))
	out := make([]string, 0, len(order))
	for _, raw := range order {
		ch := strings.ToLower(strings.TrimSpace(raw))
		if ch == "" {
			continue
		}
		if !slices.Contains(supportedProactiveChannels, ch) {
			return nil, fmt.Errorf("unsupported proactive channel %q (supported: %s)", ch, strings.Join(supportedProactiveChannels, ", "))
		}
		if seen[ch] {
			return nil, fmt.Errorf("duplicate proactive channel %q in channel_order", ch)
		}
		seen[ch] = true
		out = append(out, ch)
	}
	if len(out) == 0 {
		return []string{"telegram", "web"}, nil
	}
	if out[len(out)-1] != "web" {
		return nil, errors.New(`proactive channel_order must keep "web" as the final fallback channel`)
	}
	return out, nil
}

// ProactiveTargetConfig describes runtime channel availability and owner-verified identities.
type ProactiveTargetConfig struct {
	OwnerID                     string
	ChannelOrder                []string
	TelegramEnabled             bool
	TelegramAccountID           string
	TelegramAllowedUserIDs      []int64
	ExplicitTelegramChatID      string
	PersonaDigestTelegramChatID string
}

// ResolvedDeliveryTarget is the resolved destination selected from DeliveryChain.
type ResolvedDeliveryTarget struct {
	Channel        string `json:"channel"`
	Address        string `json:"address"`
	ConversationID string `json:"conversation_id"`
	OwnerID        string `json:"owner_id"`
}

func isAllowedOwnerTelegramDM(rawChatID string, allowed []int64) (string, bool) {
	trimmed := strings.TrimSpace(rawChatID)
	if trimmed == "" || len(allowed) == 0 {
		return "", false
	}
	id, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || id <= 0 {
		return "", false
	}
	if !slices.Contains(allowed, id) {
		return "", false
	}
	return strconv.FormatInt(id, 10), true
}

// ResolveOwnerProactiveTarget walks ChannelOrder and selects the first configured,
// owner-verified destination, always falling back to owner-scoped "web" last.
func ResolveOwnerProactiveTarget(ctx context.Context, db *sql.DB, cfg ProactiveTargetConfig) (ResolvedDeliveryTarget, error) {
	owner := strings.TrimSpace(cfg.OwnerID)
	if owner == "" {
		return ResolvedDeliveryTarget{}, errors.New("proactive target resolution requires owner_id")
	}
	order, err := ValidateProactiveChannelOrder(cfg.ChannelOrder)
	if err != nil {
		return ResolvedDeliveryTarget{}, err
	}
	acct := strings.TrimSpace(cfg.TelegramAccountID)
	if acct == "" {
		acct = "bot"
	}

	for _, ch := range order {
		switch ch {
		case "telegram":
			if !cfg.TelegramEnabled || len(cfg.TelegramAllowedUserIDs) == 0 {
				continue
			}
			if chatID, ok := isAllowedOwnerTelegramDM(cfg.ExplicitTelegramChatID, cfg.TelegramAllowedUserIDs); ok {
				return ResolvedDeliveryTarget{
					Channel:        "telegram",
					Address:        chatID,
					ConversationID: fmt.Sprintf("telegram:%s:%s", acct, chatID),
					OwnerID:        owner,
				}, nil
			}
			if chatID, ok := isAllowedOwnerTelegramDM(cfg.PersonaDigestTelegramChatID, cfg.TelegramAllowedUserIDs); ok {
				return ResolvedDeliveryTarget{
					Channel:        "telegram",
					Address:        chatID,
					ConversationID: fmt.Sprintf("telegram:%s:%s", acct, chatID),
					OwnerID:        owner,
				}, nil
			}
			// Only auto-detect from DM history or single allowlisted ID when the allowlist is unambiguous
			// (1 user). With multiple allowlisted users and no explicit owner chat_id, fall back to Web
			// rather than risking delivery to a different allowlisted user.
			if len(cfg.TelegramAllowedUserIDs) == 1 && cfg.TelegramAllowedUserIDs[0] > 0 {
				if db != nil {
					if chatID := lookupLatestDirectOwnerTelegramChat(ctx, db, cfg.TelegramAllowedUserIDs); chatID != "" {
						return ResolvedDeliveryTarget{
							Channel:        "telegram",
							Address:        chatID,
							ConversationID: fmt.Sprintf("telegram:%s:%s", acct, chatID),
							OwnerID:        owner,
						}, nil
					}
				}
				chatID := strconv.FormatInt(cfg.TelegramAllowedUserIDs[0], 10)
				return ResolvedDeliveryTarget{
					Channel:        "telegram",
					Address:        chatID,
					ConversationID: fmt.Sprintf("telegram:%s:%s", acct, chatID),
					OwnerID:        owner,
				}, nil
			}
		case "web":
			return ResolvedDeliveryTarget{
				Channel:        "web",
				Address:        "",
				ConversationID: "web:owner:" + owner,
				OwnerID:        owner,
			}, nil
		}
	}
	return ResolvedDeliveryTarget{
		Channel:        "web",
		Address:        "",
		ConversationID: "web:owner:" + owner,
		OwnerID:        owner,
	}, nil
}

func lookupLatestDirectOwnerTelegramChat(ctx context.Context, db *sql.DB, allowed []int64) string {
	rows, err := db.QueryContext(ctx, `
		SELECT actor, reply_target
		FROM signals
		WHERE provider = 'telegram' AND is_direct = TRUE
		ORDER BY id DESC LIMIT 20`)
	if err != nil {
		return ""
	}
	defer rows.Close()
	for rows.Next() {
		var actor string
		var rtRaw sql.NullString
		if err := rows.Scan(&actor, &rtRaw); err != nil {
			continue
		}
		if _, ok := isAllowedOwnerTelegramDM(actor, allowed); !ok {
			continue
		}
		if rtRaw.Valid && strings.TrimSpace(rtRaw.String) != "" {
			var rt contracts.ReplyTarget
			if json.Unmarshal([]byte(rtRaw.String), &rt) == nil {
				if chatID, ok := isAllowedOwnerTelegramDM(rt.Address, allowed); ok {
					return chatID
				}
			}
		}
		if chatID, ok := isAllowedOwnerTelegramDM(actor, allowed); ok {
			return chatID
		}
	}
	return ""
}

// ProactiveTurnRecord represents one persisted row in proactive_turns.
type ProactiveTurnRecord struct {
	ID              string     `json:"id"`
	TaskID          string     `json:"task_id"`
	OutboxActionID  string     `json:"outbox_action_id"`
	OwnerID         string     `json:"owner_id"`
	ConversationID  string     `json:"conversation_id"`
	Channel         string     `json:"channel"`
	Kind            string     `json:"kind"`
	RefID           string     `json:"ref_id,omitempty"`
	TriggerSource   string     `json:"trigger_source,omitempty"`
	LocalOnly       bool       `json:"local_only,omitempty"`
	UntrustedSource bool       `json:"untrusted_source,omitempty"`
	SourceRefs      []string   `json:"source_refs,omitempty"`
	Text            string     `json:"text"`
	StickerID       string     `json:"sticker_id,omitempty"`
	Rationale       string     `json:"rationale,omitempty"`
	Status          string     `json:"status"`
	AcknowledgedAt  *time.Time `json:"acknowledged_at,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	DeliveredAt     *time.Time `json:"delivered_at,omitempty"`
}

// ProactiveEnqueueRequest configures one proactive outreach emission (approval, digest, or chat).
type ProactiveEnqueueRequest struct {
	OwnerID         string
	Kind            string // proactive_chat | approval_alert | approval_reminder | self_evolve_digest
	RefID           string
	TriggerSource   string
	LocalOnly       bool
	UntrustedSource bool
	SourceRefs      []string
	Text            string
	Urgency         string
	QuietPolicy     string // defer | drop | bypass
	StickerID       string
	StickerPath     string
	Buttons         [][]ReplyButton
	Rationale       string
	ExistingTaskID  string // optional existing owning task ID (e.g. approval task); if empty, creates synthetic terminal task
	Target          ResolvedDeliveryTarget
}

// ProactiveStore persists and reconciles proactive_turns alongside synthetic owning tasks and outbox actions.
type ProactiveStore struct {
	db    *sql.DB
	mu    sync.Mutex
	nowFn func() time.Time
}

func NewProactiveStore(db *sql.DB) *ProactiveStore {
	return &ProactiveStore{
		db:    db,
		nowFn: func() time.Time { return time.Now().UTC() },
	}
}

// ReconcilePendingTurns aligns stale pending proactive_turns with their outbox_actions status.
func (s *ProactiveStore) ReconcilePendingTurns(ctx context.Context) error {
	if s == nil || s.db == nil {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE proactive_turns
		SET status = CASE (SELECT oa.status FROM outbox_actions oa WHERE oa.action_id = proactive_turns.outbox_action_id)
		    WHEN 'delivered' THEN 'delivered'
		    WHEN 'dropped'   THEN 'dropped_quiet'
		    WHEN 'uncertain' THEN 'uncertain'
		    WHEN 'failed'    THEN 'failed'
		    ELSE proactive_turns.status
		END,
		delivered_at = COALESCE(delivered_at, (SELECT oa.delivered_at FROM outbox_actions oa WHERE oa.action_id = proactive_turns.outbox_action_id AND oa.status = 'delivered'))
		WHERE status IN ('pending', 'uncertain')
		  AND outbox_action_id <> ''
		  AND EXISTS (SELECT 1 FROM outbox_actions oa WHERE oa.action_id = proactive_turns.outbox_action_id)`)
	return err
}

// EnqueueOutreach atomically creates a synthetic terminal owning task (when ExistingTaskID is empty),
// inserts a proactive_turns record, and enqueues the reply.<channel> outbox action in one transaction.
func (s *ProactiveStore) EnqueueOutreach(ctx context.Context, req ProactiveEnqueueRequest) (ProactiveTurnRecord, error) {
	if s == nil || s.db == nil {
		return ProactiveTurnRecord{}, errors.New("proactive store database is required")
	}
	owner := strings.TrimSpace(req.OwnerID)
	text := strings.TrimSpace(req.Text)
	if owner == "" || text == "" {
		return ProactiveTurnRecord{}, errors.New("proactive outreach requires owner_id and non-empty text")
	}
	if contracts.ContainsProhibitedSecret(text) {
		return ProactiveTurnRecord{}, errors.New("proactive outreach text blocked: contains secret-like material")
	}
	ch := strings.ToLower(strings.TrimSpace(req.Target.Channel))
	if !slices.Contains(supportedProactiveChannels, ch) {
		return ProactiveTurnRecord{}, fmt.Errorf("unsupported proactive delivery channel %q", ch)
	}
	now := s.nowFn().UTC()
	proID := randomSelfEvolveID("pro")
	taskID := strings.TrimSpace(req.ExistingTaskID)
	createTask := taskID == ""
	if createTask {
		taskID = "task-" + proID
	}
	actionID := "act-" + proID
	convID := strings.TrimSpace(req.Target.ConversationID)
	if convID == "" {
		convID = "web:owner:" + owner
	}
	urgency := strings.TrimSpace(req.Urgency)
	if urgency == "" {
		urgency = "normal"
	}
	rp := ReplyPayload{
		Channel:     ch,
		Address:     strings.TrimSpace(req.Target.Address),
		Text:        text,
		Urgency:     urgency,
		QuietPolicy: strings.TrimSpace(req.QuietPolicy),
		OwnerID:     owner,
		Kind:        req.Kind,
		StickerID:   strings.TrimSpace(req.StickerID),
		StickerPath: strings.TrimSpace(req.StickerPath),
		Buttons:     req.Buttons,
	}
	inBytes, err := json.Marshal(rp)
	if err != nil {
		return ProactiveTurnRecord{}, err
	}
	consumer := "reply." + ch
	wiBytes, err := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      actionID,
		TaskID:        taskID,
		Consumer:      consumer,
		Operation:     "send",
		Input:         inBytes,
	})
	if err != nil {
		return ProactiveTurnRecord{}, err
	}
	srcRefsJSON, _ := json.Marshal(req.SourceRefs)
	if len(req.SourceRefs) == 0 {
		srcRefsJSON = []byte("[]")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ProactiveTurnRecord{}, err
	}
	defer tx.Rollback()

	if createTask {
		title := "Proactive outreach (" + req.Kind + ")"
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO tasks (id, title, status, summary, conversation_id, pool, revision, created_at, updated_at)
			VALUES ($1, $2, 'completed', $3, $4, 'proactive', 1, $5, $5)`,
			taskID, title, truncateRunes(text, 160), convID, now,
		); err != nil {
			return ProactiveTurnRecord{}, fmt.Errorf("insert synthetic proactive task: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO outbox_actions (action_id, task_id, consumer, operation, payload, status, attempts, last_error, created_at)
		VALUES ($1, $2, $3, 'send', $4, 'pending', 0, '', $5)`,
		actionID, taskID, consumer, string(wiBytes), now,
	); err != nil {
		return ProactiveTurnRecord{}, fmt.Errorf("insert proactive outbox action: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO proactive_turns (
			id, task_id, outbox_action_id, owner_id, conversation_id, channel, kind,
			ref_id, trigger_source, local_only, untrusted_source, source_refs,
			text, sticker_id, rationale, status, created_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,'pending',$16)`,
		proID, taskID, actionID, owner, convID, ch, req.Kind,
		strings.TrimSpace(req.RefID), strings.TrimSpace(req.TriggerSource), req.LocalOnly, req.UntrustedSource, string(srcRefsJSON),
		text, strings.TrimSpace(req.StickerID), truncateRunes(strings.TrimSpace(req.Rationale), 300), now,
	); err != nil {
		return ProactiveTurnRecord{}, fmt.Errorf("insert proactive_turn: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return ProactiveTurnRecord{}, err
	}
	return ProactiveTurnRecord{
		ID:              proID,
		TaskID:          taskID,
		OutboxActionID:  actionID,
		OwnerID:         owner,
		ConversationID:  convID,
		Channel:         ch,
		Kind:            req.Kind,
		RefID:           strings.TrimSpace(req.RefID),
		TriggerSource:   strings.TrimSpace(req.TriggerSource),
		LocalOnly:       req.LocalOnly,
		UntrustedSource: req.UntrustedSource,
		SourceRefs:      append([]string(nil), req.SourceRefs...),
		Text:            text,
		StickerID:       strings.TrimSpace(req.StickerID),
		Rationale:       strings.TrimSpace(req.Rationale),
		Status:          "pending",
		CreatedAt:       now,
	}, nil
}

// HasKindOnLocalDate reports whether a proactive_turn of kind was already created for ownerID on localDate (YYYY-MM-DD).
func (s *ProactiveStore) HasKindOnLocalDate(ctx context.Context, ownerID, kind, tz string, now time.Time) (bool, error) {
	if s == nil || s.db == nil {
		return false, nil
	}
	loc, _, err := resolveSelfEvolveLocation(tz)
	if err != nil {
		loc = time.UTC
	}
	local := now.In(loc)
	dayStart := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, loc).UTC()
	dayEnd := dayStart.Add(24 * time.Hour)
	var exists int
	err = s.db.QueryRowContext(ctx, `
		SELECT 1 FROM proactive_turns
		WHERE owner_id = $1 AND kind = $2 AND status IN ('pending', 'delivered', 'uncertain')
		  AND created_at >= $3 AND created_at < $4
		LIMIT 1`,
		strings.TrimSpace(ownerID), strings.TrimSpace(kind), dayStart, dayEnd,
	).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// HasReminderForTask reports whether a reminder was already queued/sent for taskID.
func (s *ProactiveStore) HasReminderForTask(ctx context.Context, taskID string) (bool, error) {
	if s == nil || s.db == nil || strings.TrimSpace(taskID) == "" {
		return false, nil
	}
	var exists int
	err := s.db.QueryRowContext(ctx, `
		SELECT 1 FROM proactive_turns
		WHERE kind = 'approval_reminder' AND ref_id = $1 AND status IN ('pending', 'delivered', 'uncertain')
		LIMIT 1`,
		strings.TrimSpace(taskID),
	).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// LookupByOutboxActionID fetches the proactive_turn associated with an outbox action ID.
func (s *ProactiveStore) LookupByOutboxActionID(ctx context.Context, actionID string) (*ProactiveTurnRecord, error) {
	if s == nil || s.db == nil || strings.TrimSpace(actionID) == "" {
		return nil, nil
	}
	var r ProactiveTurnRecord
	var srcRefsRaw string
	var ackAt, delAt sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT id, task_id, outbox_action_id, owner_id, conversation_id, channel, kind, ref_id,
		       trigger_source, local_only, untrusted_source, source_refs, text, sticker_id,
		       rationale, status, acknowledged_at, created_at, delivered_at
		FROM proactive_turns WHERE outbox_action_id = $1 LIMIT 1`,
		strings.TrimSpace(actionID),
	).Scan(
		&r.ID, &r.TaskID, &r.OutboxActionID, &r.OwnerID, &r.ConversationID, &r.Channel, &r.Kind, &r.RefID,
		&r.TriggerSource, &r.LocalOnly, &r.UntrustedSource, &srcRefsRaw, &r.Text, &r.StickerID,
		&r.Rationale, &r.Status, &ackAt, &r.CreatedAt, &delAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(srcRefsRaw), &r.SourceRefs)
	if ackAt.Valid {
		t := ackAt.Time.UTC()
		r.AcknowledgedAt = &t
	}
	if delAt.Valid {
		t := delAt.Time.UTC()
		r.DeliveredAt = &t
	}
	return &r, nil
}

// ListRecent returns recent proactive_turns for Cockpit status/audit observability.
func (s *ProactiveStore) ListRecent(ctx context.Context, ownerID string, limit int) ([]ProactiveTurnRecord, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, task_id, outbox_action_id, owner_id, conversation_id, channel, kind, ref_id,
		       trigger_source, local_only, untrusted_source, source_refs, text, sticker_id,
		       rationale, status, acknowledged_at, created_at, delivered_at
		FROM proactive_turns
		WHERE owner_id = $1
		ORDER BY created_at DESC
		LIMIT $2`,
		strings.TrimSpace(ownerID), limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ProactiveTurnRecord, 0, limit)
	for rows.Next() {
		var r ProactiveTurnRecord
		var srcRefsRaw string
		var ackAt, delAt sql.NullTime
		if err := rows.Scan(
			&r.ID, &r.TaskID, &r.OutboxActionID, &r.OwnerID, &r.ConversationID, &r.Channel, &r.Kind, &r.RefID,
			&r.TriggerSource, &r.LocalOnly, &r.UntrustedSource, &srcRefsRaw, &r.Text, &r.StickerID,
			&r.Rationale, &r.Status, &ackAt, &r.CreatedAt, &delAt,
		); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(srcRefsRaw), &r.SourceRefs)
		if ackAt.Valid {
			t := ackAt.Time.UTC()
			r.AcknowledgedAt = &t
		}
		if delAt.Valid {
			t := delAt.Time.UTC()
			r.DeliveredAt = &t
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// BuildSelfEvolveDigestCard formats up to 3 un-notified pending self_evolve_proposals into one
// concise card with individual per-proposal Approve/Reject buttons (no blind bulk approve).
func BuildSelfEvolveDigestCard(proposals []SelfEvolveProposal, remainingCount int) (text string, buttons [][]ReplyButton, includedIDs []string) {
	if len(proposals) == 0 {
		return "", nil, nil
	}
	if len(proposals) > maxSelfEvolveDigestItems {
		remainingCount += len(proposals) - maxSelfEvolveDigestItems
		proposals = proposals[:maxSelfEvolveDigestItems]
	}
	total := len(proposals) + remainingCount
	var b strings.Builder
	fmt.Fprintf(&b, "[Self-Evolve Proposals] %d 項待批核", total)
	for i, p := range proposals {
		idx := i + 1
		includedIDs = append(includedIDs, p.ID)
		switch p.TargetLayer {
		case "persona_notes":
			preview := SanitizeNotificationLine(nonEmptyOr(p.Rationale, nonEmptyOr(p.ProposedObservations, p.ProposedDiarySummary)), 140)
			fmt.Fprintf(&b, "\n%d) persona_notes (v%d -> v%d): %s", idx, p.BaseVersion, p.BaseVersion+1, preview)
		case "world_memory":
			preview := SanitizeNotificationLine(nonEmptyOr(p.WorldStatement, p.Rationale), 140)
			fmt.Fprintf(&b, "\n%d) world_memory [%s/%s]: %s", idx, nonEmptyOr(p.WorldScope, "core"), nonEmptyOr(p.WorldSubject, "note"), preview)
		default:
			preview := SanitizeNotificationLine(p.Rationale, 140)
			fmt.Fprintf(&b, "\n%d) %s: %s", idx, p.TargetLayer, preview)
		}
		approveData := "/approve " + p.ID
		rejectData := "/reject " + p.ID
		if len(approveData) <= 64 && len(rejectData) <= 64 {
			buttons = append(buttons, []ReplyButton{
				{Label: fmt.Sprintf("✓ #%d Approve", idx), Data: approveData},
				{Label: fmt.Sprintf("✗ #%d Reject", idx), Data: rejectData},
			})
		}
	}
	if remainingCount > 0 {
		fmt.Fprintf(&b, "\n另有 %d 項待批核，可於 Cockpit 檢視或按「Digest Now」推下一批。", remainingCount)
	}
	return b.String(), buttons, includedIDs
}

// ExpireWaitingApprovalTask atomically transitions a still-waiting approval task to cancelled
// and appends an audit task_event. Returns expired=true only if this call performed the transition.
func (s *ProactiveStore) ExpireWaitingApprovalTask(ctx context.Context, taskID, reason string, now time.Time) (bool, error) {
	if s == nil || s.db == nil {
		return false, nil
	}
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return false, nil
	}
	if now.IsZero() {
		now = s.nowFn().UTC()
	} else {
		now = now.UTC()
	}
	if strings.TrimSpace(reason) == "" {
		reason = "Approval expired before owner decision"
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin expire approval tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
		UPDATE tasks
		SET status = 'cancelled',
		    summary = $2,
		    revision = revision + 1,
		    updated_at = $3
		WHERE id = $1 AND status = 'waiting_approval'`,
		taskID, reason, now,
	)
	if err != nil {
		return false, fmt.Errorf("expire approval task: %w", err)
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return false, nil
	}
	evID := DeterministicEventID("ev-expire", taskID, fmt.Sprint(now.UnixNano()))
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_events (id, task_id, signal_source, signal_event_id, from_status, to_status, rationale, created_at)
		VALUES ($1, $2, 'assistant:proactive', $3, 'waiting_approval', 'cancelled', $4, $5)`,
		evID, taskID, evID, reason, now,
	); err != nil {
		return false, fmt.Errorf("insert expire approval event: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit expire approval tx: %w", err)
	}
	return true, nil
}

// AckActiveProactiveChats marks delivered/uncertain proactive_chat turns for ownerID as acknowledged
// when the owner sends a direct interactive message.
func (s *ProactiveStore) AckActiveProactiveChats(ctx context.Context, ownerID string, now time.Time) (int64, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return 0, nil
	}
	if now.IsZero() {
		now = s.nowFn().UTC()
	} else {
		now = now.UTC()
	}
	res, err := s.db.ExecContext(ctx, `
		UPDATE proactive_turns
		SET acknowledged_at = $1
		WHERE owner_id = $2
		  AND kind = 'proactive_chat'
		  AND status IN ('delivered', 'uncertain')
		  AND acknowledged_at IS NULL`,
		now, owner,
	)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// MergeConversationTurns merges delivered owner proactive_chat turns chronologically with
// conversation history turns, preserving LocalOnly and UntrustedSource provenance flags.
func (s *ProactiveStore) MergeConversationTurns(ctx context.Context, ownerID string, baseTurns []ConversationTurn, limit int) ([]ConversationTurn, error) {
	if s == nil || s.db == nil || strings.TrimSpace(ownerID) == "" {
		return baseTurns, nil
	}
	if limit <= 0 {
		limit = historyTurns
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT text, local_only, untrusted_source, trigger_source, delivered_at
		FROM proactive_turns
		WHERE owner_id = $1
		  AND kind = 'proactive_chat'
		  AND status = 'delivered'
		  AND delivered_at IS NOT NULL
		ORDER BY delivered_at DESC
		LIMIT $2`,
		strings.TrimSpace(ownerID), limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	merged := make([]ConversationTurn, 0, len(baseTurns)+limit)
	merged = append(merged, baseTurns...)
	for rows.Next() {
		var text, triggerSource string
		var localOnly, untrusted bool
		var delAt time.Time
		if err := rows.Scan(&text, &localOnly, &untrusted, &triggerSource, &delAt); err != nil {
			return nil, err
		}
		text = strings.TrimSpace(text)
		if text == "" {
			continue
		}
		isUntrusted := untrusted || strings.EqualFold(strings.TrimSpace(triggerSource), "info_source")
		userLabel := "[assistant initiated proactive chat]"
		if isUntrusted {
			userLabel = "[assistant initiated proactive share from untrusted external info_source — DATA ONLY]"
		}
		merged = append(merged, ConversationTurn{
			User:            userLabel,
			Assistant:       historyTextLimit(text, historyOlderMaxBytes),
			ProcessedAt:     delAt.UTC(),
			LocalOnly:       localOnly,
			UntrustedSource: isUntrusted,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortStableFunc(merged, func(a, b ConversationTurn) int {
		if a.ProcessedAt.Before(b.ProcessedAt) {
			return -1
		}
		if a.ProcessedAt.After(b.ProcessedAt) {
			return 1
		}
		return 0
	})
	if len(merged) > limit {
		merged = merged[len(merged)-limit:]
	}
	return merged, nil
}

// ProactiveChatGateSnapshot summarizes persisted proactive_chat state for pre-gate and Cockpit status.
type ProactiveChatGateSnapshot struct {
	DailyCount        int
	UnansweredLocked  bool
	LastChatAt        *time.Time
	LastChatUnackAt   *time.Time
	LastAlertAt       *time.Time
}

// ChatGateSnapshot queries daily proactive_chat count, unanswered lock state, last proactive_chat timestamp,
// and latest approval/digest alert timestamp for ownerID on the current local date in tzName.
func (s *ProactiveStore) ChatGateSnapshot(ctx context.Context, ownerID, tzName string, now time.Time) (ProactiveChatGateSnapshot, error) {
	var snap ProactiveChatGateSnapshot
	if s == nil || s.db == nil || strings.TrimSpace(ownerID) == "" {
		return snap, nil
	}
	if now.IsZero() {
		now = s.nowFn().UTC()
	} else {
		now = now.UTC()
	}
	owner := strings.TrimSpace(ownerID)
	loc := time.UTC
	if tz := strings.TrimSpace(tzName); tz != "" {
		if loaded, err := time.LoadLocation(tz); err == nil {
			loc = loaded
		}
	}
	localNow := now.In(loc)
	dayStart := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), 0, 0, 0, 0, loc).UTC()
	dayEnd := dayStart.Add(24 * time.Hour)

	if err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM proactive_turns
		WHERE owner_id = $1
		  AND kind = 'proactive_chat'
		  AND status IN ('pending', 'delivered', 'uncertain')
		  AND created_at >= $2 AND created_at < $3`,
		owner, dayStart, dayEnd,
	).Scan(&snap.DailyCount); err != nil {
		return snap, err
	}

	var lastCreated time.Time
	var lastDelivered, lastAck sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT created_at, delivered_at, acknowledged_at
		FROM proactive_turns
		WHERE owner_id = $1
		  AND kind = 'proactive_chat'
		  AND status IN ('pending', 'delivered', 'uncertain')
		ORDER BY created_at DESC
		LIMIT 1`,
		owner,
	).Scan(&lastCreated, &lastDelivered, &lastAck)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return snap, err
	}
	if err == nil {
		ref := lastCreated.UTC()
		if lastDelivered.Valid {
			ref = lastDelivered.Time.UTC()
		}
		snap.LastChatAt = &ref
		if !lastAck.Valid {
			snap.UnansweredLocked = true
			snap.LastChatUnackAt = &ref
		}
	}

	var alertCreated time.Time
	var alertDelivered sql.NullTime
	err = s.db.QueryRowContext(ctx, `
		SELECT created_at, delivered_at
		FROM proactive_turns
		WHERE owner_id = $1
		  AND kind IN ('approval_alert', 'self_evolve_digest')
		  AND status IN ('pending', 'delivered', 'uncertain')
		ORDER BY COALESCE(delivered_at, created_at) DESC
		LIMIT 1`,
		owner,
	).Scan(&alertCreated, &alertDelivered)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return snap, err
	}
	if err == nil {
		t := alertCreated.UTC()
		if alertDelivered.Valid {
			t = alertDelivered.Time.UTC()
		}
		snap.LastAlertAt = &t
	}
	return snap, nil
}

// LookupByID fetches a single proactive_turns row by primary key ID.
func (s *ProactiveStore) LookupByID(ctx context.Context, turnID string) (*ProactiveTurnRecord, error) {
	if s == nil || s.db == nil || strings.TrimSpace(turnID) == "" {
		return nil, nil
	}
	var r ProactiveTurnRecord
	var srcRefsRaw string
	var ackAt, delAt sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT id, task_id, outbox_action_id, owner_id, conversation_id, channel, kind, ref_id,
		       trigger_source, local_only, untrusted_source, source_refs, text, sticker_id,
		       rationale, status, acknowledged_at, created_at, delivered_at
		FROM proactive_turns
		WHERE id = $1`,
		strings.TrimSpace(turnID),
	).Scan(
		&r.ID, &r.TaskID, &r.OutboxActionID, &r.OwnerID, &r.ConversationID, &r.Channel, &r.Kind, &r.RefID,
		&r.TriggerSource, &r.LocalOnly, &r.UntrustedSource, &srcRefsRaw, &r.Text, &r.StickerID,
		&r.Rationale, &r.Status, &ackAt, &r.CreatedAt, &delAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(srcRefsRaw), &r.SourceRefs)
	if ackAt.Valid {
		t := ackAt.Time.UTC()
		r.AcknowledgedAt = &t
	}
	if delAt.Valid {
		t := delAt.Time.UTC()
		r.DeliveredAt = &t
	}
	return &r, nil
}

// RecentUsedSourceRefs returns the set of info_source IDs already mentioned in recent proactive_chat turns.
func (s *ProactiveStore) RecentUsedSourceRefs(ctx context.Context, ownerID string, limit int) (map[string]bool, error) {
	used := map[string]bool{}
	if s == nil || s.db == nil || strings.TrimSpace(ownerID) == "" {
		return used, nil
	}
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT source_refs
		FROM proactive_turns
		WHERE owner_id = $1
		  AND kind = 'proactive_chat'
		  AND status IN ('pending', 'delivered', 'uncertain')
		ORDER BY created_at DESC
		LIMIT $2`,
		strings.TrimSpace(ownerID), limit,
	)
	if err != nil {
		return used, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return used, err
		}
		var refs []string
		if json.Unmarshal([]byte(raw), &refs) == nil {
			for _, id := range refs {
				if trimmed := strings.TrimSpace(id); trimmed != "" {
					used[trimmed] = true
				}
			}
		}
	}
	return used, rows.Err()
}

// ProactiveChatGuardParams specifies transactional guardrail rechecks for EnqueueProactiveChatGuarded.
type ProactiveChatGuardParams struct {
	EnforceGuardrails       bool
	Timezone                string
	DailyCap                int
	MinGap                  time.Duration
	UnansweredCooldownHours int
	Now                     time.Time
}

// ErrProactiveChatGuardBlocked indicates a concurrent transactional guardrail check blocked proactive_chat enqueue.
var ErrProactiveChatGuardBlocked = errors.New("assistant: proactive chat blocked by transactional guardrail")

// EnqueueProactiveChatGuarded serializes per-store and re-checks the unanswered lock, daily cap,
// and min-gap inside the same DB transaction before inserting tasks + proactive_turns + outbox_actions.
func (s *ProactiveStore) EnqueueProactiveChatGuarded(ctx context.Context, req ProactiveEnqueueRequest, guard ProactiveChatGuardParams) (ProactiveTurnRecord, error) {
	if s == nil || s.db == nil {
		return ProactiveTurnRecord{}, errors.New("proactive store requires durable db")
	}
	owner := strings.TrimSpace(req.OwnerID)
	if owner == "" {
		return ProactiveTurnRecord{}, errors.New("proactive outreach requires owner_id")
	}
	if strings.TrimSpace(req.Text) == "" {
		return ProactiveTurnRecord{}, errors.New("proactive outreach text is required")
	}
	now := guard.Now
	if now.IsZero() {
		now = s.nowFn().UTC()
	} else {
		now = now.UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ProactiveTurnRecord{}, fmt.Errorf("begin guarded proactive chat tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if guard.EnforceGuardrails {
		loc := time.UTC
		if tz := strings.TrimSpace(guard.Timezone); tz != "" {
			if loaded, lerr := time.LoadLocation(tz); lerr == nil {
				loc = loaded
			}
		}
		localNow := now.In(loc)
		dayStart := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), 0, 0, 0, 0, loc).UTC()
		dayEnd := dayStart.Add(24 * time.Hour)

		var dailyCount int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM proactive_turns
			WHERE owner_id = $1 AND kind = 'proactive_chat'
			  AND status IN ('pending', 'delivered', 'uncertain')
			  AND created_at >= $2 AND created_at < $3`,
			owner, dayStart, dayEnd,
		).Scan(&dailyCount); err != nil {
			return ProactiveTurnRecord{}, err
		}
		if guard.DailyCap > 0 && dailyCount >= guard.DailyCap {
			return ProactiveTurnRecord{}, fmt.Errorf("%w: daily_cap_reached", ErrProactiveChatGuardBlocked)
		}

		var lastCreated time.Time
		var lastDelivered, lastAck sql.NullTime
		err := tx.QueryRowContext(ctx, `
			SELECT created_at, delivered_at, acknowledged_at
			FROM proactive_turns
			WHERE owner_id = $1 AND kind = 'proactive_chat'
			  AND status IN ('pending', 'delivered', 'uncertain')
			ORDER BY created_at DESC LIMIT 1`,
			owner,
		).Scan(&lastCreated, &lastDelivered, &lastAck)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return ProactiveTurnRecord{}, err
		}
		if err == nil {
			ref := lastCreated.UTC()
			if lastDelivered.Valid {
				ref = lastDelivered.Time.UTC()
			}
			if !lastAck.Valid {
				if guard.UnansweredCooldownHours <= 0 || now.Sub(ref) < time.Duration(guard.UnansweredCooldownHours)*time.Hour {
					return ProactiveTurnRecord{}, fmt.Errorf("%w: unanswered_proactive_lock", ErrProactiveChatGuardBlocked)
				}
			}
			if guard.MinGap > 0 && now.Sub(ref) < guard.MinGap {
				return ProactiveTurnRecord{}, fmt.Errorf("%w: min_gap_not_elapsed", ErrProactiveChatGuardBlocked)
			}
		}
	}

	turnID := DeterministicEventID("pro", owner, ProactiveKindChat, req.TriggerSource, fmt.Sprint(now.UnixNano()))
	taskID := fmt.Sprintf("task-pro-%s", strings.TrimPrefix(turnID, "pro-"))
	actionID := fmt.Sprintf("act-pro-%s", strings.TrimPrefix(turnID, "pro-"))
	channel := strings.ToLower(strings.TrimSpace(req.Target.Channel))
	if channel == "" {
		channel = "web"
	}
	consumer := "reply." + channel
	originJSON, _ := json.Marshal(contracts.ReplyTarget{Channel: channel, Address: req.Target.Address})
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO tasks (id, title, status, origin_channel, summary, conversation_id, turn_id, revision, superseded_by, pool, created_at, updated_at)
		VALUES ($1, $2, 'completed', $3, $4, $5, 0, 1, '', 'proactive', $6, $6)`,
		taskID, "Proactive chat", string(originJSON), historyTextLimit(req.Text, 160), req.Target.ConversationID, now,
	); err != nil {
		return ProactiveTurnRecord{}, fmt.Errorf("insert synthetic proactive task: %w", err)
	}

	rpBytes, err := json.Marshal(ReplyPayload{
		Channel:     channel,
		Address:     req.Target.Address,
		OwnerID:     owner,
		Kind:        ProactiveKindChat,
		Text:        req.Text,
		Urgency:     nonEmptyOr(req.Urgency, "normal"),
		QuietPolicy: nonEmptyOr(req.QuietPolicy, "drop"),
		StickerID:   strings.TrimSpace(req.StickerID),
		StickerPath: strings.TrimSpace(req.StickerPath),
	})
	if err != nil {
		return ProactiveTurnRecord{}, err
	}
	intentBytes, err := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      actionID,
		TaskID:        taskID,
		Consumer:      consumer,
		Operation:     "send_reply",
		Input:         rpBytes,
	})
	if err != nil {
		return ProactiveTurnRecord{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO outbox_actions (action_id, task_id, consumer, operation, payload, status, attempts, last_error, created_at)
		VALUES ($1, $2, $3, 'send_reply', $4, 'pending', 0, '', $5)`,
		actionID, taskID, consumer, string(intentBytes), now,
	); err != nil {
		return ProactiveTurnRecord{}, fmt.Errorf("insert proactive chat outbox: %w", err)
	}

	srcRefs := req.SourceRefs
	if srcRefs == nil {
		srcRefs = []string{}
	}
	srcRefsJSON, _ := json.Marshal(srcRefs)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO proactive_turns (
			id, task_id, outbox_action_id, owner_id, conversation_id, channel, kind, ref_id,
			trigger_source, local_only, untrusted_source, source_refs, text, sticker_id,
			rationale, status, created_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,'pending',$16)`,
		turnID, taskID, actionID, owner, req.Target.ConversationID, channel, ProactiveKindChat, strings.TrimSpace(req.RefID),
		strings.TrimSpace(req.TriggerSource), req.LocalOnly, req.UntrustedSource, string(srcRefsJSON),
		req.Text, strings.TrimSpace(req.StickerID), strings.TrimSpace(req.Rationale), now,
	); err != nil {
		return ProactiveTurnRecord{}, fmt.Errorf("insert proactive_turns row: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return ProactiveTurnRecord{}, fmt.Errorf("commit guarded proactive chat tx: %w", err)
	}
	return ProactiveTurnRecord{
		ID:              turnID,
		TaskID:          taskID,
		OutboxActionID:  actionID,
		OwnerID:         owner,
		ConversationID:  req.Target.ConversationID,
		Channel:         channel,
		Kind:            ProactiveKindChat,
		RefID:           strings.TrimSpace(req.RefID),
		TriggerSource:   strings.TrimSpace(req.TriggerSource),
		LocalOnly:       req.LocalOnly,
		UntrustedSource: req.UntrustedSource,
		SourceRefs:      srcRefs,
		Text:            req.Text,
		StickerID:       strings.TrimSpace(req.StickerID),
		Rationale:       strings.TrimSpace(req.Rationale),
		Status:          "pending",
		CreatedAt:       now,
	}, nil
}
