package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// PersonaDreamDigestConfig configures nightly M5 persona evolution diff digests.
// Digests report evolved M5 snapshot traits (aspect=persona) and NEVER auto-edit base.md.
type PersonaDreamDigestConfig struct {
	Enabled        bool   `json:"enabled,omitempty"`
	OwnerID        string `json:"owner_id,omitempty"`
	TelegramChatID string `json:"telegram_chat_id,omitempty"`
	StateDir       string `json:"-"`
}

// PersonaDigestResult summarizes a generated persona evolution diff digest.
type PersonaDigestResult struct {
	FromVersion int64
	ToVersion   int64
	Text        string
	Task        *contracts.Task
	Outbox      *contracts.OutboxAction
}

// RunPersonaDreamDigest inspects M5 snapshot digests and active persona-aspect slots,
// returning a deterministic (owner, to_version)-keyed task and Telegram WorkIntent outbox
// action so the caller commits task + outbox atomically inside CompleteLeasedSignal.
// Previously published (owner, to_version) digests are deduplicated via store.GetTask.
func RunPersonaDreamDigest(
	ctx context.Context,
	store PriorityQueueStore,
	ss SnapshotStore,
	cfg PersonaDreamDigestConfig,
	now time.Time,
) (*PersonaDigestResult, bool, error) {
	owner := strings.TrimSpace(cfg.OwnerID)
	chatID := strings.TrimSpace(cfg.TelegramChatID)
	if ss == nil || !cfg.Enabled || owner == "" || chatID == "" {
		return nil, false, nil
	}

	id := contracts.Identity{OwnerID: owner, DeviceID: "@dream"}
	digests, err := ss.ListDigests(ctx, contracts.DigestQuery{Identity: id, AfterVersion: 0})
	if err != nil {
		return nil, false, fmt.Errorf("list snapshot digests: %w", err)
	}
	if len(digests.Digests) == 0 {
		return nil, false, nil
	}

	// Fail closed on snapshot read error rather than dropping persona changes silently.
	snap, err := ss.ReadSnapshot(ctx, contracts.SnapshotQuery{
		Identity: id,
		Aspect:   contracts.AspectID("persona"),
		Purpose:  "dream_digest",
	})
	if err != nil {
		return nil, false, fmt.Errorf("read persona snapshot: %w", err)
	}
	personaSlotIDs := make(map[string]contracts.SnapshotSlot, len(snap.Slots))
	for _, slot := range snap.Slots {
		personaSlotIDs[slot.SlotID] = slot
	}

	var fromV, toV int64
	var changeLines []string
	for _, d := range digests.Digests {
		if d.ToVersion > toV {
			toV = d.ToVersion
		}
		if fromV == 0 || d.FromVersion < fromV {
			fromV = d.FromVersion
		}
		for _, ch := range d.Changes {
			if slot, ok := personaSlotIDs[ch.SlotID]; ok {
				changeLines = append(changeLines, fmt.Sprintf("- [%s] %s = %s (%s)", ch.Change, slot.Key, slot.ValueCode, slot.State))
			} else if strings.Contains(strings.ToLower(ch.SlotID), "persona") {
				changeLines = append(changeLines, fmt.Sprintf("- [%s] %s", ch.Change, ch.SlotID))
			}
		}
	}
	if toV <= 0 || len(changeLines) == 0 {
		return nil, false, nil
	}

	// Deterministic unique key per (owner, to_version): guarantees at-most-once delivery even
	// under concurrent cron runs or worker retries because tasks(id) is committed atomically
	// with outbox_actions inside CompleteLeasedSignal.
	taskID := fmt.Sprintf("task-persona-digest-%s-v%d", owner, toV)
	actionID := fmt.Sprintf("act-persona-digest-%s-v%d", owner, toV)
	if store != nil {
		if _, gerr := store.GetTask(ctx, taskID); gerr == nil {
			return nil, false, nil
		} else if !errors.Is(gerr, ErrNotFound) {
			return nil, false, fmt.Errorf("check existing persona digest task %s: %w", taskID, gerr)
		}
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Persona Evolution Digest (v%d -> v%d)\n", fromV, toV)
	for i, line := range changeLines {
		if i >= 12 {
			fmt.Fprintf(&b, "...and %d more change(s)\n", len(changeLines)-12)
			break
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	b.WriteString("Base persona (base.md) unchanged. Review / Pin / Reject / Rollback in Companion Web Portal (http://127.0.0.1:18090).")

	text := strings.TrimSpace(b.String())
	inputBytes, err := json.Marshal(ReplyPayload{
		Channel: "telegram",
		Address: chatID,
		Text:    text,
		Urgency: "low",
	})
	if err != nil {
		return nil, false, err
	}
	intentBytes, err := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      actionID,
		TaskID:        taskID,
		Consumer:      "reply.telegram",
		Operation:     "send",
		Input:         inputBytes,
	})
	if err != nil {
		return nil, false, err
	}

	task := &contracts.Task{
		ID:        taskID,
		Title:     fmt.Sprintf("Persona evolution digest v%d->v%d", fromV, toV),
		Status:    contracts.TaskCompleted,
		Summary:   text,
		Revision:  1,
		CreatedAt: now,
		UpdatedAt: now,
	}
	outbox := &contracts.OutboxAction{
		ActionID:  actionID,
		TaskID:    taskID,
		Consumer:  "reply.telegram",
		Operation: "send",
		Payload:   intentBytes,
		Status:    contracts.OutboxPending,
		CreatedAt: now,
	}
	return &PersonaDigestResult{
		FromVersion: fromV,
		ToVersion:   toV,
		Text:        text,
		Task:        task,
		Outbox:      outbox,
	}, true, nil
}
