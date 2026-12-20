package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/dagu"
	ghpub "github.com/phillui-37/personal-mesh/adapters/consumers/github"
	"github.com/phillui-37/personal-mesh/adapters/consumers/reply"
	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type registeredReplyConsumers struct {
	telegram *reply.Consumer
	all      []*reply.Consumer
}

type proactiveRuntimeDeps struct {
	ownerID        string
	sqlDB          *sql.DB
	store          assistant.Store
	proactiveStore *assistant.ProactiveStore
	telegramRefs   *assistant.TelegramMessageRefStore
	seStore        *assistant.SelfEvolveStore
	chatEngine     *assistant.ProactiveChatEngine
	webReplyFeed   *assistant.WebReplyFeed
	tgConsumer     *reply.Consumer
	tgPollerCfg    assistant.TelegramPollerConfig
	personaDigest  assistant.PersonaDreamDigestConfig
	getProactive   func() assistant.ProactiveConfig
	getQuietHours  func() reply.QuietHours
	logger         *slog.Logger
}

func (d *proactiveRuntimeDeps) targetConfig() assistant.ProactiveTargetConfig {
	pCfg := assistant.ProactiveConfig{}
	if d.getProactive != nil {
		pCfg = d.getProactive()
	}
	return assistant.ProactiveTargetConfig{
		OwnerID:                     d.ownerID,
		ChannelOrder:                pCfg.ChannelOrder,
		TelegramEnabled:             d.tgConsumer != nil && len(d.tgPollerCfg.AllowedUserIDs) > 0,
		TelegramAccountID:           d.tgPollerCfg.AccountID,
		TelegramAllowedUserIDs:      d.tgPollerCfg.AllowedUserIDs,
		ExplicitTelegramChatID:      pCfg.TelegramChatID,
		PersonaDigestTelegramChatID: d.personaDigest.TelegramChatID,
	}
}

func (d *proactiveRuntimeDeps) resolveTarget(ctx context.Context) (assistant.ResolvedDeliveryTarget, error) {
	return assistant.ResolveOwnerProactiveTarget(ctx, d.sqlDB, d.targetConfig())
}

func (d *proactiveRuntimeDeps) cleanApprovalMarkup(ctx context.Context, refID string) {
	if d == nil || d.tgConsumer == nil || d.telegramRefs == nil {
		return
	}
	refs, err := d.telegramRefs.ListByRefID(ctx, refID)
	if err != nil {
		if d.logger != nil {
			d.logger.Warn("lookup telegram refs for approval markup cleanup failed", "ref_id", refID, "error", err.Error())
		}
		return
	}
	for _, ref := range refs {
		if ref.Direction != "outbound" {
			continue
		}
		// Never strip buttons from a multi-item digest card when a single proposal is decided;
		// single-item approval cards (approval_alert / approval_reminder) are cleaned cleanly.
		if ref.Kind != assistant.ProactiveKindApprovalAlert && ref.Kind != assistant.ProactiveKindApprovalReminder {
			continue
		}
		if err := d.tgConsumer.EditMessageReplyMarkup(ctx, strconv.FormatInt(ref.ChatID, 10), ref.MessageID, nil); err != nil && d.logger != nil {
			d.logger.Debug("telegram editMessageReplyMarkup best-effort failed", "chat_id", ref.ChatID, "message_id", ref.MessageID, "error", err.Error())
		}
	}
}

func githubCredentialIdentity(token string) string {
	tok := strings.TrimSpace(token)
	if tok == "" {
		return ""
	}
	sum := sha256.Sum256([]byte("github-token-id:" + tok))
	return "ghacct:" + hex.EncodeToString(sum[:8])
}

func matchRepoAllowlist(repo string, allowed []string) bool {
	target := strings.ToLower(strings.TrimSpace(repo))
	parts := strings.Split(target, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return false
	}
	for _, entry := range allowed {
		e := strings.ToLower(strings.TrimSpace(entry))
		if e == "" || e == "*" {
			continue
		}
		if e == target {
			return true
		}
		if strings.HasSuffix(e, "/*") && strings.TrimSuffix(e, "/*") == parts[0] {
			return true
		}
	}
	return false
}

type bindingRevalidatorPolicy struct {
	dispatchAllowed func(string) bool
	repoAllowed     func(string) bool
	currentAccount  func() string
}

// Keep the bootstrap revision only until this GitHub account/action has an
// owner policy. A new preview must be bound to the same policy we execute under.
func githubApprovalRevision(ctx context.Context, store assistant.Store, account, action string) (string, error) {
	if account == "" {
		return "v1", nil
	}
	registry, ok := store.(assistant.PrivilegeStore)
	if !ok {
		return "", errors.New("GitHub privilege store unavailable")
	}
	p, err := registry.GetPrivilege(ctx, account, action)
	if err != nil {
		return "", err
	}
	if p.PolicyRevision == "0" {
		return "v1", nil
	}
	if p.Domain != contracts.DomainOps || (p.Level != contracts.PrivilegeL2 && p.Level != contracts.PrivilegeL3) {
		return "", errors.New("current policy does not permit this GitHub write")
	}
	return p.PolicyRevision, nil
}

func githubIssueDispatchPolicy(ctx context.Context, store assistant.Store, account string) (contracts.PrivilegeLevel, string, bool, error) {
	if account == "" {
		return "", "v1", false, nil
	}
	registry, ok := store.(assistant.PrivilegeStore)
	if !ok {
		return "", "", false, errors.New("GitHub privilege store unavailable")
	}
	p, err := registry.GetPrivilege(ctx, account, "dispatch_github_issue")
	if err != nil {
		return "", "", false, err
	}
	if p.PolicyRevision == "0" {
		return "", "v1", false, nil
	}
	if p.Domain != contracts.DomainOps {
		return p.Level, p.PolicyRevision, true, errors.New("current policy does not permit this GitHub dispatch")
	}
	return p.Level, p.PolicyRevision, true, nil
}

func configuredGitHubCapabilities(currentAccount func() string, publisherEnabled, daguEnabled bool) func() []assistant.CapabilityPrivilege {
	return func() []assistant.CapabilityPrivilege {
		if currentAccount == nil {
			return nil
		}
		account := strings.TrimSpace(currentAccount())
		if account == "" {
			return nil
		}
		var out []assistant.CapabilityPrivilege
		if daguEnabled || publisherEnabled {
			level := contracts.PrivilegeL2
			if daguEnabled {
				level = contracts.PrivilegeL3
			}
			out = append(out, assistant.CapabilityPrivilege{
				Account:        account,
				Action:         "dispatch_github_issue",
				Domain:         contracts.DomainOps,
				Level:          level,
				PolicyRevision: "0",
				UpdatedBy:      "system",
			})
		}
		if publisherEnabled {
			for _, action := range []string{"create_issue", "post_comment", "apply_label", "close_issue", "merge_pr", "update_issue_status"} {
				out = append(out, assistant.CapabilityPrivilege{
					Account:        account,
					Action:         action,
					Domain:         contracts.DomainOps,
					Level:          contracts.PrivilegeL2,
					PolicyRevision: "0",
					UpdatedBy:      "system",
				})
			}
		}
		return out
	}
}

func daguIssueDispatchConsumerPolicy(currentAccount func() string) assistant.ConsumerPolicy {
	return assistant.ConsumerPolicy{
		ResolvePolicy: func(ctx context.Context, action contracts.OutboxAction, intent contracts.WorkIntent) (string, string, bool, bool) {
			isIssueWorkflow := extractDaguDAGName(action.Payload) == "github-issue-fix" ||
				(intent.ApprovalBinding != nil && strings.EqualFold(strings.TrimSpace(intent.ApprovalBinding.Action), "dispatch_github_issue"))
			if !isIssueWorkflow {
				return "", "", false, false
			}
			acct := ""
			if currentAccount != nil {
				acct = strings.TrimSpace(currentAccount())
			}
			if acct == "" && intent.ApprovalBinding != nil {
				acct = strings.TrimSpace(intent.ApprovalBinding.Account)
			}
			if acct == "" {
				return "", "", false, false
			}
			return acct, "dispatch_github_issue", true, true
		},
	}
}

func buildProactiveBindingRevalidator(store assistant.Store, policy bindingRevalidatorPolicy) func(ctx context.Context, action contracts.OutboxAction, intent contracts.WorkIntent, now time.Time) error {
	return func(ctx context.Context, action contracts.OutboxAction, intent contracts.WorkIntent, now time.Time) error {
		if now.IsZero() {
			now = time.Now().UTC()
		}
		if intent.ApprovalBinding == nil || (action.Consumer != ghpub.ConsumerName && action.Consumer != dagu.ConsumerName) {
			return nil
		}
		binding := intent.ApprovalBinding
		if err := assistant.ValidateApprovalBindingAt(binding, binding.TaskRevision, now); err != nil {
			return fmt.Errorf("approval binding invalid at dispatch: %w", err)
		}
		if action.Consumer == ghpub.ConsumerName {
			// This consumer executes the nested input binding. Validate what
			// will actually be sent, not just the outbox envelope.
			var input contracts.ApprovalBinding
			if json.Unmarshal(intent.Input, &input) != nil || input.Action != action.Operation ||
				assistant.VerifyApprovalBindingMatchAt(binding, &input, binding.TaskRevision, now) != nil {
				return errors.New("GitHub work input differs from approval")
			}
		}
		if action.Consumer == dagu.ConsumerName {
			if !assistant.ApprovedInputMatches(*binding, intent.Input) {
				return errors.New("Dagu work input differs from approval")
			}
		}
		if store != nil && strings.TrimSpace(action.TaskID) != "" {
			task, err := store.GetTask(ctx, action.TaskID)
			if err != nil {
				if errors.Is(err, assistant.ErrNotFound) {
					return fmt.Errorf("owning approval task %s no longer exists", action.TaskID)
				}
				return err
			}
			if task.Status == contracts.TaskCancelled || task.Status == contracts.TaskFailed {
				return fmt.Errorf("owning approval task %s is %s", task.ID, task.Status)
			}
			if task.ApprovalBinding == nil {
				return fmt.Errorf("owning approval task %s has no stored approval_binding", task.ID)
			}
			if err := assistant.VerifyApprovalBindingMatchAt(task.ApprovalBinding, binding, task.ApprovalBinding.TaskRevision, now); err != nil {
				return fmt.Errorf("stored approval binding mismatch at dispatch: %w", err)
			}
			binding = task.ApprovalBinding
		}
		if strings.EqualFold(strings.TrimSpace(binding.Action), "dispatch_github_issue") {
			if policy.dispatchAllowed != nil && !policy.dispatchAllowed(binding.Repo) {
				return fmt.Errorf("repository %q is no longer allowed for dispatch", binding.Repo)
			}
		} else if policy.repoAllowed != nil && !policy.repoAllowed(binding.Repo) {
			return fmt.Errorf("repository %q is no longer allowlisted", binding.Repo)
		}
		if wantAcct := strings.TrimSpace(binding.Account); wantAcct != "" {
			activeAcct := ""
			if policy.currentAccount != nil {
				activeAcct = strings.TrimSpace(policy.currentAccount())
			}
			if activeAcct == "" {
				return fmt.Errorf("approval_binding.account %q cannot be verified because active account identity is unavailable", wantAcct)
			}
			if !strings.EqualFold(wantAcct, activeAcct) {
				return fmt.Errorf("approval_binding.account mismatch: approved %q, active %q", wantAcct, activeAcct)
			}
			revision, err := githubApprovalRevision(ctx, store, activeAcct, binding.Action)
			if err != nil {
				return err
			}
			if binding.PolicyRevision != revision {
				return errors.New("approval_binding.policy_revision changed since approval")
			}
		}
		return nil
	}
}

func wireDispatcherReplyTracking(
	dispatcher *assistant.Dispatcher,
	telegramRefs *assistant.TelegramMessageRefStore,
	proactiveStore *assistant.ProactiveStore,
	logger *slog.Logger,
) {
	if dispatcher == nil || telegramRefs == nil {
		return
	}
	dispatcher.OnReplyDelivered = func(ctx context.Context, action contracts.OutboxAction, res *contracts.ConsumerResult, deliveredAt time.Time) {
		if action.Consumer != reply.TelegramConsumerName || res == nil {
			return
		}
		var intent contracts.WorkIntent
		if err := json.Unmarshal(action.Payload, &intent); err != nil {
			return
		}
		var rp assistant.ReplyPayload
		if err := json.Unmarshal(intent.Input, &rp); err != nil {
			return
		}
		chatID, err := strconv.ParseInt(strings.TrimSpace(rp.Address), 10, 64)
		if err != nil || chatID == 0 {
			return
		}
		msgIDs := res.ExternalMessageIDs
		if len(msgIDs) == 0 && strings.TrimSpace(res.ExternalMessageID) != "" {
			msgIDs = []string{strings.TrimSpace(res.ExternalMessageID)}
		}
		if len(msgIDs) == 0 {
			return
		}
		kind := strings.TrimSpace(rp.Kind)
		if kind == "" {
			kind = "chat"
		}
		refID := strings.TrimSpace(action.TaskID)
		ownerID := strings.TrimSpace(rp.OwnerID)
		localOnly := false
		snippet := strings.TrimSpace(rp.Text)

		if proactiveStore != nil {
			if turn, err := proactiveStore.LookupByOutboxActionID(ctx, action.ActionID); err == nil && turn != nil {
				if turn.Kind != "" {
					kind = turn.Kind
				}
				if turn.Kind == assistant.ProactiveKindChat {
					refID = turn.ID
				} else if turn.RefID != "" {
					refID = turn.RefID
				}
				if ownerID == "" {
					ownerID = turn.OwnerID
				}
				localOnly = turn.LocalOnly
				if snippet == "" {
					snippet = turn.Text
				}
			}
		}
		for _, rawID := range msgIDs {
			msgID, err := strconv.ParseInt(strings.TrimSpace(rawID), 10, 64)
			if err != nil || msgID <= 0 {
				continue
			}
			if err := telegramRefs.Record(ctx, assistant.TelegramMessageRef{
				ChatID:    chatID,
				MessageID: msgID,
				OwnerID:   ownerID,
				Direction: "outbound",
				Kind:      kind,
				RefID:     refID,
				Snippet:   snippet,
				LocalOnly: localOnly,
				CreatedAt: deliveredAt,
			}); err != nil && logger != nil {
				logger.Warn("record outbound telegram message ref failed", "chat_id", chatID, "message_id", msgID, "error", err.Error())
			}
		}
	}
}

func (d *proactiveRuntimeDeps) dispatchSelfEvolveDigest(ctx context.Context, triggerSource string, now time.Time) (assistant.ProactiveDigestResult, error) {
	if d == nil || d.seStore == nil || d.proactiveStore == nil || strings.TrimSpace(d.ownerID) == "" {
		return assistant.ProactiveDigestResult{
			Dispatched: false,
			Message:    "Proactive self-evolve digest is not configured.",
		}, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	proposals, total, err := d.seStore.ListUnnotifiedPendingProposals(ctx, d.ownerID, 3)
	if err != nil {
		return assistant.ProactiveDigestResult{}, fmt.Errorf("list unnotified self-evolve proposals: %w", err)
	}
	if len(proposals) == 0 {
		return assistant.ProactiveDigestResult{
			Dispatched: false,
			Message:    "No un-notified pending self-evolve proposals.",
		}, nil
	}
	remaining := total - len(proposals)
	if remaining < 0 {
		remaining = 0
	}
	text, buttons, includedIDs := assistant.BuildSelfEvolveDigestCard(proposals, remaining)
	if text == "" || len(includedIDs) == 0 {
		return assistant.ProactiveDigestResult{
			Dispatched: false,
			Message:    "No self-evolve proposals eligible for digest.",
		}, nil
	}
	target, err := d.resolveTarget(ctx)
	if err != nil {
		return assistant.ProactiveDigestResult{}, fmt.Errorf("resolve proactive delivery target: %w", err)
	}
	turn, err := d.proactiveStore.EnqueueOutreach(ctx, assistant.ProactiveEnqueueRequest{
		OwnerID:       d.ownerID,
		Kind:          assistant.ProactiveKindSelfEvolveDigest,
		RefID:         includedIDs[0],
		TriggerSource: triggerSource,
		SourceRefs:    includedIDs,
		Text:          text,
		Urgency:       "normal",
		QuietPolicy:   "defer",
		Buttons:       buttons,
		Rationale:     fmt.Sprintf("Self-evolve approval digest (%d items)", len(includedIDs)),
		Target:        target,
	})
	if err != nil {
		return assistant.ProactiveDigestResult{}, fmt.Errorf("enqueue self-evolve digest: %w", err)
	}
	// Primary push + live Web mirror: when primary channel is not web, mirror to owner-scoped WebReplyFeed
	// so approvals remain visible and clickable in Cockpit Web Chat as well.
	if target.Channel != "web" && d.webReplyFeed != nil {
		_ = d.webReplyFeed.Append(assistant.WebReply{
			ActionID:    turn.OutboxActionID + "-webmirror",
			TaskID:      turn.TaskID,
			OwnerID:     d.ownerID,
			Kind:        assistant.ProactiveKindSelfEvolveDigest,
			Text:        text,
			Buttons:     buttons,
			Urgency:     "normal",
			DeliveredAt: now.UTC(),
		})
	}
	if err := d.seStore.MarkProposalsNotified(ctx, d.ownerID, includedIDs, now.UTC()); err != nil && d.logger != nil {
		d.logger.Warn("mark self-evolve proposals notified failed", "error", err.Error(), "count", len(includedIDs))
	}
	return assistant.ProactiveDigestResult{
		Dispatched:  true,
		ProposalIDs: includedIDs,
		Channel:     target.Channel,
		TurnID:      turn.ID,
		Message:     fmt.Sprintf("Queued %d self-evolve proposal(s) via %s.", len(includedIDs), target.Channel),
	}, nil
}

func quietHoursActive(qh reply.QuietHours, now time.Time) bool {
	active, err := qh.ActiveAt(now)
	return err == nil && active
}

func (d *proactiveRuntimeDeps) buildController() *assistant.ProactiveController {
	return &assistant.ProactiveController{
		OwnerID: d.ownerID,
		Status: func(ctx context.Context, ownerID string) (assistant.ProactiveStatusResponse, error) {
			pCfg := d.getProactive()
			qh := d.getQuietHours()
			target, terr := d.resolveTarget(ctx)
			resolvedCh := "web"
			if terr == nil && target.Channel != "" {
				resolvedCh = target.Channel
			}
			unnotified := 0
			if d.seStore != nil {
				if _, total, err := d.seStore.ListUnnotifiedPendingProposals(ctx, ownerID, 1); err == nil {
					unnotified = total
				}
			}
			var recent []assistant.ProactiveTurnRecord
			if d.proactiveStore != nil {
				if list, err := d.proactiveStore.ListRecent(ctx, ownerID, 20); err == nil {
					recent = list
				}
			}
			var preGate *assistant.ProactivePreGateState
			if d.chatEngine != nil {
				if pg, err := d.chatEngine.InspectPreGate(ctx, time.Now().UTC(), false); err == nil {
					preGate = &pg
				}
			}
			return assistant.ProactiveStatusResponse{
				OwnerID:                   ownerID,
				ChannelOrder:              append([]string(nil), pCfg.ChannelOrder...),
				ResolvedChannel:           resolvedCh,
				TelegramReady:             d.tgConsumer != nil && len(d.tgPollerCfg.AllowedUserIDs) > 0,
				QuietHoursActive:          quietHoursActive(qh, time.Now().UTC()),
				QuietHoursTimezone:        qh.Timezone,
				UnnotifiedSelfEvolveCount: unnotified,
				PreGate:                   preGate,
				RecentTurns:               recent,
			}, nil
		},
		DigestNow: func(ctx context.Context, ownerID string) (assistant.ProactiveDigestResult, error) {
			return d.dispatchSelfEvolveDigest(ctx, "manual_digest", time.Now().UTC())
		},
		DryRunChat: func(ctx context.Context, ownerID string) (assistant.ProactiveChatRunResult, error) {
			if d.chatEngine == nil {
				return assistant.ProactiveChatRunResult{DryRun: true, Message: "Proactive chat engine is not enabled on this node."}, nil
			}
			return d.chatEngine.DryRun(ctx, time.Now().UTC())
		},
		TriggerChat: func(ctx context.Context, ownerID string) (assistant.ProactiveChatRunResult, error) {
			if d.chatEngine == nil {
				return assistant.ProactiveChatRunResult{Message: "Proactive chat engine is not enabled on this node."}, nil
			}
			return d.chatEngine.TriggerManual(ctx, time.Now().UTC())
		},
	}
}

func (d *proactiveRuntimeDeps) runApprovalSchedulerLoop(ctx context.Context) {
	if d == nil || d.store == nil || d.proactiveStore == nil || strings.TrimSpace(d.ownerID) == "" {
		return
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	runOnce := func(now time.Time) {
		pCfg := d.getProactive()
		qh := d.getQuietHours()
		loc := time.UTC
		if tz := strings.TrimSpace(qh.Timezone); tz != "" {
			if loaded, err := time.LoadLocation(tz); err == nil {
				loc = loaded
			}
		}

		// 1. Daily batched self-evolve approval digest (outside quiet hours, <= 1/day).
		if pCfg.Approvals.IsSelfEvolveEnabled() && d.seStore != nil && !quietHoursActive(qh, now) {
			digestHHMM := strings.TrimSpace(pCfg.Approvals.SelfEvolveDigestTime)
			if digestHHMM == "" {
				digestHHMM = "09:00"
			}
			localHHMM := now.In(loc).Format("15:04")
			if localHHMM >= digestHHMM {
				alreadySent, err := d.proactiveStore.HasKindOnLocalDate(ctx, d.ownerID, assistant.ProactiveKindSelfEvolveDigest, qh.Timezone, now)
				if err == nil && !alreadySent {
					res, derr := d.dispatchSelfEvolveDigest(ctx, "scheduled_digest", now)
					if derr != nil && d.logger != nil {
						d.logger.Warn("scheduled self-evolve digest failed", "error", derr.Error())
					} else if res.Dispatched && d.logger != nil {
						d.logger.Info("dispatched scheduled self-evolve digest", "channel", res.Channel, "count", len(res.ProposalIDs))
					}
				}
			}
		}

		// 2. Waiting-approval TTL expiry sweep + single follow-up reminder.
		waiting, err := d.store.ListTasks(ctx, assistant.TaskFilter{Status: contracts.TaskWaitingApproval, Limit: 50})
		if err != nil {
			return
		}
		reminderHours := pCfg.Approvals.EffectiveReminderHours()
		for _, t := range waiting {
			if t.ApprovalBinding == nil {
				continue
			}
			if t.ApprovalBinding.ExpiresAt != nil && !t.ApprovalBinding.ExpiresAt.IsZero() && !now.Before(*t.ApprovalBinding.ExpiresAt) {
				expired, eerr := d.proactiveStore.ExpireWaitingApprovalTask(ctx, t.ID, "Approval expired before owner decision", now)
				if eerr != nil && d.logger != nil {
					d.logger.Warn("expire waiting approval task failed", "task_id", t.ID, "error", eerr.Error())
				} else if expired {
					d.cleanApprovalMarkup(ctx, t.ID)
					if d.logger != nil {
						d.logger.Info("expired waiting approval task", "task_id", t.ID, "repo", t.ApprovalBinding.Repo)
					}
				}
				continue
			}
			if reminderHours > 0 && !quietHoursActive(qh, now) && now.Sub(t.UpdatedAt) >= time.Duration(reminderHours)*time.Hour {
				reminded, rerr := d.proactiveStore.HasReminderForTask(ctx, t.ID)
				if rerr != nil || reminded {
					continue
				}
				target, terr := d.resolveTarget(ctx)
				if terr != nil {
					continue
				}
				remText := fmt.Sprintf("[Approval Reminder] %s (%s)\nTask: %s — Use /approve %s or /reject %s",
					assistant.SanitizeNotificationLine(t.Title, 100),
					t.ApprovalBinding.Repo,
					t.ID, t.ID, t.ID,
				)
				if _, eerr := d.proactiveStore.EnqueueOutreach(ctx, assistant.ProactiveEnqueueRequest{
					OwnerID:        d.ownerID,
					Kind:           assistant.ProactiveKindApprovalReminder,
					RefID:          t.ID,
					TriggerSource:  "approval_reminder",
					Text:           remText,
					Urgency:        "normal",
					QuietPolicy:    "defer",
					Buttons:        assistant.ApprovalButtonsForTask(t.ID, 0),
					Rationale:      "Single approval reminder",
					ExistingTaskID: t.ID,
					Target:         target,
				}); eerr != nil && d.logger != nil {
					d.logger.Warn("enqueue approval reminder failed", "task_id", t.ID, "error", eerr.Error())
				}
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case nowTick := <-ticker.C:
			runOnce(nowTick.UTC())
		}
	}
}
