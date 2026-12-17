package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var telegramBotPathRe = regexp.MustCompile(`/bot[^/\s]+/`)

// Consumer is the uniform execution contract for downstream consumers (dagu, comfyui, reply.*).
type Consumer interface {
	Name() string
	Dispatch(ctx context.Context, action contracts.OutboxAction) (*contracts.ConsumerResult, error)
}

// Dispatcher delivers committed outbox_actions to registered Consumers using stable action_id.
type Dispatcher struct {
	store       Store
	logger      *slog.Logger
	maxAttempts int
	nowFn       func() time.Time

	mu        sync.RWMutex
	consumers map[string]Consumer

	// BeforeAckHook is an optional seam (used in crash-recovery tests) invoked after
	// Consumer.Dispatch succeeds but before the outbox acknowledgement is committed.
	BeforeAckHook func(action contracts.OutboxAction, res *contracts.ConsumerResult) error

	// BindingRevalidator optionally re-validates WorkIntent approval bindings (expiry, account,
	// target, policy revision, payload digest) immediately before non-reply consumer dispatch.
	BindingRevalidator func(ctx context.Context, action contracts.OutboxAction, intent contracts.WorkIntent, now time.Time) error

	// OnReplyDelivered is invoked best-effort after a reply.* outbox action is acknowledged
	// delivered (e.g., to record Telegram message_id correlation refs).
	OnReplyDelivered func(ctx context.Context, action contracts.OutboxAction, res *contracts.ConsumerResult, deliveredAt time.Time)
}

// NewDispatcher creates an outbox Dispatcher backed by store.
func NewDispatcher(store Store, maxAttempts int, logger *slog.Logger) *Dispatcher {
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Dispatcher{
		store:       store,
		logger:      logger,
		maxAttempts: maxAttempts,
		nowFn:       func() time.Time { return time.Now().UTC() },
		consumers:   make(map[string]Consumer),
	}
}

// Register binds a Consumer implementation by its Name().
func (d *Dispatcher) Register(c Consumer) {
	if c == nil || c.Name() == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.consumers[c.Name()] = c
}

// DispatchBatch claims pending outbox actions and delivers each to its registered consumer.
// Returns the count of actions acknowledged as delivered.
func (d *Dispatcher) DispatchBatch(ctx context.Context, limit int) (int, error) {
	actions, err := d.store.ClaimPendingOutbox(ctx, limit)
	if err != nil {
		return 0, fmt.Errorf("claim pending outbox: %w", err)
	}

	delivered := 0
	for _, action := range actions {
		if ctx.Err() != nil {
			return delivered, ctx.Err()
		}

		d.mu.RLock()
		consumer, ok := d.consumers[action.Consumer]
		d.mu.RUnlock()

		if !ok {
			msg := fmt.Sprintf("no consumer registered for %q", action.Consumer)
			if ferr := d.store.FailOutbox(ctx, action.ActionID, msg, d.maxAttempts); ferr != nil {
				return delivered, ferr
			}
			d.logger.Warn("outbox consumer missing", "action_id", action.ActionID, "consumer", action.Consumer)
			continue
		}

		var reservation UncertainOutboxStore
		if strings.HasPrefix(action.Consumer, "reply.") {
			var supported bool
			reservation, supported = d.store.(UncertainOutboxStore)
			if !supported {
				return delivered, fmt.Errorf("store cannot reserve reply %q", action.ActionID)
			}
			marked, err := reservation.MarkOutboxUncertain(ctx, action.ActionID, d.nowFn())
			if err != nil {
				return delivered, err
			}
			if !marked {
				continue
			}
		} else {
			var intent contracts.WorkIntent
			if uerr := json.Unmarshal(action.Payload, &intent); uerr == nil {
				now := d.nowFn().UTC()
				if intent.Constraints.DeadlineAt != nil && !intent.Constraints.DeadlineAt.IsZero() && now.After(*intent.Constraints.DeadlineAt) {
					msg := "work intent deadline expired before dispatch"
					if ferr := d.store.FailOutbox(ctx, action.ActionID, msg, 1); ferr != nil {
						return delivered, ferr
					}
					d.logger.Warn("outbox dispatch rejected: deadline expired", "action_id", action.ActionID, "consumer", action.Consumer)
					continue
				}
				if intent.ApprovalBinding != nil {
					if intent.ApprovalBinding.ExpiresAt != nil && !intent.ApprovalBinding.ExpiresAt.IsZero() && now.After(*intent.ApprovalBinding.ExpiresAt) {
						msg := "approval binding expired before dispatch"
						if ferr := d.store.FailOutbox(ctx, action.ActionID, msg, 1); ferr != nil {
							return delivered, ferr
						}
						d.logger.Warn("outbox dispatch rejected: approval expired", "action_id", action.ActionID, "consumer", action.Consumer)
						continue
					}
					if d.BindingRevalidator != nil {
						if rerr := d.BindingRevalidator(ctx, action, intent, now); rerr != nil {
							if ferr := d.store.FailOutbox(ctx, action.ActionID, "approval revalidation failed: "+rerr.Error(), 1); ferr != nil {
								return delivered, ferr
							}
							d.logger.Warn("outbox dispatch rejected: approval revalidation failed", "action_id", action.ActionID, "consumer", action.Consumer, "error", rerr.Error())
							continue
						}
					}
				}
			}
		}

		res, err := consumer.Dispatch(ctx, action)
		if err != nil {
			// A lost HTTP response leaves delivery unknown even when the process survives.
			var transportErr *url.Error
			if reservation != nil && errors.As(err, &transportErr) {
				d.logger.Warn("reply delivery uncertain",
					"action_id", action.ActionID,
					"error", telegramBotPathRe.ReplaceAllString(err.Error(), "/bot[redacted]/"),
				)
				continue
			}
			if ferr := d.store.FailOutbox(ctx, action.ActionID, err.Error(), d.maxAttempts); ferr != nil {
				return delivered, ferr
			}
			d.logger.Warn("outbox dispatch failed",
				"action_id", action.ActionID,
				"consumer", action.Consumer,
				"attempt", action.Attempts+1,
				"error", err.Error(),
			)
			continue
		}

		// Reply consumers deferred by quiet hours stay pending for later delivery.
		if res != nil && res.Status == "deferred" && reservation != nil {
			if err := reservation.RevertOutboxPending(ctx, action.ActionID); err != nil {
				return delivered, err
			}
			d.logger.Info("reply deferred by policy",
				"action_id", action.ActionID,
				"consumer", action.Consumer,
				"reason", res.Summary,
			)
			continue
		}

		// Reply consumers dropped by quiet hours commit atomically as dropped (never delivered).
		if res != nil && res.Status == "dropped" {
			dropStore, ok := d.store.(DropOutboxStore)
			if !ok {
				return delivered, fmt.Errorf("store cannot atomically drop outbox action %q", action.ActionID)
			}
			if _, err := dropStore.AckOutboxDropped(ctx, action.ActionID, d.nowFn()); err != nil {
				return delivered, fmt.Errorf("drop outbox %q: %w", action.ActionID, err)
			}
			d.logger.Info("reply dropped by policy",
				"action_id", action.ActionID,
				"consumer", action.Consumer,
				"reason", res.Summary,
			)
			continue
		}

		if d.BeforeAckHook != nil {
			if hookErr := d.BeforeAckHook(action, res); hookErr != nil {
				return delivered, hookErr
			}
		}

		now := d.nowFn()
		if res != nil && strings.HasPrefix(action.Consumer, "reply.") && strings.Contains(res.Summary, "skipped") {
			d.logger.Warn("reply delivered with partial skip",
				"action_id", action.ActionID,
				"task_id", action.TaskID,
				"consumer", action.Consumer,
				"summary", res.Summary,
			)
		}
		var resultSignal *contracts.Signal

		// Feed non-reply consumer results back into the signal inbox so the single decision loop wakes parent tasks.
		if res != nil && !strings.HasPrefix(action.Consumer, "reply.") {
			result := *res
			if result.ActionID == "" {
				result.ActionID = action.ActionID
			}
			if result.TaskID == "" {
				result.TaskID = action.TaskID
			}
			payload, err := json.Marshal(result)
			if err != nil {
				return delivered, fmt.Errorf("marshal consumer result %q: %w", action.ActionID, err)
			}
			resultSignal = &contracts.Signal{
				SchemaVersion: "1",
				Source:        action.Consumer,
				EventID:       action.ActionID + ":" + result.Status,
				EmittedAt:     now,
				Kind:          "consumer_result",
				Lane:          contracts.LaneBackend,
				EventKind:     contracts.EventAgentResult,
				Payload:       payload,
			}
		}
		acked, err := d.store.AckOutboxWithResult(ctx, action.ActionID, now, resultSignal)
		if err != nil {
			return delivered, fmt.Errorf("ack outbox %q: %w", action.ActionID, err)
		}
		if acked {
			delivered++
			if d.OnReplyDelivered != nil && strings.HasPrefix(action.Consumer, "reply.") {
				d.OnReplyDelivered(ctx, action, res, now)
			}
		}
	}
	return delivered, nil
}

// Run polls and dispatches pending outbox actions until ctx is cancelled.
func (d *Dispatcher) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if _, err := d.DispatchBatch(ctx, 32); err != nil && !errors.Is(err, context.Canceled) {
			d.logger.Error("outbox dispatch batch failed", "error", err.Error())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
