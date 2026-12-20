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

// ConsumerPolicy is supplied by trusted registration code, never by a queued
// payload. Setting Domain and Account opts every operation into the registry.
type ConsumerPolicy struct {
	Domain          contracts.Domain
	Account         string
	ReadOnly        bool
	RequireApproval bool
	NonIdempotent   bool // reserve before sending, reconcile ambiguous delivery manually
	// ResolvePolicy optionally maps a multi-purpose consumer action (such as Dagu running
	// a GitHub issue workflow) to its trusted (account, operation) capability key.
	ResolvePolicy func(ctx context.Context, action contracts.OutboxAction, intent contracts.WorkIntent) (account, operation string, allowLegacy bool, ok bool)
}

type registeredConsumer struct {
	Consumer
	policy ConsumerPolicy
}

// Dispatcher delivers committed outbox_actions to registered Consumers using stable action_id.
type Dispatcher struct {
	store       Store
	logger      *slog.Logger
	maxAttempts int
	nowFn       func() time.Time

	mu        sync.RWMutex
	consumers map[string]registeredConsumer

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
		consumers:   make(map[string]registeredConsumer),
	}
}

// Register binds a Consumer implementation by its Name().
func (d *Dispatcher) Register(c Consumer) {
	d.RegisterWithPolicy(c, ConsumerPolicy{})
}

func (d *Dispatcher) RegisterWithPolicy(c Consumer, policy ConsumerPolicy) {
	if c == nil || c.Name() == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.consumers[c.Name()] = registeredConsumer{c, policy}
}

// SetConsumerPolicy updates the trusted registration policy for an already-registered consumer.
func (d *Dispatcher) SetConsumerPolicy(name string, policy ConsumerPolicy) {
	if name == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if reg, ok := d.consumers[name]; ok {
		reg.policy = policy
		d.consumers[name] = reg
	}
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
		reply := strings.HasPrefix(action.Consumer, "reply.")
		if reply || consumer.policy.NonIdempotent {
			var supported bool
			reservation, supported = d.store.(UncertainOutboxStore)
			if !supported {
				return delivered, fmt.Errorf("store cannot reserve outbox action %q", action.ActionID)
			}
			marked, err := reservation.MarkOutboxUncertain(ctx, action.ActionID, d.nowFn())
			if err != nil {
				return delivered, err
			}
			if !marked {
				continue
			}
		}

		domain := consumer.policy.Domain
		if domain == "" {
			domain = contracts.DomainOps
		}
		dispatchCtx := WithDomain(ctx, domain)
		privilege, err := d.validateDispatch(dispatchCtx, action, consumer.policy)
		if err != nil {
			if ferr := d.store.FailOutbox(ctx, action.ActionID, err.Error(), 1); ferr != nil {
				return delivered, ferr
			}
			d.logger.Warn("outbox dispatch rejected", "action_id", action.ActionID, "consumer", action.Consumer, "reason", err)
			continue
		}
		res, err := consumer.Dispatch(dispatchCtx, action)
		var preWriteErr *contracts.PreWriteError
		isPreWrite := err != nil && errors.As(err, &preWriteErr)
		if privilege != nil {
			var outcome CapabilityOutcome
			switch {
			case err != nil && reservation != nil && !isPreWrite:
				outcome = OutcomeUnknown
			case err != nil || (res != nil && res.Status == "failed"):
				outcome = OutcomeFailure
			case res == nil || res.Status == "succeeded":
				outcome = OutcomeSuccess
			}
			// Never record an outcome for non-terminal deferred/dropped/cancelled responses;
			// deferred runs record their terminal outcome once upon reconciliation.
			if outcome != "" {
				if recErr := d.store.(PrivilegeStore).RecordOutcome(ctx, privilege.Account, privilege.Action, outcome); recErr != nil {
					return delivered, recErr
				}
			}
		}
		if err != nil {
			if consumer.policy.NonIdempotent && !isPreWrite {
				// A missing response, including EOF or a timeout without a url.Error,
				// is not proof that a remote mutation failed. Keep the reservation.
				d.logger.Warn("write delivery uncertain", "action_id", action.ActionID, "consumer", action.Consumer)
				continue
			}
			// A lost HTTP response leaves delivery unknown even when the process survives.
			var transportErr *url.Error
			if reservation != nil && !isPreWrite && errors.As(err, &transportErr) {
				d.logger.Warn("reply delivery uncertain",
					"action_id", action.ActionID,
					"error", telegramBotPathRe.ReplaceAllString(err.Error(), "/bot[redacted]/"),
				)
				continue
			}
			message := err.Error()
			if domain == contracts.DomainPersonal {
				message = "personal capability failed"
			}
			if ferr := d.store.FailOutbox(ctx, action.ActionID, message, d.maxAttempts); ferr != nil {
				return delivered, ferr
			}
			d.logger.Warn("outbox dispatch failed",
				"action_id", action.ActionID,
				"consumer", action.Consumer,
				"attempt", action.Attempts+1,
				"error", message,
			)
			continue
		}

		// Reply consumers deferred by quiet hours stay pending for later delivery.
		if res != nil && res.Status == "deferred" && reply {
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
		if res != nil && !reply && domain == contracts.DomainOps {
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
		var acked bool
		if res != nil && !reply && domain == contracts.DomainPersonal {
			if personalStore, ok := d.store.(PersonalOutboxStore); ok {
				acked, err = personalStore.AckPersonalOutbox(ctx, action.ActionID, action.TaskID, res.Status, now)
			} else {
				acked, err = d.store.AckOutboxWithResult(ctx, action.ActionID, now, nil)
			}
		} else {
			acked, err = d.store.AckOutboxWithResult(ctx, action.ActionID, now, resultSignal)
		}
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
