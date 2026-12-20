package assistant

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// Existing GitHub previews used a fixed revision before the registry.
// The first explicit policy permanently supersedes that fallback.
func legacyGitHubPolicy(b *contracts.ApprovalBinding, p CapabilityPrivilege) bool {
	return b.Repo != "" && b.PolicyRevision == "v1" && p.PolicyRevision == "0" && p.Domain == contracts.DomainOps
}

// ApprovedInputMatches verifies the approval digest against the immutable preview,
// then compares JSON values without rounding large integer IDs so PostgreSQL JSONB
// key-order and whitespace rewrites still pass while any semantic change is rejected.
func ApprovedInputMatches(b contracts.ApprovalBinding, input json.RawMessage) bool {
	if b.PayloadBase64 == "" {
		return VerifyApprovalBinding(b, b.Repo, b.HeadSHA, b.Action, input) == nil
	}
	preview, err := base64.StdEncoding.DecodeString(b.PayloadBase64)
	if err != nil || !json.Valid(preview) || VerifyApprovalBinding(b, b.Repo, b.HeadSHA, b.Action, preview) != nil {
		return false
	}
	decode := func(raw []byte, value *any) error {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		return dec.Decode(value)
	}
	var approved, queued any
	return decode(preview, &approved) == nil && decode(input, &queued) == nil && reflect.DeepEqual(approved, queued)
}

// validateDispatch runs after any delivery reservation. Never trust a payload
// to identify its own worker domain, grant read-only status, or opt out of checks.
func (d *Dispatcher) validateDispatch(ctx context.Context, action contracts.OutboxAction, policy ConsumerPolicy) (*CapabilityPrivilege, error) {
	managed := policy.Domain != "" || policy.Account != "" || policy.ReadOnly
	var intent contracts.WorkIntent
	if err := json.Unmarshal(action.Payload, &intent); err != nil {
		if managed || policy.NonIdempotent || policy.RequireApproval || len(action.Payload) != 0 {
			return nil, errors.New("invalid work intent")
		}
		return nil, nil
	}
	now := d.nowFn().UTC()
	if deadline := intent.Constraints.DeadlineAt; deadline != nil && !deadline.IsZero() && !now.Before(*deadline) {
		return nil, errors.New("work intent deadline expired before dispatch")
	}
	b := intent.ApprovalBinding
	if policy.RequireApproval && b == nil {
		return nil, errors.New("missing required approval")
	}
	if b != nil && b.ExpiresAt != nil && !now.Before(*b.ExpiresAt) {
		return nil, ErrApprovalExpired
	}
	account, operation, revision := policy.Account, action.Operation, intent.PolicyRevision
	if managed {
		if policy.Domain != DomainFromContext(ctx) || intent.Domain != policy.Domain || account == "" ||
			intent.Account != account || intent.Operation != operation || intent.Consumer != action.Consumer ||
			intent.ActionID != action.ActionID || intent.TaskID != action.TaskID {
			return nil, errors.New("work intent does not match registered capability or domain")
		}
		if b != nil {
			if b.Account != account || b.Action != operation || b.ExpiresAt == nil || (revision != "" && revision != b.PolicyRevision) {
				return nil, errors.New("approval does not match work intent")
			}
			revision = b.PolicyRevision
			task, err := d.store.GetTask(ctx, action.TaskID)
			if err != nil || task.Status != contracts.TaskWaitingConsumer ||
				VerifyApprovalBindingMatchAt(task.ApprovalBinding, b, b.TaskRevision, now) != nil ||
				!ApprovedInputMatches(*b, intent.Input) {
				return nil, errors.New("approved task or payload no longer matches")
			}
		}
	} else {
		if intent.Domain != "" || intent.Account != "" || revision != "" {
			return nil, errors.New("consumer has no registered capability policy")
		}
		if b != nil {
			account, operation, revision = b.Account, b.Action, b.PolicyRevision
		}
	}
	resolvedLegacy := false
	resolvedByPolicy := false
	if !managed && policy.ResolvePolicy != nil {
		if rAcct, rOp, allowLegacy, ok := policy.ResolvePolicy(ctx, action, intent); ok {
			resolvedByPolicy = true
			resolvedLegacy = allowLegacy
			if b != nil {
				if b.Account != "" && rAcct != "" && b.Account != rAcct {
					return nil, errors.New("approval account does not match active policy account")
				}
				if b.Action != "" && rOp != "" && b.Action != rOp {
					return nil, errors.New("approval action does not match resolved policy operation")
				}
				if account == "" {
					account = rAcct
				}
				if operation == "" {
					operation = rOp
				}
			} else {
				account, operation = rAcct, rOp
			}
		}
	}
	if b != nil && d.BindingRevalidator != nil {
		if err := d.BindingRevalidator(ctx, action, intent, now); err != nil {
			return nil, errors.New("approval revalidation failed")
		}
	}
	if !managed && account == "" {
		if revision != "" && revision != "v1" {
			return nil, errors.New("cannot verify policy revision without an account")
		}
		return nil, nil
	}

	store, ok := d.store.(PrivilegeStore)
	if !ok {
		return nil, errors.New("privilege store unavailable")
	}
	p, err := store.GetPrivilege(ctx, account, operation)
	if err != nil {
		return nil, errors.New("cannot verify current privilege")
	}
	if !managed && b != nil && legacyGitHubPolicy(b, p) {
		return nil, nil
	}
	if resolvedByPolicy && resolvedLegacy && p.PolicyRevision == "0" && p.Domain == contracts.DomainOps && (b == nil || b.PolicyRevision == "v1") {
		return nil, nil
	}
	if p.Domain != DomainFromContext(ctx) || p.Level == contracts.PrivilegeL0 {
		return nil, errors.New("capability disabled or outside consumer domain")
	}
	if (!resolvedByPolicy || b != nil || revision != "") && p.PolicyRevision != revision {
		return nil, errors.New("stale capability policy revision")
	}
	if policy.ReadOnly {
		if err := store.RecordPoll(ctx, account, operation); err != nil {
			return nil, errors.New("cannot record capability poll")
		}
	} else if p.Level != contracts.PrivilegeL3 && (p.Level != contracts.PrivilegeL2 || b == nil) {
		return nil, errors.New("capability does not permit this write")
	}
	return &p, nil
}
