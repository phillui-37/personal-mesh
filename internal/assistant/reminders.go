package assistant

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	reminderAccount        = "local"
	reminderAction         = "reminder.create"
	reminderProposalPrefix = "remprop-"
	reminderProposalTTL    = 24 * time.Hour
	recentReminderLimit    = 20
)

var (
	ErrInvalidReminder  = errors.New("invalid reminder")
	ErrReminderNotFound = errors.New("reminder or proposal not found")
	ErrReminderDisabled = errors.New("local reminders require L2 or higher")
	ErrReminderStale    = errors.New("reminder policy or preview has changed")
	ErrReminderDecided  = errors.New("reminder proposal already decided")
)

// ReminderInput's fixed JSON field order and UTC timestamps define the canonical
// arguments. The same value drives both the preview and the executed write.
type ReminderInput struct {
	DueAt *time.Time `json:"due_at"`
	Notes string     `json:"notes"`
	Title string     `json:"title"`
}

type Reminder struct {
	ReminderInput
	ID         string    `json:"id"`
	OwnerID    string    `json:"owner_id"`
	Status     string    `json:"status"`
	ApprovalID string    `json:"approval_id"`
	ReceiptID  string    `json:"receipt_id"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type ReminderProposal struct {
	ReminderInput
	ID                  string     `json:"id"`
	OwnerID             string     `json:"owner_id"`
	Account             string     `json:"account"`
	Action              string     `json:"action"`
	PreviewText         string     `json:"preview_text"`
	CanonicalArgsSHA256 string     `json:"canonical_args_sha256"`
	PolicyRevision      string     `json:"policy_revision"`
	ExpiresAt           time.Time  `json:"expires_at"`
	Status              string     `json:"status"`
	ReceiptID           string     `json:"receipt_id,omitempty"`
	DecidedAt           *time.Time `json:"decided_at,omitempty"`
	CreatedAt           time.Time  `json:"created_at"`
}

// ReminderStore takes the authenticated owner from the caller. Writers sample
// the clock after acquiring the policy lock, including after a concurrent revoke.
type ReminderStore interface {
	ProposeReminder(context.Context, string, ReminderInput, func() time.Time) (ReminderProposal, error)
	ApproveReminderProposal(context.Context, string, string, func() time.Time) (Reminder, error)
	RejectReminderProposal(context.Context, string, string, func() time.Time) (ReminderProposal, error)
	CompleteReminder(context.Context, string, string, func() time.Time) (Reminder, error)
	ListReminders(context.Context, string) ([]Reminder, error)
	ListPendingReminderProposals(context.Context, string, time.Time) ([]ReminderProposal, error)
}

var (
	_ ReminderStore = (*MemoryStore)(nil)
	_ ReminderStore = (*SQLStore)(nil)
)

func reminderAccess(ctx context.Context, owner string) error {
	if strings.TrimSpace(owner) == "" || DomainFromContext(ctx) == contracts.DomainOps {
		return ErrForbidden
	}
	return ctx.Err()
}

func reminderEnabled(p CapabilityPrivilege) bool {
	return p.Domain == contracts.DomainPersonal && (p.Level == contracts.PrivilegeL2 || p.Level == contracts.PrivilegeL3)
}

func (a ReminderInput) preview() (text, digest string, err error) {
	raw, err := json.Marshal(a)
	if err != nil {
		return "", "", ErrInvalidReminder
	}
	h := sha256.Sum256(raw)
	text = fmt.Sprintf("Create local reminder %q", a.Title)
	if a.DueAt != nil {
		text += "\nDue " + a.DueAt.Format(time.RFC3339Nano)
	}
	if a.Notes != "" {
		text += fmt.Sprintf("\nNotes %q", a.Notes)
	}
	return text, hex.EncodeToString(h[:]), nil
}

func makeReminderProposal(owner string, a ReminderInput, grant CapabilityPrivilege, now time.Time) (ReminderProposal, error) {
	if !reminderEnabled(grant) {
		return ReminderProposal{}, ErrReminderDisabled
	}
	a.Title = strings.TrimSpace(a.Title)
	if a.Title == "" || utf8.RuneCountInString(a.Title) > 256 || utf8.RuneCountInString(a.Notes) > 4096 ||
		strings.ContainsRune(a.Title, 0) || strings.ContainsRune(a.Notes, 0) || !utf8.ValidString(a.Title) || !utf8.ValidString(a.Notes) {
		return ReminderProposal{}, ErrInvalidReminder
	}
	// PostgreSQL stores microseconds. Normalize before signing on every backend.
	now = now.UTC().Truncate(time.Microsecond)
	if a.DueAt != nil {
		due := a.DueAt.UTC().Truncate(time.Microsecond)
		if due.IsZero() || due.Year() < 1 || due.Year() > 9999 {
			return ReminderProposal{}, ErrInvalidReminder
		}
		a.DueAt = &due
	}
	preview, digest, err := a.preview()
	if err != nil {
		return ReminderProposal{}, err
	}
	id, err := newResourceID(reminderProposalPrefix)
	if err != nil {
		return ReminderProposal{}, err
	}
	return ReminderProposal{ID: id, OwnerID: owner, Account: reminderAccount, Action: reminderAction,
		ReminderInput: a, PreviewText: preview, CanonicalArgsSHA256: digest, PolicyRevision: grant.PolicyRevision,
		ExpiresAt: now.Add(reminderProposalTTL), Status: "pending", CreatedAt: now}, nil
}

// decide checks a pending proposal under the same lock as the resulting write.
// Expiration is a durable decision too. Replays are handled before this step.
func (p *ReminderProposal) decide(grant CapabilityPrivilege, approve bool, now time.Time) (Reminder, error) {
	if p.Status == "expired" || (p.Status == "pending" && now.After(p.ExpiresAt)) {
		p.Status, p.DecidedAt = "expired", &now
		return Reminder{}, ErrApprovalExpired
	}
	if p.Status != "pending" {
		return Reminder{}, ErrReminderDecided
	}
	if !reminderEnabled(grant) {
		return Reminder{}, ErrReminderDisabled
	}
	preview, digest, err := p.ReminderInput.preview()
	if err != nil || p.Account != reminderAccount || p.Action != reminderAction || grant.PolicyRevision != p.PolicyRevision ||
		preview != p.PreviewText || digest != p.CanonicalArgsSHA256 || !p.ExpiresAt.Equal(p.CreatedAt.Add(reminderProposalTTL)) {
		return Reminder{}, ErrReminderStale
	}
	if !approve {
		p.Status, p.DecidedAt = "rejected", &now
		return Reminder{}, nil
	}
	id, err := newResourceID("rem-")
	if err != nil {
		return Reminder{}, err
	}
	receipt, err := newResourceID("receipt-")
	if err != nil {
		return Reminder{}, err
	}
	p.Status, p.ReceiptID, p.DecidedAt = "approved", receipt, &now
	return Reminder{ID: id, OwnerID: p.OwnerID, ReminderInput: p.ReminderInput, Status: "open",
		ApprovalID: p.ID, ReceiptID: receipt, CreatedAt: now, UpdatedAt: now}, nil
}
