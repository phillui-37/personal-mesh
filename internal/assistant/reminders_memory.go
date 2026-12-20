package assistant

import (
	"context"
	"sort"
	"time"
)

var reminderKey = capabilityKey{reminderAccount, reminderAction}

func (r Reminder) clone() Reminder {
	if r.DueAt != nil {
		due := *r.DueAt
		r.DueAt = &due
	}
	return r
}

func (p ReminderProposal) clone() ReminderProposal {
	if p.DueAt != nil {
		due := *p.DueAt
		p.DueAt = &due
	}
	if p.DecidedAt != nil {
		decided := *p.DecidedAt
		p.DecidedAt = &decided
	}
	return p
}

func (s *MemoryStore) ProposeReminder(ctx context.Context, owner string, args ReminderInput, clock func() time.Time) (ReminderProposal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := reminderAccess(ctx, owner); err != nil {
		return ReminderProposal{}, err
	}
	p, err := makeReminderProposal(owner, args, s.capabilities[reminderKey].CapabilityPrivilege, clock())
	if err != nil {
		return ReminderProposal{}, err
	}
	s.reminderProposals[p.ID] = p
	return p.clone(), nil
}

func (s *MemoryStore) ApproveReminderProposal(ctx context.Context, owner, id string, clock func() time.Time) (Reminder, error) {
	r, _, err := s.decideReminder(ctx, owner, id, true, clock)
	return r, err
}

func (s *MemoryStore) RejectReminderProposal(ctx context.Context, owner, id string, clock func() time.Time) (ReminderProposal, error) {
	_, p, err := s.decideReminder(ctx, owner, id, false, clock)
	return p, err
}

func (s *MemoryStore) decideReminder(ctx context.Context, owner, id string, approve bool, clock func() time.Time) (Reminder, ReminderProposal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := reminderAccess(ctx, owner); err != nil {
		return Reminder{}, ReminderProposal{}, err
	}
	p, ok := s.reminderProposals[id]
	if !ok || p.OwnerID != owner {
		return Reminder{}, ReminderProposal{}, ErrReminderNotFound
	}
	if approve && p.Status == "approved" {
		for _, r := range s.reminders {
			if r.OwnerID == owner && r.ApprovalID == id && r.ReceiptID == p.ReceiptID {
				return r.clone(), p.clone(), nil
			}
		}
		return Reminder{}, ReminderProposal{}, ErrReminderNotFound
	}
	if !approve && p.Status == "rejected" {
		return Reminder{}, p.clone(), nil
	}
	c := s.capabilities[reminderKey]
	now := clock().UTC()
	r, err := p.decide(c.CapabilityPrivilege, approve, now)
	if err != nil {
		if err == ErrApprovalExpired {
			s.reminderProposals[id] = p
		}
		return Reminder{}, ReminderProposal{}, err
	}
	if approve {
		s.reminders[r.ID] = r
	}
	s.reminderProposals[id] = p
	recordApprovalDecision(approve)(&c, now)
	s.capabilities[reminderKey] = c
	return r.clone(), p.clone(), nil
}

func (s *MemoryStore) CompleteReminder(ctx context.Context, owner, id string, clock func() time.Time) (Reminder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := reminderAccess(ctx, owner); err != nil {
		return Reminder{}, err
	}
	r, ok := s.reminders[id]
	if !ok || r.OwnerID != owner {
		return Reminder{}, ErrReminderNotFound
	}
	if r.Status == "done" {
		return r.clone(), nil
	}
	if r.Status != "open" {
		return Reminder{}, ErrReminderDecided
	}
	if !reminderEnabled(s.capabilities[reminderKey].CapabilityPrivilege) {
		return Reminder{}, ErrReminderDisabled
	}
	r.Status, r.UpdatedAt = "done", clock().UTC()
	s.reminders[id] = r
	return r.clone(), nil
}

func (s *MemoryStore) ListReminders(ctx context.Context, owner string) ([]Reminder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := reminderAccess(ctx, owner); err != nil {
		return nil, err
	}
	result := []Reminder{}
	open := 0
	for _, r := range s.reminders {
		if r.OwnerID == owner {
			result = append(result, r.clone())
			if r.Status == "open" {
				open++
			}
		}
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if (a.Status == "open") != (b.Status == "open") {
			return a.Status == "open"
		}
		if a.UpdatedAt.Equal(b.UpdatedAt) {
			return a.ID < b.ID
		}
		return a.UpdatedAt.After(b.UpdatedAt)
	})
	return result[:min(len(result), open+recentReminderLimit)], nil
}

func (s *MemoryStore) ListPendingReminderProposals(ctx context.Context, owner string, now time.Time) ([]ReminderProposal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := reminderAccess(ctx, owner); err != nil {
		return nil, err
	}
	result := []ReminderProposal{}
	for _, p := range s.reminderProposals {
		if p.OwnerID == owner && p.Status == "pending" && !now.After(p.ExpiresAt) {
			result = append(result, p.clone())
		}
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.CreatedAt.Equal(b.CreatedAt) {
			return a.ID < b.ID
		}
		return a.CreatedAt.After(b.CreatedAt)
	})
	return result, nil
}
