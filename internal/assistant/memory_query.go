package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const maxMemoryQueryBytes = 500

const memoryUsage = "/memory [stats|search <query>]"

type MemoryQuerySkill struct {
	ledger       SharedMemoryStore
	snapshots    SnapshotStore
	owner, route string
}

func NewMemoryQuerySkill(ledger SharedMemoryStore, snapshots SnapshotStore, owner, route string) *MemoryQuerySkill {
	return &MemoryQuerySkill{ledger: ledger, snapshots: snapshots, owner: owner, route: route}
}

func (*MemoryQuerySkill) Spec() CapabilitySpec {
	return CapabilitySpec{Name: "memory_query", Kind: "skill", Description: `Inspect shared memory. Input {"mode":"stats"} or {"mode":"search","query":"terms"}.`}
}

func (r *SkillRegistry) memoryQuery() *MemoryQuerySkill {
	skill, _ := r.Get("memory_query")
	memory, _ := skill.(*MemoryQuerySkill)
	return memory
}

func (s *MemoryQuerySkill) permits(sig contracts.Signal, opts ReceptionistOptions) bool {
	if !isInteractiveOwnerSignal(sig) || s.owner == "" || sig.Actor == "" {
		return false
	}
	if strings.HasPrefix(sig.Source, "web:") {
		return sig.Actor == s.owner
	}
	return strings.HasPrefix(sig.Source, "telegram:") &&
		(!opts.RequireSingleOwner || opts.AuthorizedOwnerID == s.owner) &&
		slices.Contains(opts.AllowedTelegramActors, sig.Actor) && sig.ReplyTarget != nil &&
		sig.ReplyTarget.Channel == "telegram" && sig.ReplyTarget.Address == sig.Actor
}

func handleMemoryCommand(ctx context.Context, sig contracts.Signal, cmd OwnerCommand, opts ReceptionistOptions) (TriageOutcome, error) {
	reply := func(s string) TriageOutcome { return TriageOutcome{Reply: &ReplyPayload{Text: s}} }
	memory := opts.Skills.memoryQuery()
	if memory == nil {
		return reply("Shared memory is unavailable."), nil
	}
	if !memory.permits(sig, opts) {
		return reply("Unauthorized memory query."), nil
	}
	mode, q, _ := strings.Cut(cmd.Note, " ")
	if mode == "" {
		mode = "stats"
	}
	if !validMemoryQuery(mode, q) {
		return reply(memoryUsage), nil
	}
	result, err := memory.query(ctx, mode, q)
	if err != nil {
		return TriageOutcome{}, err
	}
	return reply(result), nil
}

func validMemoryQuery(mode, query string) bool {
	return (mode == "stats" && query == "") || (mode == "search" && query != "" && len(query) <= maxMemoryQueryBytes)
}

func (s *MemoryQuerySkill) Execute(ctx context.Context, input json.RawMessage) (string, error) {
	var req struct{ Mode, Query string }
	if err := json.Unmarshal(input, &req); err != nil {
		return "", err
	}
	req.Query = strings.TrimSpace(req.Query)
	if req.Mode == "" {
		if req.Query == "" {
			req.Mode = "stats"
		} else {
			req.Mode = "search"
		}
	}
	if !validMemoryQuery(req.Mode, req.Query) {
		return "", errors.New(memoryUsage)
	}
	return s.query(ctx, req.Mode, req.Query)
}

func (s *MemoryQuerySkill) query(ctx context.Context, mode, keyword string) (string, error) {
	const purpose = "assist"
	claims, err := s.ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID: fmt.Sprintf("lane1-%d", time.Now().UnixNano()),
		OwnerID:   s.owner, DeviceID: "assistant-core", Purpose: purpose, ModelRoute: s.route,
		CountScopes: true, Keyword: keyword, MaxItems: 8, MaxChars: 16000,
	})
	if err != nil {
		return "", err
	}
	snapshot, err := s.snapshots.ReadSnapshot(ctx, contracts.SnapshotQuery{
		Identity: contracts.Identity{OwnerID: s.owner, DeviceID: "assistant-core"},
		Purpose:  purpose, ModelRoute: s.route,
	})
	if err != nil && !errors.Is(err, ErrSnapshotNotFound) {
		return "", err
	}
	needle := strings.ToLower(keyword)
	var slots []string
	slotCount := 0
	for _, slot := range snapshot.Slots {
		line := slot.Key + " = " + slot.ValueCode
		if strings.Contains(strings.ToLower(line), needle) {
			slotCount++
			if len(slots) < 6 {
				slots = append(slots, truncateSkillUTF8(line, 240))
			}
		}
	}
	total := 0
	for _, n := range claims.ScopeCounts {
		total += n
	}
	lines := []string{fmt.Sprintf("Visible claims: %d. Profile slots: %d.", total, slotCount)}
	for _, scope := range slices.Sorted(maps.Keys(claims.ScopeCounts)) {
		if len(lines) > 8 {
			lines = append(lines, "Additional scopes omitted.")
			break
		}
		lines = append(lines, fmt.Sprintf("%s: %d", truncateSkillUTF8(scope, 80), claims.ScopeCounts[scope]))
	}
	if mode != "stats" {
		lines = append(lines, slots...)
		for _, item := range claims.Items {
			body := item.ContentBody
			if body == "" {
				body = string(item.ContentJSON)
			}
			lines = append(lines, truncateSkillUTF8(fmt.Sprintf("[%s/%s] %s %s", item.Scope, item.ClaimStatus, item.Subject, body), 300))
		}
	}
	return truncateSkillUTF8(strings.Join(lines, "\n"), 4800), nil
}
