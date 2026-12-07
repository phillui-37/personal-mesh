package assistant

import (
	"context"
	"fmt"
	"strings"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	maxMemoryProposalsPerTurn = 2
	maxMemoryProposalBytes    = 500
)

// MemoryProposalOp lets Lane 1 propose a durable user profile trait or memory candidate
// when explicitly requested by the owner. Proposals are ALWAYS stored as unverified/inferred
// candidates awaiting owner confirmation in Cockpit -> Knowledge (never auto-verified).
type MemoryProposalOp struct {
	Scope      string `json:"scope,omitempty"`       // e.g. "core", "work", "global"
	RecordType string `json:"record_type,omitempty"` // "preference" | "fact" | "project" | "lesson"
	Subject    string `json:"subject"`               // concise key or label
	Statement  string `json:"statement"`             // proposed profile/memory content
	Rationale  string `json:"rationale,omitempty"`
}

func normalizeProposedRecordType(raw string) contracts.ClaimRecordType {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "fact":
		return contracts.ClaimRecordFact
	case "project":
		return contracts.ClaimRecordProject
	case "lesson":
		return contracts.ClaimRecordLesson
	default:
		return contracts.ClaimRecordPreference
	}
}

func normalizeProposedScope(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" || len(s) > 64 || strings.ContainsAny(s, " \t\r\n/\\;\"'`$") {
		return "core"
	}
	return s
}

// SubmitLane1MemoryProposals validates and records up to maxMemoryProposalsPerTurn
// unverified candidate claims in SharedMemoryStore for owner confirmation in Cockpit.
// Secrets and prompt-injection payloads are silently rejected.
func SubmitLane1MemoryProposals(
	ctx context.Context,
	ledger SharedMemoryStore,
	ownerID string,
	signalEventID string,
	ops []MemoryProposalOp,
) int {
	owner := strings.TrimSpace(ownerID)
	if ledger == nil || owner == "" || len(ops) == 0 {
		return 0
	}
	applied := 0
	for i, op := range ops {
		if applied >= maxMemoryProposalsPerTurn {
			break
		}
		subj, err := sanitizeSelfEvolveText(op.Subject, 120, true)
		if err != nil || subj == "" {
			continue
		}
		stmt, err := sanitizeSelfEvolveText(op.Statement, maxMemoryProposalBytes, true)
		if err != nil || stmt == "" {
			continue
		}
		mutID := fmt.Sprintf("lane1-propose-%s-%d", nonEmptyOr(strings.TrimSpace(signalEventID), "turn"), i)
		_, merr := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID:           owner,
			DeviceID:          "assistant-core",
			ClientMutationID:  mutID,
			Actor:             "assistant:lane1",
			Operation:         contracts.MutationCreate,
			RecordType:        normalizeProposedRecordType(op.RecordType),
			ClaimStatus:       contracts.ClaimInferred,
			VerificationState: contracts.VerifyUnverified,
			DataClass:         contracts.DataClassPersonal,
			Scope:             normalizeProposedScope(op.Scope),
			Subject:           subj,
			ContentBody:       stmt,
			SourceType:        "lane1_proposed",
			SourceID:          strings.TrimSpace(signalEventID),
			Tags:              []string{"lane1-proposal", "profile-candidate"},
		})
		if merr == nil {
			applied++
		}
	}
	return applied
}
