package assistant

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"golang.org/x/text/unicode/norm"
)

const (
	maxMemoryProposalsPerTurn = 2
	maxMemoryProposalBytes    = 500
)

type MemoryProposalOp struct {
	Scope      string   `json:"scope,omitempty"`
	RecordType string   `json:"record_type,omitempty"`
	Subject    string   `json:"subject"`
	Statement  string   `json:"statement"`
	Rationale  string   `json:"rationale,omitempty"`
	Durability string   `json:"durability,omitempty"`
	TTLDays    int      `json:"ttl_days,omitempty"`
	Tags       []string `json:"tags,omitempty"`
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

func SubmitLane1MemoryProposals(ctx context.Context, ledger SharedMemoryStore, ownerID, signalEventID string, ops []MemoryProposalOp) int {
	owner := strings.TrimSpace(ownerID)
	if owner == "" || len(ops) == 0 {
		return 0
	}
	applied := 0
	for _, op := range ops {
		if applied >= maxMemoryProposalsPerTurn {
			break
		}
		subject, err := sanitizeSelfEvolveText(op.Subject, 120, true)
		if err != nil || meaningfulRunes(subject) < 4 {
			continue
		}
		statement, err := sanitizeSelfEvolveText(op.Statement, maxMemoryProposalBytes, true)
		if err != nil || meaningfulRunes(statement) < 4 {
			continue
		}
		rationale, err := sanitizeSelfEvolveText(op.Rationale, 400, true)
		if err != nil {
			continue
		}
		durability := strings.ToLower(strings.TrimSpace(op.Durability))
		if durability == "" {
			durability = "permanent"
		}
		if durability != "permanent" && durability != "temporary" {
			continue
		}
		var validTo *time.Time
		if durability == "temporary" {
			days := op.TTLDays
			if days <= 0 || days > 365 {
				days = 7
			}
			expiry := time.Now().UTC().Add(time.Duration(days) * 24 * time.Hour)
			validTo = &expiry
		}
		var safeTags []string
		for _, rawTag := range op.Tags {
			if len(safeTags) >= MaxTagsPerAssistantOp {
				break
			}
			if sl, terr := ValidateMemoryTagSlug(rawTag); terr == nil {
				safeTags = append(safeTags, sl)
			}
		}
		candidate := MemoryCandidate{
			ID: randomSelfEvolveID("candidate"), OwnerID: owner,
			Scope: normalizeProposedScope(op.Scope), RecordType: string(normalizeProposedRecordType(op.RecordType)),
			Subject: subject, Statement: statement, Rationale: rationale,
			Durability: durability, ValidTo: validTo, Tags: contracts.NormalizeMemoryTags(safeTags),
			SourceSignalID: strings.TrimSpace(signalEventID),
			NormalizedKey:  normalizeCandidateText(subject + " " + statement),
		}
		if candidate.NormalizedKey == "" {
			continue
		}
		redundant, err := memoryCandidateAlreadyVerified(ctx, ledger, owner, subject, statement)
		if err != nil || redundant {
			continue
		}
		inserted, err := memoryCandidateStoreFor(ledger).Stage(ctx, candidate)
		if err == nil && inserted {
			applied++
		}
	}
	return applied
}

func meaningfulRunes(value string) int {
	count := 0
	for _, r := range value {
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			count++
		}
	}
	return count
}

func normalizeCandidateText(value string) string {
	value = norm.NFKC.String(strings.ToLower(strings.TrimSpace(value)))
	return strings.Join(strings.Fields(value), " ")
}

func candidateTokens(value string) map[string]struct{} {
	value = normalizeCandidateText(value)
	runes := []rune(value)
	tokens := make(map[string]struct{})
	var ascii strings.Builder
	flush := func() {
		if ascii.Len() > 0 {
			tokens[ascii.String()] = struct{}{}
			ascii.Reset()
		}
	}
	for i, r := range runes {
		if r < utf8.RuneSelf && (unicode.IsLetter(r) || unicode.IsNumber(r)) {
			ascii.WriteRune(r)
			continue
		}
		flush()
		if unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul) {
			if i+1 < len(runes) && unicode.In(runes[i+1], unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul) {
				tokens[string(runes[i:i+2])] = struct{}{}
			} else {
				tokens[string(r)] = struct{}{}
			}
		}
	}
	flush()
	return tokens
}

func tokenJaccard(a, b map[string]struct{}) float64 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	intersection := 0
	for token := range a {
		if _, ok := b[token]; ok {
			intersection++
		}
	}
	return float64(intersection) / float64(len(a)+len(b)-intersection)
}

func memoryCandidateAlreadyVerified(ctx context.Context, ledger SharedMemoryStore, owner, subject, statement string) (bool, error) {
	if ledger == nil {
		return false, nil
	}
	resp, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID: nextLane1MemoryRequestID("candidate-dedup"), OwnerID: owner, Actor: "assistant:lane1",
		DeviceID: "assistant-core", Purpose: "assistant_context", ModelRoute: defaultLane1MemoryRoute,
		Keyword: subject, IncludeUnverified: boolPointer(false), MaxItems: 30, MaxChars: 12000,
	})
	if err != nil {
		return false, err
	}
	want := normalizeCandidateText(subject + " " + statement)
	for _, item := range resp.Items {
		if item.VerificationState != contracts.VerifyUserVerified {
			continue
		}
		if normalizeCandidateText(item.Subject+" "+item.ContentBody) == want {
			return true, nil
		}
	}
	return false, nil
}

func memoryCandidateError(format string, args ...any) error {
	return fmt.Errorf(format, args...)
}
