package assistant

import (
	"math"
	"sort"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	DefaultMemoryDecayHalfLifeDays = 45.0
	MinMemoryDecayHalfLifeDays     = 7.0
	MaxMemoryDecayHalfLifeDays     = 365.0

	DefaultMemoryDecayFloor = 0.35
	MinMemoryDecayFloor     = 0.10
	MaxMemoryDecayFloor     = 1.00

	MemorySortRelevance     = "relevance"
	MemorySortDecayWeighted = "decay_weighted"
	MemorySortNewest        = "newest"
)

// ClampMemoryDecayParams normalizes half-life days (7..365, default 45) and floor (0.1..1.0, default 0.35).
func ClampMemoryDecayParams(halfLifeDays, floor float64) (float64, float64) {
	if halfLifeDays <= 0 || math.IsNaN(halfLifeDays) || math.IsInf(halfLifeDays, 0) {
		halfLifeDays = DefaultMemoryDecayHalfLifeDays
	}
	if halfLifeDays < MinMemoryDecayHalfLifeDays {
		halfLifeDays = MinMemoryDecayHalfLifeDays
	}
	if halfLifeDays > MaxMemoryDecayHalfLifeDays {
		halfLifeDays = MaxMemoryDecayHalfLifeDays
	}
	if floor <= 0 || math.IsNaN(floor) || math.IsInf(floor, 0) {
		floor = DefaultMemoryDecayFloor
	}
	if floor < MinMemoryDecayFloor {
		floor = MinMemoryDecayFloor
	}
	if floor > MaxMemoryDecayFloor {
		floor = MaxMemoryDecayFloor
	}
	return halfLifeDays, floor
}

// MemoryDecayWeight computes a smooth recency decay weight in [floor, 1.0].
// Pinned memories are immune to decay and always return 1.0.
func MemoryDecayWeight(pinned bool, eventAt *time.Time, recordedAt, atTime time.Time, halfLifeDays, floor float64) float64 {
	if pinned {
		return 1.0
	}
	halfLifeDays, floor = ClampMemoryDecayParams(halfLifeDays, floor)
	if atTime.IsZero() {
		atTime = time.Now().UTC()
	} else {
		atTime = atTime.UTC()
	}
	ref := recordedAt.UTC()
	if eventAt != nil && !eventAt.IsZero() && !eventAt.UTC().After(atTime) {
		ref = eventAt.UTC()
	}
	if ref.IsZero() || !ref.Before(atTime) {
		return 1.0
	}
	ageDays := atTime.Sub(ref).Hours() / 24.0
	if ageDays < 0 {
		ageDays = 0
	}
	return floor + (1.0-floor)*math.Pow(0.5, ageDays/halfLifeDays)
}

// VerificationDecayWeight maps canonical VerificationState values to deterministic ranking weights.
func VerificationDecayWeight(state contracts.VerificationState) float64 {
	switch state {
	case contracts.VerifyUserVerified:
		return 1.0
	case contracts.VerifyObserved:
		return 0.9
	case contracts.VerifyImported:
		return 0.8
	case contracts.VerifyInferred:
		return 0.7
	default:
		return 0.5
	}
}

type rankedMemoryClaim struct {
	claim contracts.SharedMemoryClaim
	match int // 2 = literal substring grep match, 1 = token match, 0 = browse
	score float64
}

func rankEligibleMemoryClaims(
	candidates []rankedMemoryClaim,
	queryTokens []string,
	sortMode string,
	atTime time.Time,
	halfLifeDays, floor float64,
) {
	if len(candidates) <= 1 {
		return
	}
	mode := strings.ToLower(strings.TrimSpace(sortMode))
	halfLifeDays, floor = ClampMemoryDecayParams(halfLifeDays, floor)

	if mode == MemorySortNewest {
		sort.Slice(candidates, func(i, j int) bool {
			a, b := candidates[i], candidates[j]
			if a.claim.Pinned != b.claim.Pinned {
				return a.claim.Pinned
			}
			if !a.claim.RecordedAt.Equal(b.claim.RecordedAt) {
				return a.claim.RecordedAt.After(b.claim.RecordedAt)
			}
			if a.claim.CurrentRevision != b.claim.CurrentRevision {
				return a.claim.CurrentRevision > b.claim.CurrentRevision
			}
			return a.claim.MemoryID < b.claim.MemoryID
		})
		return
	}

	if len(queryTokens) > 0 {
		docFreq := make(map[string]int)
		totalLen := 0
		for _, candidate := range candidates {
			tokens := strings.Fields(candidate.claim.SearchTokens)
			totalLen += len(tokens)
			seen := make(map[string]struct{}, len(tokens))
			for _, token := range tokens {
				seen[token] = struct{}{}
			}
			for token := range seen {
				docFreq[token]++
			}
		}
		avgLen := float64(totalLen) / float64(max(len(candidates), 1))
		for i := range candidates {
			bm25 := ScoreBilingualBM25(queryTokens, strings.Fields(candidates[i].claim.SearchTokens), docFreq, len(candidates), avgLen)
			if mode == MemorySortDecayWeighted {
				matchBoost := 1.0
				if candidates[i].match == 2 {
					matchBoost = 1.15
				}
				decay := MemoryDecayWeight(candidates[i].claim.Pinned, candidates[i].claim.EventAt, candidates[i].claim.RecordedAt, atTime, halfLifeDays, floor)
				candidates[i].score = bm25 * matchBoost * decay
			} else {
				candidates[i].score = bm25
			}
		}
		sort.Slice(candidates, func(i, j int) bool {
			a, b := candidates[i], candidates[j]
			if a.claim.Pinned != b.claim.Pinned {
				return a.claim.Pinned
			}
			if a.score != b.score {
				return a.score > b.score
			}
			if verificationRank(a.claim.VerificationState) != verificationRank(b.claim.VerificationState) {
				return verificationRank(a.claim.VerificationState) > verificationRank(b.claim.VerificationState)
			}
			if !a.claim.RecordedAt.Equal(b.claim.RecordedAt) {
				return a.claim.RecordedAt.After(b.claim.RecordedAt)
			}
			if a.claim.CurrentRevision != b.claim.CurrentRevision {
				return a.claim.CurrentRevision > b.claim.CurrentRevision
			}
			return a.claim.MemoryID < b.claim.MemoryID
		})
		return
	}

	if mode == MemorySortDecayWeighted {
		for i := range candidates {
			decay := MemoryDecayWeight(candidates[i].claim.Pinned, candidates[i].claim.EventAt, candidates[i].claim.RecordedAt, atTime, halfLifeDays, floor)
			candidates[i].score = VerificationDecayWeight(candidates[i].claim.VerificationState) * decay
		}
		sort.Slice(candidates, func(i, j int) bool {
			a, b := candidates[i], candidates[j]
			if a.claim.Pinned != b.claim.Pinned {
				return a.claim.Pinned
			}
			if a.score != b.score {
				return a.score > b.score
			}
			if !a.claim.RecordedAt.Equal(b.claim.RecordedAt) {
				return a.claim.RecordedAt.After(b.claim.RecordedAt)
			}
			if a.claim.CurrentRevision != b.claim.CurrentRevision {
				return a.claim.CurrentRevision > b.claim.CurrentRevision
			}
			return a.claim.MemoryID < b.claim.MemoryID
		})
		return
	}

	// Legacy default browse ordering: pinned DESC, verificationRank DESC, recorded_at DESC, revision DESC, memory_id ASC.
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		if a.claim.Pinned != b.claim.Pinned {
			return a.claim.Pinned
		}
		if verificationRank(a.claim.VerificationState) != verificationRank(b.claim.VerificationState) {
			return verificationRank(a.claim.VerificationState) > verificationRank(b.claim.VerificationState)
		}
		if !a.claim.RecordedAt.Equal(b.claim.RecordedAt) {
			return a.claim.RecordedAt.After(b.claim.RecordedAt)
		}
		if a.claim.CurrentRevision != b.claim.CurrentRevision {
			return a.claim.CurrentRevision > b.claim.CurrentRevision
		}
		return a.claim.MemoryID < b.claim.MemoryID
	})
}
