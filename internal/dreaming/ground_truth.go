package dreaming

import (
	"context"
	"strings"
	"sync"
	"time"
)

const (
	DefaultGroundTruthLimit = 6
	MaxGroundTruthLimit     = 12
)

// GroundTruthRecord is a read-only, secret-scrubbed snippet from Layer 1 raw history
// (conversation transcripts or task events) used to verify or refute curated memories.
type GroundTruthRecord struct {
	Ref       string    `json:"ref"`
	Kind      string    `json:"kind"` // "conversation_turn" | "task_event"
	Timestamp time.Time `json:"timestamp"`
	Scope     string    `json:"scope,omitempty"`
	Summary   string    `json:"summary"`
}

// GroundTruthSource provides strictly read-only lookup over raw conversation transcripts
// and task execution events so Dreaming and dual-track search can verify ground truth
// instead of compounding stale summaries ("Mt. Moon" error persistence).
type GroundTruthSource interface {
	SearchTranscripts(ctx context.Context, query string, since time.Time, limit int) ([]GroundTruthRecord, error)
	SearchTaskEvents(ctx context.Context, query string, since time.Time, limit int) ([]GroundTruthRecord, error)
}

// StaticGroundTruthSource is an in-memory read-only GroundTruthSource for unit tests.
type StaticGroundTruthSource struct {
	mu          sync.RWMutex
	transcripts []GroundTruthRecord
	taskEvents  []GroundTruthRecord
}

// NewStaticGroundTruthSource constructs a StaticGroundTruthSource preloaded with records.
func NewStaticGroundTruthSource(transcripts, taskEvents []GroundTruthRecord) *StaticGroundTruthSource {
	return &StaticGroundTruthSource{
		transcripts: append([]GroundTruthRecord(nil), transcripts...),
		taskEvents:  append([]GroundTruthRecord(nil), taskEvents...),
	}
}

func (s *StaticGroundTruthSource) SearchTranscripts(ctx context.Context, query string, since time.Time, limit int) ([]GroundTruthRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return filterStaticGroundTruth(s.transcripts, query, since, limit), nil
}

func (s *StaticGroundTruthSource) SearchTaskEvents(ctx context.Context, query string, since time.Time, limit int) ([]GroundTruthRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return filterStaticGroundTruth(s.taskEvents, query, since, limit), nil
}

func clampGroundTruthLimit(limit int) int {
	if limit <= 0 {
		return DefaultGroundTruthLimit
	}
	if limit > MaxGroundTruthLimit {
		return MaxGroundTruthLimit
	}
	return limit
}

func filterStaticGroundTruth(records []GroundTruthRecord, query string, since time.Time, limit int) []GroundTruthRecord {
	lim := clampGroundTruthLimit(limit)
	q := strings.ToLower(strings.TrimSpace(query))
	tokens := strings.Fields(q)
	out := make([]GroundTruthRecord, 0, lim)
	for i := len(records) - 1; i >= 0 && len(out) < lim; i-- {
		r := records[i]
		if !since.IsZero() && !r.Timestamp.IsZero() && r.Timestamp.Before(since) {
			continue
		}
		if len(tokens) > 0 {
			hay := strings.ToLower(r.Ref + " " + r.Scope + " " + r.Summary)
			matched := true
			for _, tok := range tokens {
				if !strings.Contains(hay, tok) {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
		}
		out = append(out, r)
	}
	return out
}
