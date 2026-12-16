package dreaming

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/internal/memory"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	DefaultMinInterval = 24 * time.Hour
	DefaultMinSignals  = 5
)

// EngineConfig configures the 4-phase Dreaming consolidation engine.
type EngineConfig struct {
	MinInterval            time.Duration
	MinSignals             int
	MaxIndexLines          int
	NowFunc                func() time.Time
	Logger                 *slog.Logger
	WatermarkSource        string   // Empty uses the default episodic cursor.
	VolatileScopes         []string // Scopes that trigger immediate consolidation on any signal.
	FailureStreakThreshold int      // Failed task_outcome signals required to trigger early dreaming (default 2).
	MaxActiveWikiBytes     int      // Optional active statement byte ceiling to prevent wiki bloat (0 disables).
}

// RunOptions controls a single Dreaming execution.
type RunOptions struct {
	Force          bool
	DreamRunID     string
	SourceSignalID string // Reuse a completed or skipped run for this signal.
}

// RunResult reports the dream run outcome, emitted proposals, executed phase sequence, and wiki audit.
type RunResult struct {
	Run       contracts.DreamRun              `json:"run"`
	Proposals []contracts.ImprovementProposal `json:"proposals,omitempty"`
	Phases    []string                        `json:"phases"`
	Audit     WikiAudit                       `json:"audit,omitempty"`
}

// Engine orchestrates Anthropic Dreaming / AutoDream-inspired 4-phase memory consolidation:
//  1. Orient
//  2. Gather Signal (with gating thresholds)
//  3. Consolidate (with hard governance + human_edit invariants)
//  4. Prune & Atomic Swap (with snapshot & automatic restore on any failure)
type Engine struct {
	store        *memory.HybridStore
	episodic     EpisodicSource
	consolidator Consolidator
	cfg          EngineConfig
}

// NewEngine wires a HybridStore, read-only EpisodicSource, and Consolidator into a Dreaming Engine.
func NewEngine(store *memory.HybridStore, episodic EpisodicSource, consolidator Consolidator, cfg EngineConfig) (*Engine, error) {
	if store == nil {
		return nil, errors.New("hybrid memory store is required")
	}
	if episodic == nil {
		return nil, errors.New("read-only episodic source is required")
	}
	if consolidator == nil {
		consolidator = NewRuleConsolidator()
	}
	if cfg.MinInterval <= 0 {
		cfg.MinInterval = DefaultMinInterval
	}
	if cfg.MinSignals <= 0 {
		cfg.MinSignals = DefaultMinSignals
	}
	if cfg.MaxIndexLines <= 0 {
		cfg.MaxIndexLines = memory.DefaultMaxIndexLines
	}
	if cfg.NowFunc == nil {
		cfg.NowFunc = func() time.Time { return time.Now().UTC() }
	}
	return &Engine{
		store:        store,
		episodic:     episodic,
		consolidator: consolidator,
		cfg:          cfg,
	}, nil
}

// recoverIncompleteRuns unwinds interrupted runs newest first. Keep each
// reservation running until its structured and materialized state agree.
func (e *Engine) recoverIncompleteRuns(ctx context.Context, runs []contracts.DreamRun) error {
	for i := len(runs) - 1; i >= 0; i-- {
		r := runs[i]
		if r.Status != "running" {
			continue
		}
		_, restoreErr := e.store.RestoreSnapshot(ctx, r.ID)
		if restoreErr != nil && !errors.Is(restoreErr, memory.ErrSnapshotNotFound) {
			return restoreErr
		}
		if err := e.store.DeleteProposalsForRun(ctx, r.ID); err != nil {
			return err
		}
		if restoreErr == nil {
			if err := e.store.Materialize(ctx, e.cfg.MaxIndexLines); err != nil {
				return err
			}
		}
		r.Status = "failed"
		r.Error = "recovered after interrupted run"
		r.WatermarkTo = time.Time{}
		r.EntriesUpdated = 0
		r.EntriesPruned = 0
		r.ProposalsCount = 0
		r.FinishedAt = e.cfg.NowFunc().UTC()
		if err := e.store.SaveDreamRun(ctx, r); err != nil {
			return err
		}
	}
	return nil
}

// Run executes the 4 explicit dreaming phases.
func (e *Engine) Run(ctx context.Context, opts RunOptions) (RunResult, error) {
	unlock, err := e.store.LockDreamWorkspace(ctx)
	if err != nil {
		return RunResult{}, fmt.Errorf("lock dream workspace: %w", err)
	}
	defer unlock()

	runs, err := e.store.ListDreamRuns(ctx)
	if err != nil {
		return RunResult{}, err
	}
	if err := e.recoverIncompleteRuns(ctx, runs); err != nil {
		return RunResult{}, fmt.Errorf("recover incomplete dream runs: %w", err)
	}
	if opts.SourceSignalID != "" {
		for _, run := range slices.Backward(runs) {
			if run.SourceSignalID != opts.SourceSignalID || (run.Status != "completed" && run.Status != "skipped") {
				continue
			}
			if run.Status == "skipped" {
				return RunResult{Run: run}, nil
			}
			proposals, err := e.store.ListProposals(ctx)
			if err != nil {
				return RunResult{}, err
			}
			proposals = slices.DeleteFunc(proposals, func(p contracts.ImprovementProposal) bool { return p.DreamRunID != run.ID })
			return RunResult{Run: run, Proposals: proposals}, nil
		}
	}

	now := e.cfg.NowFunc().UTC()
	runID := strings.TrimSpace(opts.DreamRunID)
	if runID == "" {
		runID = newRunID(now)
	}

	res := RunResult{
		Run: contracts.DreamRun{
			ID:             runID,
			StartedAt:      now,
			SourceSignalID: opts.SourceSignalID,
		},
	}
	res.Run.Status = "running"
	if err := e.store.ReserveDreamRun(ctx, res.Run); err != nil {
		return res, fmt.Errorf("reserve dream run %q: %w", runID, err)
	}

	// =========================================================================
	// Phase 1: Orient — read compact INDEX.md, active metadata, and watermark.
	// =========================================================================
	res.Phases = append(res.Phases, "orient")
	watermark, err := e.store.GetSourceWatermark(ctx, e.cfg.WatermarkSource)
	if err != nil {
		return e.failRun(ctx, res, fmt.Errorf("orient: get watermark: %w", err))
	}
	res.Run.WatermarkFrom = watermark
	res.Run.WatermarkTo = watermark

	indexSummary, err := readBoundedFile(e.store.IndexPath(), 64<<10)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return e.failRun(ctx, res, fmt.Errorf("orient: read INDEX.md: %w", err))
	}

	activeEntries, err := e.store.ListActive(ctx, now)
	if err != nil {
		return e.failRun(ctx, res, fmt.Errorf("orient: list active entries: %w", err))
	}

	// =========================================================================
	// Phase 2: Gather Signal — read-only delta extraction + threshold gating.
	// =========================================================================
	res.Phases = append(res.Phases, "gather_signal")
	var signals []EpisodicEvent
	if source, ok := e.episodic.(BoundedEpisodicSource); ok {
		signals, err = source.ListSignalsThrough(ctx, watermark, now)
	} else {
		signals, err = e.episodic.ListSignalsSince(ctx, watermark)
	}
	if err != nil {
		return e.failRun(ctx, res, fmt.Errorf("gather_signal: list signals: %w", err))
	}
	expiredEntries, err := e.store.ListExpiredActive(ctx, now)
	if err != nil {
		return e.failRun(ctx, res, fmt.Errorf("gather_signal: list expired entries: %w", err))
	}
	res.Run.SignalsScanned = len(signals)

	shouldRun, triggerReason := EvaluateDreamTrigger(opts.Force, watermark, now, signals, expiredEntries, e.cfg)
	brokenLinks := AuditWikiLinks(activeEntries)
	preBytes := ComputeActiveWikiBytes(activeEntries)
	res.Audit = WikiAudit{
		TriggerReason:    triggerReason,
		ActiveEntries:    len(activeEntries),
		TotalActiveBytes: preBytes,
		BrokenLinks:      brokenLinks,
	}
	if !shouldRun {
		res.Run.Status = "skipped"
		res.Run.FinishedAt = e.cfg.NowFunc().UTC()
		if err := e.store.SaveDreamRun(ctx, res.Run); err != nil {
			return e.failRun(ctx, res, fmt.Errorf("record skipped dream run: %w", err))
		}
		e.logInfo("dream cycle skipped", "dream_run_id", runID, "signals_scanned", len(signals), "trigger_reason", triggerReason)
		return res, nil
	}

	// =========================================================================
	// Phase 3: Consolidate — transform signals & enforce hard safety invariants.
	// =========================================================================
	res.Phases = append(res.Phases, "consolidate")
	plan, err := e.consolidate(ctx, ConsolidationInput{
		DreamRunID:     runID,
		IndexSummary:   indexSummary,
		ActiveEntries:  activeEntries,
		Signals:        signals,
		ExpiredEntries: expiredEntries,
		BrokenLinks:    brokenLinks,
		Now:            now,
	})
	if err != nil {
		return e.failRun(ctx, res, fmt.Errorf("consolidate: %w", err))
	}

	validatedPlan, err := e.enforcePlanInvariants(ctx, runID, now, plan)
	if err != nil {
		return e.failRun(ctx, res, err)
	}
	if e.cfg.MaxActiveWikiBytes > 0 {
		projectedBytes := ProjectActiveWikiBytes(activeEntries, validatedPlan.Mutations)
		if projectedBytes > e.cfg.MaxActiveWikiBytes && projectedBytes > preBytes {
			return e.failRun(ctx, res, fmt.Errorf("%w: projected %d bytes > limit %d bytes (pre=%d)", ErrWikiBloatLimitExceeded, projectedBytes, e.cfg.MaxActiveWikiBytes, preBytes))
		}
	}

	// =========================================================================
	// Phase 4: Prune & Atomic Swap — snapshot, apply, stage, validate, swap.
	// =========================================================================
	res.Phases = append(res.Phases, "prune_and_swap")
	if _, err := e.store.Snapshot(ctx, runID); err != nil {
		return e.failRun(ctx, res, fmt.Errorf("prune_and_swap: capture snapshot: %w", err))
	}

	materialized := false
	rollbackOnErr := func(cause error) (RunResult, error) {
		cleanupCtx := context.WithoutCancel(ctx)
		cleanupFailed := false
		if _, restoreErr := e.store.RestoreSnapshot(cleanupCtx, runID); restoreErr != nil {
			cleanupFailed = true
			cause = errors.Join(cause, fmt.Errorf("restore snapshot: %w", restoreErr))
		} else {
			res.Run.WatermarkTo = time.Time{}
			res.Run.EntriesUpdated = 0
			res.Run.EntriesPruned = 0
			res.Run.ProposalsCount = 0
			res.Proposals = nil
			if materialized {
				if err := e.store.Materialize(cleanupCtx, e.cfg.MaxIndexLines); err != nil {
					cleanupFailed = true
					cause = errors.Join(cause, fmt.Errorf("rematerialize restored workspace: %w", err))
				}
			}
		}
		if err := e.store.DeleteProposalsForRun(cleanupCtx, runID); err != nil {
			cleanupFailed = true
			cause = errors.Join(cause, fmt.Errorf("delete failed run proposals: %w", err))
		}
		if cleanupFailed {
			// Keep persisted run status as "running" so the next Run retries recovery.
			res.Run.Status = "running"
			res.Run.Error = cause.Error()
			_ = e.store.SaveDreamRun(cleanupCtx, res.Run)
			return res, cause
		}
		return e.failRun(ctx, res, cause)
	}

	entriesUpdated := 0
	entriesPruned := 0

	for _, m := range validatedPlan.Mutations {
		switch m.Action {
		case "upsert":
			entry := m.Entry
			entry.DreamRunID = runID
			entry.Source = contracts.MemorySourceDream
			if _, err := e.store.Upsert(ctx, entry); err != nil {
				return rollbackOnErr(fmt.Errorf("prune_and_swap: apply upsert: %w", err))
			}
			entriesUpdated++
		case "supersede":
			replacement := m.Entry
			replacement.DreamRunID = runID
			replacement.Source = contracts.MemorySourceDream
			if _, _, err := e.store.Supersede(ctx, m.TargetID, replacement); err != nil {
				return rollbackOnErr(fmt.Errorf("prune_and_swap: apply supersede %q: %w", m.TargetID, err))
			}
			entriesUpdated++
		case "retract":
			if _, err := e.store.Retract(ctx, m.TargetID, m.RetractReason); err != nil {
				return rollbackOnErr(fmt.Errorf("prune_and_swap: apply retract %q: %w", m.TargetID, err))
			}
			entriesPruned++
		default:
			return rollbackOnErr(fmt.Errorf("%w: unsupported action %q", ErrInvalidMutation, m.Action))
		}
	}

	newWatermark := computeNewWatermark(watermark, signals, now)
	if err := e.store.SetSourceWatermark(ctx, e.cfg.WatermarkSource, newWatermark); err != nil {
		return rollbackOnErr(fmt.Errorf("prune_and_swap: advance watermark: %w", err))
	}

	// Stage, validate invariants (including maxIndexLines), and atomically swap Markdown workspace.
	if err := e.store.Materialize(ctx, e.cfg.MaxIndexLines); err != nil {
		return rollbackOnErr(fmt.Errorf("prune_and_swap: materialize workspace: %w", err))
	}
	materialized = true

	for i := range validatedPlan.Proposals {
		if err := e.store.SaveProposal(ctx, validatedPlan.Proposals[i]); err != nil {
			return rollbackOnErr(fmt.Errorf("prune_and_swap: save proposal: %w", err))
		}
	}

	if postActive, perr := e.store.ListActive(ctx, now); perr == nil {
		res.Audit.ActiveEntries = len(postActive)
		res.Audit.TotalActiveBytes = ComputeActiveWikiBytes(postActive)
		res.Audit.BrokenLinks = AuditWikiLinks(postActive)
	}

	res.Run.WatermarkTo = newWatermark
	res.Run.EntriesUpdated = entriesUpdated
	res.Run.EntriesPruned = entriesPruned
	res.Run.ProposalsCount = len(validatedPlan.Proposals)
	res.Run.Status = "completed"
	res.Run.FinishedAt = e.cfg.NowFunc().UTC()
	res.Proposals = validatedPlan.Proposals

	if err := e.store.SaveDreamRun(ctx, res.Run); err != nil {
		return rollbackOnErr(fmt.Errorf("prune_and_swap: record dream run: %w", err))
	}

	e.logInfo("dream cycle completed",
		"dream_run_id", runID,
		"trigger_reason", triggerReason,
		"signals_scanned", res.Run.SignalsScanned,
		"entries_updated", res.Run.EntriesUpdated,
		"entries_pruned", res.Run.EntriesPruned,
		"proposals", res.Run.ProposalsCount,
		"broken_links", len(res.Audit.BrokenLinks),
	)
	return res, nil
}

// Rollback restores the exact pre-dream memory state from the snapshot keyed by dreamRunID
// and re-materializes INDEX.md and scopes/*.md.
func (e *Engine) Rollback(ctx context.Context, dreamRunID string) (memory.Snapshot, error) {
	unlock, err := e.store.LockDreamWorkspace(ctx)
	if err != nil {
		return memory.Snapshot{}, fmt.Errorf("lock dream workspace: %w", err)
	}
	defer unlock()

	snap, err := e.store.RestoreSnapshot(ctx, dreamRunID)
	if err != nil {
		return memory.Snapshot{}, fmt.Errorf("rollback restore snapshot %q: %w", dreamRunID, err)
	}
	if err := e.store.Materialize(ctx, e.cfg.MaxIndexLines); err != nil {
		return memory.Snapshot{}, fmt.Errorf("rollback rematerialize %q: %w", dreamRunID, err)
	}
	if run, err := e.store.GetDreamRun(ctx, dreamRunID); err == nil {
		run.Status = "rolled_back"
		run.FinishedAt = e.cfg.NowFunc().UTC()
		_ = e.store.SaveDreamRun(ctx, run)
	}
	e.logInfo("dream cycle rolled back", "dream_run_id", dreamRunID)
	return snap, nil
}

func (e *Engine) enforcePlanInvariants(ctx context.Context, runID string, now time.Time, plan ConsolidationPlan) (ConsolidationPlan, error) {
	var safePlan ConsolidationPlan

	// 1. Validate every proposal against hard Tier C / Tier B governance invariants.
	for i, p := range plan.Proposals {
		if strings.TrimSpace(p.ID) == "" {
			p.ID = fmt.Sprintf("prop-%s-%03d", runID, i+1)
		}
		p.DreamRunID = runID
		if p.CreatedAt.IsZero() {
			p.CreatedAt = now
		}

		// Force effective tier escalation before validation so misclassified Tier C targets cannot sneak through.
		effectiveTier := ClassifyTier(p.Target, p.Tier)
		if effectiveTier == contracts.TierHumanApproval && p.Applied {
			return ConsolidationPlan{}, fmt.Errorf("%w: proposal %q targeting %q", ErrTierCAutoApplyRefused, p.ID, p.Target)
		}
		p.Tier = effectiveTier
		if err := ValidateProposal(p); err != nil {
			return ConsolidationPlan{}, err
		}
		safePlan.Proposals = append(safePlan.Proposals, p)
	}

	// 2. Validate every mutation and enforce hard human_edit protection & provenance checks.
	for _, m := range plan.Mutations {
		switch m.Action {
		case "upsert", "supersede":
			if strings.TrimSpace(m.Entry.Statement) == "" {
				return ConsolidationPlan{}, fmt.Errorf("%w: empty statement in %s", ErrInvalidMutation, m.Action)
			}
			if err := memory.ValidateScope(m.Entry.Scope); err != nil {
				return ConsolidationPlan{}, fmt.Errorf("%w: %v", ErrInvalidMutation, err)
			}
			if m.Action == "supersede" && strings.TrimSpace(m.TargetID) == "" {
				return ConsolidationPlan{}, fmt.Errorf("%w: supersede requires target_id", ErrInvalidMutation)
			}

			// Check if target entry is an active authoritative human_edit.
			checkID := m.TargetID
			if checkID == "" {
				checkID = m.Entry.ID
			}
			if checkID != "" {
				if existing, err := e.store.Get(ctx, checkID); err == nil {
					if existing.Source == contracts.MemorySourceHumanEdit && existing.Status == contracts.MemoryActive {
						// Never silently override human_edit; emit pending Tier C proposal instead.
						safePlan.Proposals = append(safePlan.Proposals, contracts.ImprovementProposal{
							ID:          fmt.Sprintf("prop-%s-human-%d", runID, len(safePlan.Proposals)+1),
							DreamRunID:  runID,
							Tier:        contracts.TierHumanApproval,
							Target:      "memory:" + existing.ID,
							Description: fmt.Sprintf("Blocked automated overwrite of authoritative human_edit entry %q", existing.ID),
							Diff:        fmt.Sprintf("- %s\n+ %s", existing.Statement, m.Entry.Statement),
							Evidence:    append([]string(nil), m.Entry.EvidenceRefs...),
							Applied:     false,
							CreatedAt:   now,
						})
						continue
					}
				}
			}
			safePlan.Mutations = append(safePlan.Mutations, m)

		case "retract":
			if strings.TrimSpace(m.TargetID) == "" {
				return ConsolidationPlan{}, fmt.Errorf("%w: retract requires target_id", ErrInvalidMutation)
			}
			if existing, err := e.store.Get(ctx, m.TargetID); err == nil {
				if existing.Source == contracts.MemorySourceHumanEdit && existing.Status == contracts.MemoryActive {
					safePlan.Proposals = append(safePlan.Proposals, contracts.ImprovementProposal{
						ID:          fmt.Sprintf("prop-%s-human-%d", runID, len(safePlan.Proposals)+1),
						DreamRunID:  runID,
						Tier:        contracts.TierHumanApproval,
						Target:      "memory:" + existing.ID,
						Description: fmt.Sprintf("Blocked automated retraction of authoritative human_edit entry %q", existing.ID),
						Diff:        fmt.Sprintf("- %s", existing.Statement),
						Evidence:    append([]string(nil), existing.EvidenceRefs...),
						Applied:     false,
						CreatedAt:   now,
					})
					continue
				}
			}
			safePlan.Mutations = append(safePlan.Mutations, m)

		default:
			return ConsolidationPlan{}, fmt.Errorf("%w: unsupported action %q", ErrInvalidMutation, m.Action)
		}
	}

	return safePlan, nil
}

func (e *Engine) failRun(ctx context.Context, res RunResult, err error) (RunResult, error) {
	res.Run.Status = "failed"
	res.Run.Error = err.Error()
	res.Run.FinishedAt = e.cfg.NowFunc().UTC()
	cleanupCtx := context.WithoutCancel(ctx)
	if saveRunErr := e.store.SaveDreamRun(cleanupCtx, res.Run); saveRunErr != nil {
		err = errors.Join(err, fmt.Errorf("save failed dream run: %w", saveRunErr))
	}
	e.logError("dream cycle failed", "dream_run_id", res.Run.ID, "error", err.Error())
	return res, err
}

func (e *Engine) logInfo(msg string, args ...any) {
	if e.cfg.Logger != nil {
		e.cfg.Logger.Info(msg, args...)
	}
}

func (e *Engine) logError(msg string, args ...any) {
	if e.cfg.Logger != nil {
		e.cfg.Logger.Error(msg, args...)
	}
}

func computeNewWatermark(prev time.Time, signals []EpisodicEvent, now time.Time) time.Time {
	wm := prev
	for _, sig := range signals {
		if sig.EmittedAt.After(wm) {
			wm = sig.EmittedAt.UTC()
		}
	}
	if now.After(wm) {
		wm = now.UTC()
	}
	return wm
}

func readBoundedFile(path string, maxBytes int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	buf := make([]byte, maxBytes)
	n, err := f.Read(buf)
	if err != nil && n == 0 {
		return "", err
	}
	return string(buf[:n]), nil
}

func newRunID(now time.Time) string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("dream-%s", now.UTC().Format("20060102T150405Z"))
	}
	return fmt.Sprintf("dream-%s-%s", now.UTC().Format("20060102T150405Z"), hex.EncodeToString(b[:]))
}
