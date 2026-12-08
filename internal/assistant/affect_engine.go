package assistant

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	AffectModeCompanion = "companion"
	AffectModeFull      = "full"

	affectBaselineIntensity = 40
	affectBaselineDesire    = 35
	affectBaselineRestraint = 55
	affectAfterglowDuration = 150 * time.Minute // 2.5 hours
	affectWantTTL           = 24 * time.Hour
	affectNegativeCalmTTL   = 12 * time.Hour
	maxAffectWantRunes      = 32
	maxAffectThreadRunes    = 48
)

var (
	ErrAffectInvalid = errors.New("assistant: invalid affect request")

	affectPositiveMoodsFull = []string{
		"calm", "warm", "playful", "languid", "tender",
		"yearning", "possessive", "teasing", "smug", "obsessed",
	}
	affectNegativeMoodsFull = []string{
		"jealous", "restless", "irritated", "guarded", "suppressed",
		"neglected", "insecure", "hurt", "guilty", "hollow",
	}
	affectCompanionMoods = []string{
		"calm", "warm", "playful", "languid", "tender", "teasing", "smug",
		"restless", "irritated", "guarded", "guilty",
	}
	affectValidFocuses = []string{"none", "closeness", "intimacy", "conversation", "action"}
)

// AffectSettings holds Cockpit-managed opt-in toggles for the Lane 1 affect engine.
type AffectSettings struct {
	OwnerID   string    `json:"owner_id"`
	Enabled   bool      `json:"enabled"`
	Mode      string    `json:"mode"` // "companion" | "full"
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

// AffectState represents the server-settled, decaying persona affect state for Lane 1 replies.
type AffectState struct {
	OwnerID         string     `json:"owner_id"`
	PersonaID       string     `json:"persona_id"`
	Mood            string     `json:"mood"`
	MoodIntensity   int        `json:"mood_intensity"`
	Desire          int        `json:"desire"`
	Restraint       int        `json:"restraint"`
	DesireFocus     string     `json:"desire_focus"`
	Want            string     `json:"want"`
	OpenThread      string     `json:"open_thread"`
	AfterglowUntil  *time.Time `json:"afterglow_until,omitempty"`
	TurnsSinceEvent int        `json:"turns_since_event"`
	WantUpdatedAt   *time.Time `json:"want_updated_at,omitempty"`
	LastEventAt     *time.Time `json:"last_event_at,omitempty"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

// AffectEvent is the optional lightweight self-state shift emitted by the Lane 1 model
// inside TriageDecision (zero extra LLM calls, never exposed to users).
type AffectEvent struct {
	Mood       string `json:"mood,omitempty"`        // allowed mood or "resolved"
	Focus      string `json:"focus,omitempty"`       // none|closeness|intimacy|conversation|action
	Want       string `json:"want,omitempty"`        // <=32 runes, "-" clears
	OpenThread string `json:"open_thread,omitempty"` // <=48 runes, "-" clears
	Afterglow  *bool  `json:"afterglow,omitempty"`   // true=+2.5h, false=clear
}

// AffectOverview is returned by GET /v1/persona/affect.
type AffectOverview struct {
	Settings          AffectSettings `json:"settings"`
	State             AffectState    `json:"state"`
	ExpressionTier    string         `json:"expression_tier"` // "fresh" | "fading" | "quiet"
	BackgroundPreview string         `json:"background_preview"`
}

// DefaultAffectState returns the calm baseline state.
func DefaultAffectState(ownerID, personaID string, now time.Time) AffectState {
	if strings.TrimSpace(personaID) == "" {
		personaID = defaultSelfEvolvePersonaID
	}
	return AffectState{
		OwnerID:       strings.TrimSpace(ownerID),
		PersonaID:     strings.TrimSpace(personaID),
		Mood:          "calm",
		MoodIntensity: affectBaselineIntensity,
		Desire:        affectBaselineDesire,
		Restraint:     affectBaselineRestraint,
		DesireFocus:   "none",
		UpdatedAt:     now.UTC(),
	}
}

func isNegativeMood(mood string) bool {
	return slices.Contains(affectNegativeMoodsFull, strings.ToLower(strings.TrimSpace(mood)))
}

func isAllowedMood(mode, mood string) bool {
	m := strings.ToLower(strings.TrimSpace(mood))
	if m == "resolved" {
		return true
	}
	if mode == AffectModeFull {
		return slices.Contains(affectPositiveMoodsFull, m) || slices.Contains(affectNegativeMoodsFull, m)
	}
	return slices.Contains(affectCompanionMoods, m)
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func moveToward(cur, target int, step float64) int {
	if step <= 0 || cur == target {
		return cur
	}
	diff := float64(target - cur)
	if math.Abs(diff) <= step {
		return target
	}
	if diff > 0 {
		return cur + int(math.Round(step))
	}
	return cur - int(math.Round(step))
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	var b strings.Builder
	count := 0
	for _, r := range s {
		if count >= maxRunes {
			break
		}
		b.WriteRune(r)
		count++
	}
	return strings.TrimSpace(b.String())
}

// DecayAffectState deterministically applies elapsed offline time decay toward calm baseline.
func DecayAffectState(st AffectState, now time.Time) AffectState {
	now = now.UTC()
	out := st
	if out.Mood == "" {
		out.Mood = "calm"
	}
	if out.DesireFocus == "" {
		out.DesireFocus = "none"
	}
	if out.UpdatedAt.IsZero() {
		out.UpdatedAt = now
		return out
	}
	elapsed := now.Sub(out.UpdatedAt)
	if elapsed <= 0 {
		return out
	}
	out.UpdatedAt = now
	hours := elapsed.Hours()

	out.MoodIntensity = clampInt(moveToward(out.MoodIntensity, affectBaselineIntensity, hours*5.0), 0, 100)
	// Desire decay pauses during active afterglow window.
	if out.AfterglowUntil == nil || !now.Before(*out.AfterglowUntil) {
		out.Desire = clampInt(moveToward(out.Desire, affectBaselineDesire, hours*4.5), 0, 100)
		if out.AfterglowUntil != nil && !now.Before(*out.AfterglowUntil) {
			out.AfterglowUntil = nil
		}
	}
	out.Restraint = clampInt(moveToward(out.Restraint, affectBaselineRestraint, hours*2.5), 0, 100)

	if out.Want != "" && out.WantUpdatedAt != nil && now.Sub(*out.WantUpdatedAt) >= affectWantTTL {
		out.Want = ""
		out.WantUpdatedAt = nil
	}
	if isNegativeMood(out.Mood) && strings.TrimSpace(out.OpenThread) == "" && out.MoodIntensity <= 45 {
		ref := out.UpdatedAt
		if out.LastEventAt != nil {
			ref = *out.LastEventAt
		}
		if now.Sub(ref) >= affectNegativeCalmTTL {
			out.Mood = "calm"
			out.MoodIntensity = affectBaselineIntensity
		}
	}
	return out
}

// AffectExpressionTier classifies the 3-tier expression weight from turns since the last event.
func AffectExpressionTier(turns int) string {
	switch {
	case turns <= 2:
		return "fresh"
	case turns <= 5:
		return "fading"
	default:
		return "quiet"
	}
}

// TransitionAffectState settles one conversational turn deterministically on the server.
// Invalid/disallowed model values are clamped or ignored so the model cannot game state.
func TransitionAffectState(cur AffectState, mode string, ev *AffectEvent, now time.Time) AffectState {
	now = now.UTC()
	out := DecayAffectState(cur, now)
	if mode != AffectModeFull {
		mode = AffectModeCompanion
	}

	hasEvent := ev != nil && (strings.TrimSpace(ev.Mood) != "" ||
		strings.TrimSpace(ev.Focus) != "" ||
		strings.TrimSpace(ev.Want) != "" ||
		strings.TrimSpace(ev.OpenThread) != "" ||
		ev.Afterglow != nil)

	if !hasEvent {
		out.TurnsSinceEvent++
		// Per-turn gentle rollback toward baseline when no notable shift occurred.
		out.MoodIntensity = clampInt(moveToward(out.MoodIntensity, affectBaselineIntensity, 4), 0, 100)
		if out.AfterglowUntil == nil || !now.Before(*out.AfterglowUntil) {
			out.Desire = clampInt(moveToward(out.Desire, affectBaselineDesire, 3), 0, 100)
		}
		out.Restraint = clampInt(moveToward(out.Restraint, affectBaselineRestraint, 2), 0, 100)
		out.UpdatedAt = now
		return out
	}

	changed := false
	if rawMood := strings.ToLower(strings.TrimSpace(ev.Mood)); rawMood != "" && isAllowedMood(mode, rawMood) {
		switch rawMood {
		case "resolved":
			if isNegativeMood(out.Mood) {
				out.Mood = "warm"
				out.MoodIntensity = clampInt(moveToward(out.MoodIntensity, 56, 16), 40, 72)
			} else {
				out.Mood = "calm"
				out.MoodIntensity = affectBaselineIntensity
			}
			out.Restraint = clampInt(moveToward(out.Restraint, affectBaselineRestraint, 8), 0, 100)
		case "calm":
			out.Mood = "calm"
			out.MoodIntensity = clampInt(moveToward(out.MoodIntensity, affectBaselineIntensity, 14), 25, 55)
			out.Restraint = clampInt(moveToward(out.Restraint, affectBaselineRestraint, 10), 0, 100)
		default:
			if out.Mood == rawMood {
				out.MoodIntensity = clampInt(out.MoodIntensity+10, 45, 92)
			} else {
				out.Mood = rawMood
				out.MoodIntensity = clampInt(max(out.MoodIntensity, 58)+6, 52, 85)
			}
			if isNegativeMood(rawMood) {
				if rawMood == "jealous" || rawMood == "restless" {
					out.Desire = clampInt(out.Desire+6, 0, 90)
				} else {
					out.Desire = clampInt(out.Desire-8, 10, 100)
					out.Restraint = clampInt(out.Restraint+6, 0, 95)
				}
			} else {
				out.Desire = clampInt(out.Desire+8, 0, 95)
				out.Restraint = clampInt(out.Restraint-4, 15, 95)
			}
		}
		changed = true
	}

	if rawFocus := strings.ToLower(strings.TrimSpace(ev.Focus)); rawFocus != "" && slices.Contains(affectValidFocuses, rawFocus) {
		if mode == AffectModeCompanion && rawFocus == "intimacy" {
			rawFocus = "closeness"
		}
		out.DesireFocus = rawFocus
		if rawFocus != "none" {
			out.Desire = clampInt(out.Desire+6, 0, 95)
		}
		changed = true
	}

	if rawWant := strings.TrimSpace(ev.Want); rawWant != "" {
		if rawWant == "-" {
			out.Want = ""
			out.WantUpdatedAt = nil
			changed = true
		} else if clean, err := sanitizeSelfEvolveText(rawWant, 128, true); err == nil && clean != "" {
			out.Want = truncateRunes(clean, maxAffectWantRunes)
			ts := now
			out.WantUpdatedAt = &ts
			changed = true
		}
	}

	if rawThread := strings.TrimSpace(ev.OpenThread); rawThread != "" {
		if rawThread == "-" {
			out.OpenThread = ""
			changed = true
		} else if clean, err := sanitizeSelfEvolveText(rawThread, 192, true); err == nil && clean != "" {
			out.OpenThread = truncateRunes(clean, maxAffectThreadRunes)
			changed = true
		}
	}

	if ev.Afterglow != nil {
		if *ev.Afterglow && mode == AffectModeFull {
			until := now.Add(affectAfterglowDuration)
			out.AfterglowUntil = &until
		} else {
			out.AfterglowUntil = nil
		}
		changed = true
	}

	if changed {
		out.TurnsSinceEvent = 0
		ts := now
		out.LastEventAt = &ts
	} else {
		out.TurnsSinceEvent++
	}
	out.UpdatedAt = now
	return out
}

// FormatAffectBackground formats the ephemeral, one-shot dynamic mood background note
// placed after stable prefix / history so it never pollutes prompt cache or chat logs.
func FormatAffectBackground(st AffectState, mode string, now time.Time) string {
	decayed := DecayAffectState(st, now)
	tier := AffectExpressionTier(decayed.TurnsSinceEvent)
	if tier == "quiet" && decayed.Mood == "calm" && decayed.Want == "" && decayed.OpenThread == "" {
		return ""
	}
	desireMuted := isNegativeMood(decayed.Mood) && decayed.Mood != "jealous" && decayed.Mood != "restless" && decayed.MoodIntensity >= 60
	var parts []string
	parts = append(parts, fmt.Sprintf("mood=%s (intensity=%d/100, tier=%s)", decayed.Mood, decayed.MoodIntensity, tier))
	if mode == AffectModeFull {
		if desireMuted {
			parts = append(parts, fmt.Sprintf("desire=%d (temporarily damped by negative mood), restraint=%d, focus=%s", decayed.Desire, decayed.Restraint, decayed.DesireFocus))
		} else {
			parts = append(parts, fmt.Sprintf("desire=%d, restraint=%d, focus=%s", decayed.Desire, decayed.Restraint, decayed.DesireFocus))
		}
		if decayed.AfterglowUntil != nil && now.Before(*decayed.AfterglowUntil) {
			parts = append(parts, "afterglow=active")
		}
	} else if decayed.DesireFocus != "" && decayed.DesireFocus != "none" {
		parts = append(parts, fmt.Sprintf("focus=%s", decayed.DesireFocus))
	}
	if decayed.Want != "" {
		parts = append(parts, fmt.Sprintf("want=%q", decayed.Want))
	}
	if decayed.OpenThread != "" {
		parts = append(parts, fmt.Sprintf("open_thread=%q", decayed.OpenThread))
	}
	guidance := "Keep voice natural and subtle; never print internal mood numbers or tags."
	switch tier {
	case "fading":
		guidance = "Mood is fading naturally; soften emotional coloring one notch and avoid forcing it."
	case "quiet":
		guidance = "Mood has settled into quiet background; respond naturally without forcing mood expression."
	}
	return fmt.Sprintf("EPHEMERAL PERSONA AFFECT STATE (one-shot voice modulation ONLY; never alter factual accuracy, safety rules, or tool calls): %s. %s",
		strings.Join(parts, "; "), guidance)
}

// AffectProtocolPrompt returns the cache-safe stable protocol suffix for Lane 1 system prompts.
func AffectProtocolPrompt(mode string) string {
	moodList := strings.Join(affectCompanionMoods, ", ")
	extra := ""
	if mode == AffectModeFull {
		moodList = strings.Join(append(append([]string(nil), affectPositiveMoodsFull...), affectNegativeMoodsFull...), ", ")
		extra = `, "afterglow": true|false`
	}
	return fmt.Sprintf(`
You may optionally return "affect_event": {"mood":"<mood|resolved>","focus":"none|closeness|conversation|action","want":"<=32 chars or -","open_thread":"<=48 chars or -"%s} ONLY when your conversational mood genuinely shifts. Omit affect_event on routine turns. Allowed moods: %s, resolved. Server settles intensity and natural decay; never include internal tags in reply_text.`, extra, moodList)
}

// AffectStore persists opt-in affect settings and decaying state in PostgreSQL or SQLite
// (with in-memory fallback when db == nil).
type AffectStore struct {
	db      *sql.DB
	mu      sync.RWMutex
	applyMu sync.Mutex
	nowFn   func() time.Time
	memS    map[string]AffectSettings
	memSt   map[string]AffectState
}

func NewAffectStore(db *sql.DB) *AffectStore {
	return &AffectStore{
		db:    db,
		nowFn: func() time.Time { return time.Now().UTC() },
		memS:  map[string]AffectSettings{},
		memSt: map[string]AffectState{},
	}
}

func (s *AffectStore) GetSettings(ctx context.Context, ownerID string) (AffectSettings, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return AffectSettings{}, fmt.Errorf("%w: owner_id is required", ErrAffectInvalid)
	}
	def := AffectSettings{OwnerID: owner, Enabled: false, Mode: AffectModeCompanion}
	if s.db == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		if st, ok := s.memS[owner]; ok {
			return st, nil
		}
		return def, nil
	}
	var out AffectSettings
	err := s.db.QueryRowContext(ctx,
		`SELECT owner_id, enabled, mode, updated_at FROM persona_affect_settings WHERE owner_id = $1`,
		owner,
	).Scan(&out.OwnerID, &out.Enabled, &out.Mode, &out.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return def, nil
	}
	if err != nil {
		return AffectSettings{}, err
	}
	return out, nil
}

func (s *AffectStore) SaveSettings(ctx context.Context, ownerID string, enabled bool, mode string) (AffectSettings, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return AffectSettings{}, fmt.Errorf("%w: owner_id is required", ErrAffectInvalid)
	}
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" {
		mode = AffectModeCompanion
	}
	if mode != AffectModeCompanion && mode != AffectModeFull {
		return AffectSettings{}, fmt.Errorf("%w: mode must be 'companion' or 'full'", ErrAffectInvalid)
	}
	now := s.nowFn().UTC()
	rec := AffectSettings{OwnerID: owner, Enabled: enabled, Mode: mode, UpdatedAt: now}
	if s.db == nil {
		s.mu.Lock()
		s.memS[owner] = rec
		s.mu.Unlock()
		return rec, nil
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO persona_affect_settings (owner_id, enabled, mode, updated_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (owner_id) DO UPDATE SET
			enabled = excluded.enabled,
			mode = excluded.mode,
			updated_at = excluded.updated_at`,
		owner, enabled, mode, now,
	)
	if err != nil {
		return AffectSettings{}, err
	}
	return rec, nil
}

func (s *AffectStore) getRawState(ctx context.Context, ownerID, personaID string) (AffectState, error) {
	owner := strings.TrimSpace(ownerID)
	pid := strings.TrimSpace(personaID)
	if pid == "" {
		pid = defaultSelfEvolvePersonaID
	}
	if owner == "" {
		return AffectState{}, fmt.Errorf("%w: owner_id is required", ErrAffectInvalid)
	}
	now := s.nowFn().UTC()
	if s.db == nil {
		s.mu.RLock()
		st, ok := s.memSt[owner+"\x00"+pid]
		s.mu.RUnlock()
		if !ok {
			return DefaultAffectState(owner, pid, now), nil
		}
		return st, nil
	}
	var st AffectState
	var afterglow, wantAt, lastEv sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT owner_id, persona_id, mood, mood_intensity, desire, restraint, desire_focus,
		       want, open_thread, afterglow_until, turns_since_event, want_updated_at, last_event_at, updated_at
		FROM persona_affect_state
		WHERE owner_id = $1 AND persona_id = $2`,
		owner, pid,
	).Scan(
		&st.OwnerID, &st.PersonaID, &st.Mood, &st.MoodIntensity, &st.Desire, &st.Restraint, &st.DesireFocus,
		&st.Want, &st.OpenThread, &afterglow, &st.TurnsSinceEvent, &wantAt, &lastEv, &st.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return DefaultAffectState(owner, pid, now), nil
	}
	if err != nil {
		return AffectState{}, err
	}
	if afterglow.Valid {
		t := afterglow.Time.UTC()
		st.AfterglowUntil = &t
	}
	if wantAt.Valid {
		t := wantAt.Time.UTC()
		st.WantUpdatedAt = &t
	}
	if lastEv.Valid {
		t := lastEv.Time.UTC()
		st.LastEventAt = &t
	}
	return st, nil
}

func (s *AffectStore) GetState(ctx context.Context, ownerID, personaID string) (AffectState, error) {
	raw, err := s.getRawState(ctx, ownerID, personaID)
	if err != nil {
		return AffectState{}, err
	}
	return DecayAffectState(raw, s.nowFn().UTC()), nil
}

func (s *AffectStore) SaveState(ctx context.Context, st AffectState) error {
	if strings.TrimSpace(st.OwnerID) == "" {
		return fmt.Errorf("%w: owner_id is required", ErrAffectInvalid)
	}
	if strings.TrimSpace(st.PersonaID) == "" {
		st.PersonaID = defaultSelfEvolvePersonaID
	}
	if s.db == nil {
		s.mu.Lock()
		s.memSt[st.OwnerID+"\x00"+st.PersonaID] = st
		s.mu.Unlock()
		return nil
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO persona_affect_state (
			owner_id, persona_id, mood, mood_intensity, desire, restraint, desire_focus,
			want, open_thread, afterglow_until, turns_since_event, want_updated_at, last_event_at, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
		ON CONFLICT (owner_id, persona_id) DO UPDATE SET
			mood = excluded.mood,
			mood_intensity = excluded.mood_intensity,
			desire = excluded.desire,
			restraint = excluded.restraint,
			desire_focus = excluded.desire_focus,
			want = excluded.want,
			open_thread = excluded.open_thread,
			afterglow_until = excluded.afterglow_until,
			turns_since_event = excluded.turns_since_event,
			want_updated_at = excluded.want_updated_at,
			last_event_at = excluded.last_event_at,
			updated_at = excluded.updated_at`,
		st.OwnerID, st.PersonaID, st.Mood, st.MoodIntensity, st.Desire, st.Restraint, st.DesireFocus,
		st.Want, st.OpenThread, st.AfterglowUntil, st.TurnsSinceEvent, st.WantUpdatedAt, st.LastEventAt, st.UpdatedAt,
	)
	return err
}

// ApplyTurn settles an optional AffectEvent for one interactive turn and persists the updated state.
func (s *AffectStore) ApplyTurn(ctx context.Context, ownerID, personaID string, ev *AffectEvent) (AffectState, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	settings, err := s.GetSettings(ctx, ownerID)
	if err != nil || !settings.Enabled {
		return AffectState{}, err
	}
	cur, err := s.getRawState(ctx, ownerID, personaID)
	if err != nil {
		return AffectState{}, err
	}
	next := TransitionAffectState(cur, settings.Mode, ev, s.nowFn().UTC())
	if err := s.SaveState(ctx, next); err != nil {
		return AffectState{}, err
	}
	return next, nil
}

// ResetState resets the persona's affect state back to calm baseline immediately.
func (s *AffectStore) ResetState(ctx context.Context, ownerID, personaID string) (AffectState, error) {
	st := DefaultAffectState(ownerID, personaID, s.nowFn().UTC())
	if err := s.SaveState(ctx, st); err != nil {
		return AffectState{}, err
	}
	return st, nil
}

// Overview returns settings, decayed state, expression tier, and formatted background preview.
func (s *AffectStore) Overview(ctx context.Context, ownerID, personaID string) (AffectOverview, error) {
	settings, err := s.GetSettings(ctx, ownerID)
	if err != nil {
		return AffectOverview{}, err
	}
	raw, err := s.getRawState(ctx, ownerID, personaID)
	if err != nil {
		return AffectOverview{}, err
	}
	now := s.nowFn().UTC()
	st := DecayAffectState(raw, now)
	return AffectOverview{
		Settings:          settings,
		State:             st,
		ExpressionTier:    AffectExpressionTier(st.TurnsSinceEvent),
		BackgroundPreview: FormatAffectBackground(st, settings.Mode, now),
	}, nil
}
