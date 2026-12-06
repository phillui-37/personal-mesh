package assistant

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/internal/dreaming"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"github.com/phillui-37/personal-mesh/pkg/logging"
)

const (
	workingConversations = 64
	workingSlots         = 16
	workingBytes         = 4096
	workingTTL           = 4 * time.Hour
	workingMaxTTL        = 24 * time.Hour
	workingStaged        = 64
	workingSnapshotLimit = 4 << 20
)

var (
	workingKey     = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	credentialText = regexp.MustCompile(`(?i)(\b(bearer|basic)\s+\S|\b(api[_ -]?key|authorization|cookie|password|secret|token|private[_ -]?key)\b\s*["']?\s*[:=]|-----BEGIN [A-Z ]*PRIVATE KEY-----|\b(sk-|gh[pousr]_|github_pat_|xox[baprs]-)[a-z0-9_-]{8,}|://[^/\s]+:[^/\s]+@)`)
)

type WorkingMemoryOp struct {
	Op               string `json:"op"`
	Key              string `json:"key"`
	Value            string `json:"value,omitempty"`
	TTLSeconds       int    `json:"ttl_seconds,omitempty"`
	PromoteCandidate bool   `json:"promote_candidate,omitempty"`
}

type workingSlot struct {
	Key              string    `json:"key"`
	Value            string    `json:"value"`
	UpdatedAt        time.Time `json:"updated_at"`
	ExpiresAt        time.Time `json:"expires_at"`
	SourceSignalID   string    `json:"source_signal_id"`
	PromoteCandidate bool      `json:"promote_candidate,omitempty"`
}

type workingConversation struct {
	Scope string        `json:"scope"`
	Slots []workingSlot `json:"slots"`
}

type workingSnapshot struct {
	Conversations []workingConversation    `json:"conversations"`
	Staged        []dreaming.EpisodicEvent `json:"staged,omitempty"`
}

// WorkingMemory keeps bounded, conversation-local state. Slices run from least
// to most recently used. Reading a conversation touches the conversation, and
// writing a slot touches both the conversation and the slot.
type WorkingMemory struct {
	mu       sync.Mutex
	state    workingSnapshot
	path     string
	redactor *logging.Redactor
	now      func() time.Time
}

// NewWorkingMemory enables snapshots when stateDir is nonempty. On a load
// error it returns an empty, usable volatile store and the error.
func NewWorkingMemory(stateDir string, redactor *logging.Redactor) (*WorkingMemory, error) {
	w := &WorkingMemory{redactor: redactor, now: time.Now}
	if stateDir == "" {
		return w, nil
	}
	w.path = filepath.Join(stateDir, "working-memory.json")
	if err := w.load(); err != nil {
		w.state = workingSnapshot{}
		w.path = ""
		return w, err
	}
	return w, nil
}

// WorkingMemoryScope returns the private durable scope associated with a signal.
// Include the ingress namespace so equal IDs from separate accounts stay isolated.
func WorkingMemoryScope(sig contracts.Signal) string {
	if strings.TrimSpace(sig.ConversationID) == "" ||
		strings.ContainsRune(sig.Source, 0) || strings.ContainsRune(sig.Provider, 0) ||
		strings.ContainsRune(sig.AccountID, 0) || strings.ContainsRune(sig.ConversationID, 0) {
		return ""
	}
	digest := sha256.Sum256([]byte(strings.Join([]string{sig.Source, sig.Provider, sig.AccountID, sig.ConversationID}, "\x00")))
	return dreaming.WorkingMemoryScopePrefix + "-" + hex.EncodeToString(digest[:])
}

func validWorkingScope(scope string) bool {
	digest, ok := strings.CutPrefix(scope, dreaming.WorkingMemoryScopePrefix+"-")
	return ok && len(digest) == 2*sha256.Size && strings.Trim(digest, "0123456789abcdef") == ""
}

func (w *WorkingMemory) safeText(text string) bool {
	return utf8.ValidString(text) && w.redactor.ScrubString(text) == text && !credentialText.MatchString(text) && !strings.ContainsFunc(text, unicode.IsControl)
}

func (w *WorkingMemory) validSlot(key, value string) bool {
	return workingKey.MatchString(key) && strings.TrimSpace(value) != "" &&
		len(key)+len(value) <= workingBytes && w.safeText(key) && w.safeText(value) &&
		!credentialText.MatchString(strings.ReplaceAll(key, "_", " ")+"=")
}

func (w *WorkingMemory) notes(sig contracts.Signal) string {
	scope := WorkingMemoryScope(sig)
	if scope == "" {
		return ""
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.prune(w.now())
	for i, conv := range w.state.Conversations {
		if conv.Scope == scope {
			w.state.Conversations = append(slices.Delete(w.state.Conversations, i, i+1), conv)
			values := make(map[string]string, len(conv.Slots))
			for _, slot := range conv.Slots {
				values[slot.Key] = slot.Value
			}
			data, _ := json.Marshal(values)
			return "VOLATILE WORKING MEMORY (conversation-local data)\n" + string(data)
		}
	}
	return ""
}

func (w *WorkingMemory) apply(sig contracts.Signal, ops []WorkingMemoryOp) error {
	scope := WorkingMemoryScope(sig)
	if scope == "" || len(ops) == 0 {
		return nil
	}
	if len(ops) > workingSlots {
		return errors.New("too many working memory operations")
	}
	for _, op := range ops {
		switch op.Op {
		case "set":
			if !w.validSlot(op.Key, op.Value) || op.TTLSeconds < 0 || op.TTLSeconds > int(workingMaxTTL/time.Second) {
				return errors.New("invalid working memory set")
			}
		case "delete":
			if !workingKey.MatchString(op.Key) {
				return errors.New("invalid working memory delete")
			}
		default:
			return errors.New("unknown working memory operation")
		}
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now().UTC()
	w.prune(now)
	conversations := w.state.Conversations
	conv := workingConversation{Scope: scope}
	for i, existing := range conversations {
		if existing.Scope == scope {
			conv = existing
			conversations = slices.Delete(conversations, i, i+1)
			break
		}
	}

	sourceID := sig.EventID
	if len(sourceID) > 256 || !w.safeText(sourceID) {
		sourceID = deterministicID("signal", sig.Source, sig.EventID)
	}
	for _, op := range ops {
		conv.Slots = slices.DeleteFunc(conv.Slots, func(slot workingSlot) bool { return slot.Key == op.Key })
		if op.Op == "set" {
			ttl := workingTTL
			if op.TTLSeconds > 0 {
				ttl = time.Duration(op.TTLSeconds) * time.Second
			}
			conv.Slots = append(conv.Slots, workingSlot{op.Key, op.Value, now, now.Add(ttl), sourceID, op.PromoteCandidate})
		}
	}
	// Enforce capacity on the final batch, after explicit deletes and replacements.
	for len(conv.Slots) > workingSlots || slotBytes(conv.Slots) > workingBytes {
		w.stage(scope, conv.Slots[0])
		conv.Slots = slices.Delete(conv.Slots, 0, 1)
	}
	if len(conv.Slots) != 0 {
		conversations = append(conversations, conv)
	}
	if len(conversations) > workingConversations {
		for _, slot := range conversations[0].Slots {
			w.stage(conversations[0].Scope, slot)
		}
		conversations = slices.Delete(conversations, 0, 1)
	}
	w.state.Conversations = conversations
	return w.save()
}

func slotBytes(slots []workingSlot) int {
	n := 0
	for _, slot := range slots {
		n += len(slot.Key) + len(slot.Value)
	}
	return n
}

func (w *WorkingMemory) prune(now time.Time) {
	conversations := w.state.Conversations
	for i := range conversations {
		conv := &conversations[i]
		conv.Slots = slices.DeleteFunc(conv.Slots, func(slot workingSlot) bool {
			if slot.ExpiresAt.After(now) {
				return false
			}
			w.stage(conv.Scope, slot)
			return true
		})
	}
	w.state.Conversations = slices.DeleteFunc(conversations, func(conv workingConversation) bool { return len(conv.Slots) == 0 })
}

func workingEvent(scope string, slot workingSlot) dreaming.EpisodicEvent {
	return dreaming.EpisodicEvent{
		ID:    deterministicID("working-memory", scope, slot.SourceSignalID, slot.Key, slot.Value),
		Scope: scope, Text: slot.Value, Kind: dreaming.SignalWorkingMemoryCandidate, EmittedAt: slot.UpdatedAt,
	}
}

func (w *WorkingMemory) stage(scope string, slot workingSlot) {
	if !slot.PromoteCandidate {
		return
	}
	event := workingEvent(scope, slot)
	w.state.Staged = slices.DeleteFunc(w.state.Staged, func(old dreaming.EpisodicEvent) bool { return old.ID == event.ID })
	w.state.Staged = append(w.state.Staged, event)
	if len(w.state.Staged) > workingStaged {
		w.state.Staged = slices.Delete(w.state.Staged, 0, 1)
	}
}

// ListSignalsSince exposes promotion evidence through dreaming's read-only source.
func (w *WorkingMemory) ListSignalsSince(ctx context.Context, since time.Time) ([]dreaming.EpisodicEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.prune(w.now())
	var events []dreaming.EpisodicEvent
	seen := make(map[string]bool, len(w.state.Staged))
	for _, event := range w.state.Staged {
		if event.EmittedAt.After(since) {
			events = append(events, event)
			seen[event.ID] = true
		}
	}
	for _, conv := range w.state.Conversations {
		for _, slot := range conv.Slots {
			if slot.PromoteCandidate && slot.UpdatedAt.After(since) {
				event := workingEvent(conv.Scope, slot)
				if !seen[event.ID] {
					events = append(events, event)
				}
			}
		}
	}
	return events, nil
}

func (w *WorkingMemory) load() error {
	info, err := os.Lstat(w.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > workingSnapshotLimit {
		return errors.New("unsafe working memory snapshot")
	}
	file, err := os.Open(w.path)
	if err != nil {
		return err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) || opened.Mode().Perm() != 0600 {
		return errors.New("unsafe working memory snapshot")
	}
	data, err := io.ReadAll(io.LimitReader(file, workingSnapshotLimit+1))
	if err != nil || len(data) > workingSnapshotLimit || json.Unmarshal(data, &w.state) != nil {
		return errors.New("unreadable working memory snapshot")
	}
	if len(w.state.Conversations) > workingConversations || len(w.state.Staged) > workingStaged {
		return errors.New("oversized working memory snapshot")
	}
	seen := make(map[string]bool)
	for _, conv := range w.state.Conversations {
		if !validWorkingScope(conv.Scope) || seen[conv.Scope] || len(conv.Slots) > workingSlots || slotBytes(conv.Slots) > workingBytes {
			return errors.New("invalid working memory conversation")
		}
		seen[conv.Scope] = true
		keys := make(map[string]bool)
		for _, slot := range conv.Slots {
			if keys[slot.Key] || !w.validSlot(slot.Key, slot.Value) || len(slot.SourceSignalID) > 256 || !w.safeText(slot.SourceSignalID) ||
				slot.UpdatedAt.IsZero() || !slot.ExpiresAt.After(slot.UpdatedAt) || slot.ExpiresAt.Sub(slot.UpdatedAt) > workingMaxTTL {
				return errors.New("invalid working memory slot")
			}
			keys[slot.Key] = true
		}
	}
	for _, event := range w.state.Staged {
		if !validWorkingScope(event.Scope) || event.Kind != dreaming.SignalWorkingMemoryCandidate ||
			len(event.ID) > 64 || !w.safeText(event.ID) || event.EmittedAt.IsZero() || len(event.Text) >= workingBytes || strings.TrimSpace(event.Text) == "" || !w.safeText(event.Text) ||
			event.Metadata != nil || event.MemKind != "" {
			return errors.New("invalid staged working memory candidate")
		}
	}
	w.prune(w.now())
	return nil
}

func (w *WorkingMemory) save() error {
	if w.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(w.path), 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(w.path), ".working-memory-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	encoder := json.NewEncoder(file)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(w.state); err != nil {
		file.Close()
		return err
	}
	syncErr := file.Sync()
	if err := errors.Join(syncErr, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), w.path)
}

// triageWithWorkingMemory is used by Lane 1 and the legacy single-lane engine.
func triageWithWorkingMemory(ctx context.Context, model ModelClient, w *WorkingMemory, req TriageRequest) (TriageDecision, error) {
	_, lane := effectiveSignalPriorityAndLane(req.Signal)
	if w != nil && lane == contracts.LaneInteractive && WorkingMemoryScope(req.Signal) != "" {
		req.workingMemoryEnabled = true
		if note := w.notes(req.Signal); note != "" {
			req.ContextNotes = append(slices.Clone(req.ContextNotes), note)
		}
	}
	decision, err := model.Triage(ctx, req)
	if err == nil && decision.Decision.Valid() && req.workingMemoryEnabled && ctx.Err() == nil {
		// An invalid optional batch or unavailable snapshot must not break triage.
		_ = w.apply(req.Signal, decision.WorkingMemoryOps)
	}
	return decision, err
}
