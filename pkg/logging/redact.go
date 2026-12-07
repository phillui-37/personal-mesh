package logging

import (
	"context"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
)

const RedactedValue = "[REDACTED]"

var sensitiveKeys = []string{
	"authorization",
	"token",
	"secret",
	"password",
	"api_key",
	"apikey",
	"cookie",
	"private_key",
}

// Redactor masks registered secret literals and sensitive structured field keys.
type Redactor struct {
	mu      sync.RWMutex
	secrets []string
}

func NewRedactor(secrets ...string) *Redactor {
	redactor := &Redactor{}
	redactor.AddSecrets(secrets...)
	return redactor
}

func (r *Redactor) AddSecrets(secrets ...string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range secrets {
		if len(s) < 4 {
			continue
		}
		duplicate := false
		for _, existing := range r.secrets {
			if existing == s {
				duplicate = true
				break
			}
		}
		if !duplicate {
			r.secrets = append(r.secrets, s)
		}
	}
}

func (r *Redactor) ScrubString(s string) string {
	if r == nil || s == "" {
		return s
	}
	r.mu.RLock()
	secrets := make([]string, len(r.secrets))
	copy(secrets, r.secrets)
	r.mu.RUnlock()
	if len(secrets) == 0 {
		return s
	}
	type span struct{ start, end int }
	var spans []span
	for _, sec := range secrets {
		offset := 0
		for {
			idx := strings.Index(s[offset:], sec)
			if idx < 0 {
				break
			}
			start := offset + idx
			spans = append(spans, span{start: start, end: start + len(sec)})
			offset = start + 1
		}
	}
	if len(spans) == 0 {
		return s
	}
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].start != spans[j].start {
			return spans[i].start < spans[j].start
		}
		return spans[i].end > spans[j].end
	})
	merged := spans[:0]
	for _, sp := range spans {
		if len(merged) == 0 || sp.start > merged[len(merged)-1].end {
			merged = append(merged, sp)
		} else if sp.end > merged[len(merged)-1].end {
			merged[len(merged)-1].end = sp.end
		}
	}
	var b strings.Builder
	cursor := 0
	for _, sp := range merged {
		b.WriteString(s[cursor:sp.start])
		b.WriteString(RedactedValue)
		cursor = sp.end
	}
	b.WriteString(s[cursor:])
	return b.String()
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(key)
	for _, k := range sensitiveKeys {
		if strings.Contains(lower, k) {
			return true
		}
	}
	return false
}

// RedactingHandler wraps an slog.Handler and redacts sensitive keys and registered secret values.
type RedactingHandler struct {
	inner    slog.Handler
	redactor *Redactor
	levelVar *slog.LevelVar
}

func NewJSONLogger(w io.Writer, level slog.Level, secrets ...string) *slog.Logger {
	lv := new(slog.LevelVar)
	lv.Set(level)
	base := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lv})
	return slog.New(&RedactingHandler{
		inner:    base,
		redactor: NewRedactor(secrets...),
		levelVar: lv,
	})
}

// SetLevel hot-switches the minimum log level on a logger created by NewJSONLogger.
func SetLevel(logger *slog.Logger, level slog.Level) bool {
	if logger == nil {
		return false
	}
	if handler, ok := logger.Handler().(*RedactingHandler); ok && handler.levelVar != nil {
		handler.levelVar.Set(level)
		return true
	}
	return false
}

func AddSecrets(logger *slog.Logger, secrets ...string) {
	if logger == nil {
		return
	}
	if handler, ok := logger.Handler().(*RedactingHandler); ok {
		handler.redactor.AddSecrets(secrets...)
	}
}

func (h *RedactingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *RedactingHandler) Handle(ctx context.Context, r slog.Record) error {
	clean := slog.NewRecord(r.Time, r.Level, h.redactor.ScrubString(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		clean.AddAttrs(h.scrubAttr(a))
		return true
	})
	return h.inner.Handle(ctx, clean)
}

func (h *RedactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	scrubbed := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		scrubbed[i] = h.scrubAttr(a)
	}
	return &RedactingHandler{inner: h.inner.WithAttrs(scrubbed), redactor: h.redactor, levelVar: h.levelVar}
}

func (h *RedactingHandler) WithGroup(name string) slog.Handler {
	return &RedactingHandler{inner: h.inner.WithGroup(name), redactor: h.redactor, levelVar: h.levelVar}
}

func (h *RedactingHandler) scrubAttr(a slog.Attr) slog.Attr {
	if isSensitiveKey(a.Key) {
		return slog.String(a.Key, RedactedValue)
	}
	switch a.Value.Kind() {
	case slog.KindString:
		return slog.String(a.Key, h.redactor.ScrubString(a.Value.String()))
	case slog.KindGroup:
		group := a.Value.Group()
		out := make([]slog.Attr, len(group))
		for i, ga := range group {
			out[i] = h.scrubAttr(ga)
		}
		return slog.Attr{Key: a.Key, Value: slog.GroupValue(out...)}
	default:
		return a
	}
}
