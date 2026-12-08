package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	defaultWebSearchCount     = 4
	maxWebSearchCount         = 10
	defaultWebSearchTimeout   = 15
	maxWebSearchTimeout       = 30
	defaultWebSearchMaxBytes  = 4000
	minWebSearchMaxBytes      = 256
	maxWebSearchMaxBytes      = 12000
	maxWebSearchQueryBytes    = 500
	maxSkillProcessOutputSize = 256 << 10
	skillTruncatedSuffix      = "…[truncated]"
)

// ReadOnlySkill defines a bounded, read-only Lane 1 skill/tool invocable once per turn.
// Output is always treated as untrusted external data and must never trigger side effects.
type ReadOnlySkill interface {
	Spec() CapabilitySpec
	Execute(ctx context.Context, input json.RawMessage) (string, error)
}

// SkillRegistry holds the explicit allowlist of enabled read-only Lane 1 skills.
type SkillRegistry struct {
	order  []string
	skills map[string]ReadOnlySkill
}

// NewSkillRegistry registers skills by lowercase name (ignoring nil or unnamed entries).
func NewSkillRegistry(skills ...ReadOnlySkill) *SkillRegistry {
	reg := &SkillRegistry{
		skills: make(map[string]ReadOnlySkill, len(skills)),
	}
	for _, s := range skills {
		if s == nil {
			continue
		}
		name := strings.ToLower(strings.TrimSpace(s.Spec().Name))
		if name == "" {
			continue
		}
		if _, exists := reg.skills[name]; !exists {
			reg.order = append(reg.order, name)
		}
		reg.skills[name] = s
	}
	return reg
}

// Get returns the registered read-only skill by case-insensitive name.
func (r *SkillRegistry) Get(name string) (ReadOnlySkill, bool) {
	if r == nil {
		return nil, false
	}
	s, ok := r.skills[strings.ToLower(strings.TrimSpace(name))]
	return s, ok
}

// Len returns the count of registered skills.
func (r *SkillRegistry) Len() int {
	if r == nil {
		return 0
	}
	return len(r.order)
}

// IsEnabled reports whether the named skill is registered and currently enabled.
func (r *SkillRegistry) IsEnabled(name string) bool {
	s, ok := r.Get(name)
	if !ok {
		return false
	}
	if toggle, ok := s.(interface{ IsEnabled() bool }); ok {
		return toggle.IsEnabled()
	}
	return true
}

// AllSpecs returns the capability specs for all registered skills regardless of live toggle state.
func (r *SkillRegistry) AllSpecs() []CapabilitySpec {
	if r == nil || len(r.order) == 0 {
		return nil
	}
	out := make([]CapabilitySpec, 0, len(r.order))
	for _, name := range r.order {
		spec := r.skills[name].Spec()
		spec.Kind = "skill"
		out = append(out, spec)
	}
	return out
}

// Specs returns the capability specs for all registered enabled skills in deterministic order.
func (r *SkillRegistry) Specs() []CapabilitySpec {
	if r == nil || len(r.order) == 0 {
		return nil
	}
	out := make([]CapabilitySpec, 0, len(r.order))
	for _, name := range r.order {
		if !r.IsEnabled(name) {
			continue
		}
		spec := r.skills[name].Spec()
		spec.Kind = "skill"
		out = append(out, spec)
	}
	return out
}

// MagpieWebSearchSkill executes read-only web searches through Magpie's local CLI/gateway
// (`magpie tool web_search --count=<n> --query=<q> --json`) without shell interpolation.
type MagpieWebSearchSkill struct {
	bin        string
	gatewayURL string
	defCount   int
	timeout    time.Duration
	maxBytes   int
	runCmd     func(ctx context.Context, bin string, args, env []string) (stdout, stderr []byte, err error)
}

// NewMagpieWebSearchSkill constructs a bounded Magpie-backed web_search skill.
func NewMagpieWebSearchSkill(cfg WebSearchConfig, defaultGatewayURL string) *MagpieWebSearchSkill {
	bin := strings.TrimSpace(cfg.MagpieBin)
	if bin == "" {
		bin = "magpie"
	}
	gw := strings.TrimRight(strings.TrimSpace(cfg.GatewayURL), "/")
	if gw == "" {
		gw = strings.TrimRight(strings.TrimSpace(defaultGatewayURL), "/")
	}
	gw = strings.TrimSuffix(gw, "/v1")
	count := cfg.DefaultCount
	if count <= 0 {
		count = defaultWebSearchCount
	}
	if count > maxWebSearchCount {
		count = maxWebSearchCount
	}
	timeoutSec := cfg.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = defaultWebSearchTimeout
	}
	if timeoutSec > maxWebSearchTimeout {
		timeoutSec = maxWebSearchTimeout
	}
	maxBytes := cfg.MaxResultBytes
	if maxBytes <= 0 {
		maxBytes = defaultWebSearchMaxBytes
	}
	if maxBytes > maxWebSearchMaxBytes {
		maxBytes = maxWebSearchMaxBytes
	}
	return &MagpieWebSearchSkill{
		bin:        bin,
		gatewayURL: gw,
		defCount:   count,
		timeout:    time.Duration(timeoutSec) * time.Second,
		maxBytes:   maxBytes,
		runCmd:     runBoundedCommand,
	}
}

// Spec advertises the web_search skill in CapabilityRegistry (/tools and Lane 1 prompt).
func (s *MagpieWebSearchSkill) Spec() CapabilitySpec {
	return CapabilitySpec{
		Name:        "web_search",
		Kind:        "skill",
		Description: fmt.Sprintf(`Search the live web for current facts, news, documentation, or prices via Magpie. Input JSON: {"query":"search terms","count":1..%d}`, maxWebSearchCount),
	}
}

// Execute validates input and invokes Magpie's web_search tool with bounded timeout and memory.
func (s *MagpieWebSearchSkill) Execute(ctx context.Context, input json.RawMessage) (string, error) {
	var req struct {
		Query string `json:"query"`
		Count int    `json:"count,omitempty"`
	}
	if len(bytes.TrimSpace(input)) == 0 {
		return "", errors.New("web_search requires a non-empty query")
	}
	if err := json.Unmarshal(input, &req); err != nil {
		return "", errors.New("invalid web_search input JSON")
	}
	query := strings.TrimSpace(req.Query)
	if query == "" {
		return "", errors.New("web_search query is required")
	}
	if len(query) > maxWebSearchQueryBytes {
		return "", fmt.Errorf("web_search query exceeds %d byte limit", maxWebSearchQueryBytes)
	}
	if !utf8.ValidString(query) || strings.ContainsFunc(query, func(r rune) bool {
		return unicode.IsControl(r) && r != ' '
	}) {
		return "", errors.New("web_search query contains unsupported control characters")
	}
	count := req.Count
	if count <= 0 {
		count = s.defCount
	}
	if count > maxWebSearchCount {
		count = maxWebSearchCount
	}

	runCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// Pass --query=<q> as a single argv value so queries starting with "-" are never parsed as flags.
	args := []string{
		"tool",
		"web_search",
		fmt.Sprintf("--count=%d", count),
		"--query=" + query,
		"--json",
	}
	env := filteredSkillEnv(s.gatewayURL)
	runner := s.runCmd
	if runner == nil {
		runner = runBoundedCommand
	}
	stdout, stderr, err := runner(runCtx, s.bin, args, env)
	if err != nil {
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			return "", errors.New("web_search timed out")
		}
		if errors.Is(runCtx.Err(), context.Canceled) {
			return "", context.Canceled
		}
		detail := strings.TrimSpace(string(stderr))
		if detail == "" {
			detail = strings.TrimSpace(string(stdout))
		}
		detail = truncateSkillUTF8(strings.ReplaceAll(detail, "\n", " "), 200)
		if detail != "" {
			return "", fmt.Errorf("web_search command failed: %s", detail)
		}
		return "", errors.New("web_search command failed")
	}

	text, err := parseMagpieToolJSON(stdout)
	if err != nil {
		return "", err
	}
	return truncateSkillUTF8(text, s.maxBytes), nil
}

func parseMagpieToolJSON(raw []byte) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", errors.New("web_search returned empty output")
	}
	var mcpResp struct {
		IsError bool `json:"isError"`
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(trimmed, &mcpResp); err == nil && (len(mcpResp.Content) > 0 || mcpResp.IsError || mcpResp.Error != "") {
		var parts []string
		for _, c := range mcpResp.Content {
			if t := strings.TrimSpace(c.Text); t != "" {
				parts = append(parts, t)
			}
		}
		joined := strings.Join(parts, "\n\n")
		if mcpResp.IsError || mcpResp.Error != "" {
			msg := strings.TrimSpace(mcpResp.Error)
			if msg == "" {
				msg = joined
			}
			msg = truncateSkillUTF8(strings.ReplaceAll(msg, "\n", " "), 200)
			if msg == "" {
				msg = "upstream search error"
			}
			return "", fmt.Errorf("web_search failed: %s", msg)
		}
		if joined == "" {
			return "", errors.New("web_search returned no text content")
		}
		return joined, nil
	}
	return string(trimmed), nil
}

func filteredSkillEnv(gatewayURL string) []string {
	allow := []string{"PATH", "HOME", "TMPDIR", "TEMP", "TMP", "USER", "SYSTEMROOT", "SystemRoot"}
	env := make([]string, 0, len(allow)+1)
	for _, key := range allow {
		if val, ok := os.LookupEnv(key); ok && val != "" {
			env = append(env, key+"="+val)
		}
	}
	if gatewayURL != "" {
		env = append(env, "MAGPIE_GATEWAY="+gatewayURL)
	}
	return env
}

type limitedBuffer struct {
	buf bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.buf.Len() < l.max {
		rem := l.max - l.buf.Len()
		if len(p) > rem {
			_, _ = l.buf.Write(p[:rem])
		} else {
			_, _ = l.buf.Write(p)
		}
	}
	return len(p), nil
}

func runBoundedCommand(ctx context.Context, bin string, args, env []string) ([]byte, []byte, error) {
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = env
	outBuf := &limitedBuffer{max: maxSkillProcessOutputSize}
	errBuf := &limitedBuffer{max: 16 << 10}
	cmd.Stdout = outBuf
	cmd.Stderr = errBuf
	err := cmd.Run()
	return outBuf.buf.Bytes(), errBuf.buf.Bytes(), err
}

func truncateSkillUTF8(text string, maxBytes int) string {
	text = strings.TrimSpace(text)
	if maxBytes <= 0 || len(text) <= maxBytes {
		return text
	}
	if maxBytes <= len(skillTruncatedSuffix) {
		end := maxBytes
		for end > 0 && !utf8.RuneStart(text[end]) {
			end--
		}
		return text[:end]
	}
	end := maxBytes - len(skillTruncatedSuffix)
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}
	return strings.TrimRight(text[:end], " \t\n\r") + skillTruncatedSuffix
}
