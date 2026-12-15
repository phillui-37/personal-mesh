package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// WorkflowTool describes one discovered or configured executable workflow (e.g. a Dagu DAG).
type WorkflowTool struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// WorkflowDiscoverer dynamically discovers live executable workflows (such as Dagu DAGs).
type WorkflowDiscoverer func(ctx context.Context) ([]WorkflowTool, error)

// CapabilitySpec describes a single runtime capability exposed by the assistant
// (mirroring an MCP tools/list or skills manifest so users, APIs, and Lane 1/2
// know exactly what is available and decline unsupported requests cleanly).
type CapabilitySpec struct {
	Name          string         `json:"name"`
	Kind          string         `json:"kind"` // builtin | skill | command | consumer
	Consumer      string         `json:"consumer,omitempty"`
	Operations    []string       `json:"operations,omitempty"`
	Workflows     []string       `json:"workflows,omitempty"`      // Allowed DAG/workflow names for consumer.dagu
	WorkflowTools []WorkflowTool `json:"workflow_tools,omitempty"` // Rich name+description list when available
	Description   string         `json:"description"`
}

// CapabilityCatalog is the structured JSON response returned by GET /v1/capabilities
// (analogous to MCP tools/list for the entire assistant control plane).
type CapabilityCatalog struct {
	GeneratedAt time.Time          `json:"generated_at"`
	Builtins    []CapabilitySpec   `json:"builtins"`
	Skills      []CapabilitySpec   `json:"skills,omitempty"`
	Commands    []OwnerCommandSpec `json:"commands"`
	Consumers   []CapabilitySpec   `json:"consumers"`
	Policy      string             `json:"policy"`
}

// CapabilityRegistry holds the runtime-verified set of capabilities available on
// this control plane, with optional TTL-cached live workflow discovery.
type CapabilityRegistry struct {
	Specs       []CapabilitySpec
	consumers   map[string]CapabilitySpec
	allowedDAGs map[string]bool
	hasDaguSpec bool

	discoverMu      sync.Mutex
	discoverFn      WorkflowDiscoverer
	discoverTTL     time.Duration
	cachedWorkflows []WorkflowTool
	cachedAt        time.Time
	nowFn           func() time.Time
	skillEnabledFn  func(name string) bool
}

// NewCapabilityRegistry constructs an indexed registry from registered specs.
func NewCapabilityRegistry(specs []CapabilitySpec) *CapabilityRegistry {
	reg := &CapabilityRegistry{
		Specs:       append([]CapabilitySpec(nil), specs...),
		consumers:   make(map[string]CapabilitySpec),
		allowedDAGs: make(map[string]bool),
		nowFn:       func() time.Time { return time.Now().UTC() },
	}
	for _, s := range specs {
		if s.Kind != "consumer" || strings.TrimSpace(s.Consumer) == "" {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(s.Consumer))
		reg.consumers[key] = s
		if key == "consumer.dagu" {
			reg.hasDaguSpec = true
			for _, wf := range s.Workflows {
				if trimmed := strings.TrimSpace(wf); trimmed != "" {
					reg.allowedDAGs[strings.ToLower(trimmed)] = true
				}
			}
			for _, wt := range s.WorkflowTools {
				if trimmed := strings.TrimSpace(wt.Name); trimmed != "" {
					reg.allowedDAGs[strings.ToLower(trimmed)] = true
				}
			}
		}
	}
	return reg
}

// SetSkillFilter attaches an optional live predicate deciding whether a registered skill spec
// is currently enabled (e.g., for hot-reloaded Cockpit feature toggles).
func (r *CapabilityRegistry) SetSkillFilter(fn func(name string) bool) {
	if r == nil {
		return
	}
	r.discoverMu.Lock()
	r.skillEnabledFn = fn
	r.discoverMu.Unlock()
}

// SetWorkflowDiscoverer attaches an optional live discoverer (e.g. Dagu /api/v1/dags)
// cached for ttl (default 60s). If live discovery fails, static workflows remain active.
func (r *CapabilityRegistry) SetWorkflowDiscoverer(fn WorkflowDiscoverer, ttl time.Duration) {
	if r == nil {
		return
	}
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	r.discoverMu.Lock()
	r.discoverFn = fn
	r.discoverTTL = ttl
	r.cachedAt = time.Time{}
	r.cachedWorkflows = nil
	r.discoverMu.Unlock()
}

// DaguWorkflowDiscoverer builds a bounded HTTP discoverer against Dagu's GET /api/v1/dags endpoint.
func DaguWorkflowDiscoverer(baseURL, bearerToken string, client *http.Client) WorkflowDiscoverer {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if trimmed == "" {
		return nil
	}
	if client == nil {
		client = &http.Client{Timeout: 2 * time.Second}
	}
	return func(ctx context.Context) ([]WorkflowTool, error) {
		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, trimmed+"/api/v1/dags", nil)
		if err != nil {
			return nil, err
		}
		if tok := strings.TrimSpace(bearerToken); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("dagu list dags HTTP %d", resp.StatusCode)
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
		if err != nil {
			return nil, err
		}
		var parsed struct {
			DAGs []struct {
				FileName string `json:"fileName"`
				DAG      struct {
					Name        string `json:"name"`
					Description string `json:"description"`
				} `json:"dag"`
			} `json:"dags"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return nil, err
		}
		seen := make(map[string]bool, len(parsed.DAGs))
		tools := make([]WorkflowTool, 0, len(parsed.DAGs))
		for _, item := range parsed.DAGs {
			name := strings.TrimSpace(item.DAG.Name)
			if name == "" {
				name = strings.TrimSpace(item.FileName)
			}
			if name == "" {
				continue
			}
			key := strings.ToLower(name)
			if seen[key] {
				continue
			}
			seen[key] = true
			tools = append(tools, WorkflowTool{
				Name:        name,
				Description: strings.TrimSpace(item.DAG.Description),
			})
		}
		sort.Slice(tools, func(i, j int) bool { return tools[i].Name < tools[j].Name })
		return tools, nil
	}
}

func (r *CapabilityRegistry) resolvedDaguWorkflows(ctx context.Context) ([]WorkflowTool, map[string]bool) {
	allowed := make(map[string]bool, len(r.allowedDAGs))
	byKey := make(map[string]WorkflowTool)
	if spec, ok := r.consumers["consumer.dagu"]; ok {
		for _, wf := range spec.Workflows {
			if n := strings.TrimSpace(wf); n != "" {
				k := strings.ToLower(n)
				allowed[k] = true
				byKey[k] = WorkflowTool{Name: n}
			}
		}
		for _, wt := range spec.WorkflowTools {
			if n := strings.TrimSpace(wt.Name); n != "" {
				k := strings.ToLower(n)
				allowed[k] = true
				byKey[k] = WorkflowTool{Name: n, Description: strings.TrimSpace(wt.Description)}
			}
		}
	}

	r.discoverMu.Lock()
	fn := r.discoverFn
	ttl := r.discoverTTL
	cached := r.cachedWorkflows
	cachedAt := r.cachedAt
	now := r.nowFn()
	r.discoverMu.Unlock()

	if fn != nil {
		live := cached
		if cachedAt.IsZero() || now.Sub(cachedAt) >= ttl {
			if ctx == nil {
				ctx = context.Background()
			}
			if discovered, err := fn(ctx); err == nil {
				r.discoverMu.Lock()
				r.cachedWorkflows = append([]WorkflowTool(nil), discovered...)
				r.cachedAt = now
				r.discoverMu.Unlock()
				live = discovered
			}
		}
		for _, wt := range live {
			if n := strings.TrimSpace(wt.Name); n != "" {
				k := strings.ToLower(n)
				// Never expand execution authority beyond the explicit allowlist;
				// use live discovery strictly to enrich descriptions/availability
				// for workflows already approved in the registry.
				if !allowed[k] {
					continue
				}
				byKey[k] = WorkflowTool{Name: n, Description: strings.TrimSpace(wt.Description)}
			}
		}
	}

	tools := make([]WorkflowTool, 0, len(byKey))
	for _, wt := range byKey {
		tools = append(tools, wt)
	}
	sort.Slice(tools, func(i, j int) bool { return tools[i].Name < tools[j].Name })
	return tools, allowed
}

// DefaultBuiltinCapabilities returns the direct Lane 1 capabilities available on every assistant instance.
func DefaultBuiltinCapabilities() []CapabilitySpec {
	return []CapabilitySpec{
		{
			Name:        "conversation",
			Kind:        "builtin",
			Description: "Direct conversation, greetings, Q&A, brainstorming, and text summaries (completed directly without spawning workers)",
		},
		{
			Name:        "fleet-status",
			Kind:        "builtin",
			Description: "Inspect live mesh devices, worker health, and active task counts",
		},
		{
			Name:        "capability-discovery",
			Kind:        "builtin",
			Description: "Inspect available commands, consumers, and registered workflows via /tools or GET /v1/capabilities",
		},
	}
}

// Snapshot returns the structured MCP/skills-style live capability catalog.
func (r *CapabilityRegistry) Snapshot(ctx context.Context) CapabilityCatalog {
	now := time.Now().UTC()
	if r != nil && r.nowFn != nil {
		now = r.nowFn()
	}
	catalog := CapabilityCatalog{
		GeneratedAt: now,
		Builtins:    DefaultBuiltinCapabilities(),
		Commands:    OwnerCommandCatalog(),
		Consumers:   []CapabilitySpec{},
		Policy:      "Only listed capabilities and workflows are executable. Unlisted tools or actions are declined directly as unsupported.",
	}
	if r == nil {
		return catalog
	}
	r.discoverMu.Lock()
	skillFilter := r.skillEnabledFn
	r.discoverMu.Unlock()
	liveTools, _ := r.resolvedDaguWorkflows(ctx)
	for _, s := range r.Specs {
		if s.Kind == "skill" && strings.TrimSpace(s.Name) != "" {
			if skillFilter != nil && !skillFilter(s.Name) {
				continue
			}
			catalog.Skills = append(catalog.Skills, s)
			continue
		}
		if s.Kind != "consumer" || strings.TrimSpace(s.Consumer) == "" {
			continue
		}
		cp := s
		cp.Operations = append([]string(nil), s.Operations...)
		cp.Workflows = append([]string(nil), s.Workflows...)
		if strings.EqualFold(strings.TrimSpace(s.Consumer), "consumer.dagu") {
			names := make([]string, 0, len(liveTools))
			for _, wt := range liveTools {
				names = append(names, wt.Name)
			}
			cp.Workflows = names
			cp.WorkflowTools = liveTools
		}
		catalog.Consumers = append(catalog.Consumers, cp)
	}
	return catalog
}

// FormatForPrompt renders a concise capability manifest injected into Lane 1/2 context_notes.
func (r *CapabilityRegistry) FormatForPrompt() string {
	return r.FormatForPromptContext(context.Background())
}

// FormatForPromptContext renders a concise capability manifest with live workflow discovery.
func (r *CapabilityRegistry) FormatForPromptContext(ctx context.Context) string {
	if r == nil {
		return ""
	}
	cat := r.Snapshot(ctx)
	var b strings.Builder
	b.WriteString("CAPABILITY MANIFEST (authoritative list of what this assistant supports right now):\n")
	b.WriteString("- Direct Lane 1 built-ins (ALWAYS answer directly with decision=\"fast_reply\" and complete_task=true; NEVER delegate to workers): conversation, greetings/pings, Q&A, brainstorming, summaries, live fleet/worker/device status, capability listing, and active task status.\n")
	if len(cat.Skills) > 0 {
		b.WriteString("- Read-only Lane 1 skills (invoke via decision=\"tool_call\" with tool_call.name and tool_call.input when live external info is needed; NEVER delegate these to workers):\n")
		for _, sk := range cat.Skills {
			b.WriteString(fmt.Sprintf("  * %s — %s\n", sk.Name, strings.TrimSpace(sk.Description)))
		}
	}
	var cmdNames []string
	for _, c := range cat.Commands {
		cmdNames = append(cmdNames, c.Usage)
	}
	b.WriteString("- Deterministic owner commands: " + strings.Join(cmdNames, ", ") + ".\n")
	if len(cat.Consumers) == 0 {
		b.WriteString("- Executable background consumers: NONE registered.\n")
	} else {
		b.WriteString("- Executable background consumers (ONLY delegate when the user explicitly requests one of these):\n")
		for _, s := range cat.Consumers {
			line := fmt.Sprintf("  * %s", s.Consumer)
			if len(s.Operations) > 0 {
				line += fmt.Sprintf(" (ops: %s)", strings.Join(s.Operations, ", "))
			}
			if len(s.Workflows) > 0 {
				line += fmt.Sprintf(" [allowed workflows/dags: %s]", strings.Join(s.Workflows, ", "))
			}
			if strings.TrimSpace(s.Description) != "" {
				line += " — " + strings.TrimSpace(s.Description)
			}
			b.WriteString(line + "\n")
		}
	}
	b.WriteString("- Unsupported requests: Acknowledge conversational deferrals without listing commands. Only if the user explicitly asks this assistant to run a tool, probe, DAG, or external action NOT listed above, reply directly with decision=\"fast_reply\" and complete_task=true stating clearly that it is not supported and suggesting the closest supported command/capability. NEVER invent DAG names or offload unsupported requests to workers.")
	return b.String()
}

// FormatUserFacing renders a clean, human-readable tool/capability inventory for /tools
// and direct assistant capability queries across Telegram, Cockpit, and other channels.
func (r *CapabilityRegistry) FormatUserFacing(ctx context.Context) string {
	cat := r.Snapshot(ctx)
	var b strings.Builder
	b.WriteString("Assistant Capabilities & Tools (live):\n")
	b.WriteString("\nDirect built-ins (no worker needed):")
	for _, bi := range cat.Builtins {
		fmt.Fprintf(&b, "\n- %s — %s", bi.Name, bi.Description)
	}
	if len(cat.Skills) > 0 {
		b.WriteString("\n\nRead-only skills (Lane 1 direct):")
		for _, sk := range cat.Skills {
			fmt.Fprintf(&b, "\n- %s — %s", sk.Name, sk.Description)
		}
	}
	b.WriteString("\n\nCommands (deterministic, $0):")
	for _, cmd := range cat.Commands {
		fmt.Fprintf(&b, "\n- %s — %s", cmd.Usage, cmd.Description)
	}
	b.WriteString("\n\nExecutable background tools/workflows:")
	if len(cat.Consumers) == 0 {
		b.WriteString("\n- None registered on this control plane.")
	} else {
		for _, c := range cat.Consumers {
			fmt.Fprintf(&b, "\n- %s", c.Consumer)
			if len(c.Operations) > 0 {
				fmt.Fprintf(&b, " (ops: %s)", strings.Join(c.Operations, ", "))
			}
			if strings.TrimSpace(c.Description) != "" {
				fmt.Fprintf(&b, " — %s", strings.TrimSpace(c.Description))
			}
			for _, wt := range c.WorkflowTools {
				if wt.Description != "" {
					fmt.Fprintf(&b, "\n  • dag:%s — %s", wt.Name, wt.Description)
				} else {
					fmt.Fprintf(&b, "\n  • dag:%s", wt.Name)
				}
			}
		}
	}
	b.WriteString("\n\nNote: Actions or workflows not listed above are not supported and will be declined directly.")
	return b.String()
}

// ValidateDelegate verifies whether a proposed DelegateSpec targets an enabled
// consumer and (for consumer.dagu) an allowed workflow/DAG name.
func (r *CapabilityRegistry) ValidateDelegate(spec *DelegateSpec) (bool, string) {
	return r.ValidateDelegateContext(context.Background(), spec)
}

// NormalizeConsumer maps bare delegate names to registered consumer identifiers.
func NormalizeConsumer(name string) string {
	name = strings.ToLower(strings.TrimSpace(name))
	if name != "" && !strings.Contains(name, ".") {
		return "consumer." + name
	}
	return name
}

// ValidateDelegateContext verifies DelegateSpec against enabled consumers and live-discovered workflows.
func (r *CapabilityRegistry) ValidateDelegateContext(ctx context.Context, spec *DelegateSpec) (bool, string) {
	if r == nil {
		return true, ""
	}
	if spec == nil || strings.TrimSpace(spec.Consumer) == "" {
		return false, "no registered consumer or workflow was specified"
	}
	consumerKey := NormalizeConsumer(spec.Consumer)
	capSpec, ok := r.consumers[consumerKey]
	if !ok {
		return false, fmt.Sprintf("consumer %q is not registered on this control plane", spec.Consumer)
	}
	if len(capSpec.Operations) > 0 {
		if strings.TrimSpace(spec.Operation) == "" {
			return false, fmt.Sprintf("operation is required for %s (supported: %s)", spec.Consumer, strings.Join(capSpec.Operations, ", "))
		}
		opAllowed := false
		for _, op := range capSpec.Operations {
			if strings.EqualFold(strings.TrimSpace(op), strings.TrimSpace(spec.Operation)) {
				opAllowed = true
				break
			}
		}
		if !opAllowed {
			return false, fmt.Sprintf("operation %q is not supported by %s (supported: %s)", spec.Operation, spec.Consumer, strings.Join(capSpec.Operations, ", "))
		}
	}
	if consumerKey == "consumer.dagu" {
		var in struct {
			DAG string `json:"dag"`
		}
		if err := json.Unmarshal(spec.Input, &in); err != nil || strings.TrimSpace(in.DAG) == "" {
			return false, "consumer.dagu requires a registered workflow name in input.dag"
		}
		liveTools, allowed := r.resolvedDaguWorkflows(ctx)
		if len(allowed) == 0 || !allowed[strings.ToLower(strings.TrimSpace(in.DAG))] {
			names := make([]string, 0, len(liveTools))
			for _, wt := range liveTools {
				names = append(names, wt.Name)
			}
			return false, fmt.Sprintf("workflow %q is not registered in consumer.dagu (available: %s)", in.DAG, strings.Join(names, ", "))
		}
	}
	return true, ""
}

// SupportedSummary returns a brief user-facing summary of enabled workflows/commands
// for unsupported-action fallback messages.
func (r *CapabilityRegistry) SupportedSummary() string {
	if r == nil {
		return "/tools, /status, /devices, /dispatch, /help"
	}
	cat := r.Snapshot(context.Background())
	var skillNames []string
	for _, sk := range cat.Skills {
		if n := strings.TrimSpace(sk.Name); n != "" {
			skillNames = append(skillNames, n)
		}
	}
	var parts []string
	for _, s := range cat.Consumers {
		if len(s.Workflows) > 0 {
			parts = append(parts, fmt.Sprintf("%s (%s)", s.Consumer, strings.Join(s.Workflows, ", ")))
		} else {
			parts = append(parts, s.Consumer)
		}
	}
	summary := "commands: /tools, /status, /devices, /issue, /dispatch, /help"
	if len(skillNames) > 0 {
		summary += "; skills: " + strings.Join(skillNames, ", ")
	}
	if len(parts) == 0 {
		return summary + " (no background workflows registered)"
	}
	return summary + "; workflows: " + strings.Join(parts, "; ")
}

// IsCapabilityQuery reports whether a user message asks what tools, skills,
// workflows, or capabilities the assistant supports.
func IsCapabilityQuery(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	if containsAny(lower, "fix bug", "implement ", "open pr", "review pr", "generate image", "enqueue_dag", "/dispatch") {
		return false
	}
	return containsAny(lower,
		"what tools", "which tools", "list tools", "available tools",
		"what skills", "which skills", "what capabilities", "what can you do",
		"what workflows", "which workflows", "what dags", "which dags",
		"有咩 tool", "有咩tools", "有咩工具", "有咩功能", "有咩 skill", "有咩workflow", "有咩 dag",
		"做到啲咩", "做到咩", "支援啲咩", "支援咩", "可以用咩工具", "可以用邊啲",
	)
}

// IsFleetStatusQuery reports whether a user message appears to be asking about
// live worker, device, node, or pipeline status so Lane 1 can inject fresh fleet
// state and answer directly without spawning a worker task.
func IsFleetStatusQuery(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	// Do not treat explicit action requests (fix/implement/dispatch/deploy/generate/run workflow) as read-only status queries.
	if containsAny(lower, "fix bug", "implement ", "open pr", "review pr", "generate image", "draw ", "/dispatch", "github-pr-review", "github-issue-fix", "enqueue_dag") {
		return false
	}
	hasEntity := containsAny(lower,
		"worker", "workers", "pipeline", "device", "devices", "node", "nodes",
		"fleet", "dagu", "xps", "companion", "mesh",
		"裝置", "節點", "邊部機", "邊個機",
	)
	if !hasEntity {
		return false
	}
	hasStatusAsk := containsAny(lower,
		"status", "state", "running", "busy", "idle", "online", "offline",
		"healthy", "degraded", "queue", "which", "who", "check", "show", "list",
		"狀態", "做緊", "跑緊", "開緊", "有邊個", "點樣", "ok", "正常", "在線", "離線", "清單",
	)
	return hasStatusAsk
}
