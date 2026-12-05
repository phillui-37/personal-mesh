package assistant

import (
	"encoding/json"
	"fmt"
	"strings"
)

// CapabilitySpec describes a single runtime capability exposed to Lane 1 triage
// (mirroring an MCP tool/skill manifest so the receptionist knows what exists
// and declines unsupported actions directly instead of offloading bogus work).
type CapabilitySpec struct {
	Name        string   `json:"name"`
	Kind        string   `json:"kind"` // builtin | command | consumer
	Consumer    string   `json:"consumer,omitempty"`
	Operations  []string `json:"operations,omitempty"`
	Workflows   []string `json:"workflows,omitempty"` // Allowed DAG/workflow names for consumer.dagu
	Description string   `json:"description"`
}

// CapabilityRegistry holds the runtime-verified set of capabilities available on
// this control plane.
type CapabilityRegistry struct {
	Specs         []CapabilitySpec
	consumers     map[string]CapabilitySpec
	allowedDAGs   map[string]bool
	hasDaguSpec   bool
}

// NewCapabilityRegistry constructs an indexed registry from registered specs.
func NewCapabilityRegistry(specs []CapabilitySpec) *CapabilityRegistry {
	reg := &CapabilityRegistry{
		Specs:       append([]CapabilitySpec(nil), specs...),
		consumers:   make(map[string]CapabilitySpec),
		allowedDAGs: make(map[string]bool),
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
		}
	}
	return reg
}

// FormatForPrompt renders a concise capability manifest injected into Lane 1
// (and Lane 2) triage context_notes.
func (r *CapabilityRegistry) FormatForPrompt() string {
	if r == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString("CAPABILITY MANIFEST (authoritative list of what this assistant supports right now):\n")
	b.WriteString("- Direct Lane 1 built-ins (ALWAYS answer directly with decision=\"fast_reply\" and complete_task=true; NEVER delegate to workers): conversation, greetings/pings, Q&A, brainstorming, summaries, live fleet/worker/device status (when provided in context_notes), and active task status.\n")
	b.WriteString("- Deterministic owner commands: /status, /devices, /dispatch <issue> [repo], /approve <task_id>, /reject <task_id>, /cancel <task_id>, /help.\n")
	var consumerLines []string
	for _, s := range r.Specs {
		if s.Kind != "consumer" || strings.TrimSpace(s.Consumer) == "" {
			continue
		}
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
		consumerLines = append(consumerLines, line)
	}
	if len(consumerLines) == 0 {
		b.WriteString("- Executable background consumers: NONE registered.\n")
	} else {
		b.WriteString("- Executable background consumers (ONLY delegate when the user explicitly requests one of these):\n")
		for _, line := range consumerLines {
			b.WriteString(line + "\n")
		}
	}
	b.WriteString("- Unsupported requests: If the user asks to run a tool, probe, DAG, or external action NOT listed above, reply directly with decision=\"fast_reply\" and complete_task=true stating clearly that it is not supported and suggesting the closest supported command/capability. NEVER invent DAG names or offload unsupported requests to workers.")
	return b.String()
}

// ValidateDelegate verifies whether a proposed DelegateSpec targets an enabled
// consumer and (for consumer.dagu) an allowed workflow/DAG name.
func (r *CapabilityRegistry) ValidateDelegate(spec *DelegateSpec) (bool, string) {
	if r == nil {
		return true, ""
	}
	if spec == nil || strings.TrimSpace(spec.Consumer) == "" {
		return false, "no registered consumer or workflow was specified"
	}
	consumerKey := strings.ToLower(strings.TrimSpace(spec.Consumer))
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
		if len(r.allowedDAGs) == 0 || !r.allowedDAGs[strings.ToLower(strings.TrimSpace(in.DAG))] {
			return false, fmt.Sprintf("workflow %q is not registered in consumer.dagu (available: %s)", in.DAG, strings.Join(capSpec.Workflows, ", "))
		}
	}
	return true, ""
}

// SupportedSummary returns a brief user-facing summary of enabled workflows/commands
// for unsupported-action fallback messages.
func (r *CapabilityRegistry) SupportedSummary() string {
	if r == nil {
		return "/status, /devices, /dispatch, /help"
	}
	var parts []string
	for _, s := range r.Specs {
		if s.Kind != "consumer" || strings.TrimSpace(s.Consumer) == "" {
			continue
		}
		if len(s.Workflows) > 0 {
			parts = append(parts, fmt.Sprintf("%s (%s)", s.Consumer, strings.Join(s.Workflows, ", ")))
		} else {
			parts = append(parts, s.Consumer)
		}
	}
	if len(parts) == 0 {
		return "commands: /status, /devices, /dispatch, /help (no background workflows registered)"
	}
	return "commands: /status, /devices, /dispatch, /help; workflows: " + strings.Join(parts, "; ")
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
