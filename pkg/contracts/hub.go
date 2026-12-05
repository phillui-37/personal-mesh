package contracts

import "time"

// GuardState represents the admission readiness of an inference or execution node.
type GuardState string

const (
	GuardReady    GuardState = "ready"
	GuardBusy     GuardState = "busy"
	GuardDraining GuardState = "draining"
	GuardOffline  GuardState = "offline"
)

// GuardStatus is returned by a node's admission guard endpoint (/guard/status).
type GuardStatus struct {
	State     GuardState `json:"state"`
	Reason    string     `json:"reason,omitempty"`
	CheckedAt time.Time  `json:"checked_at"`
}

// ModelInfo describes a model available on a node.
type ModelInfo struct {
	ID           string   `json:"id"`
	HotLoaded    bool     `json:"hot_loaded"`
	Capabilities []string `json:"capabilities,omitempty"`
}

// NodeRecord is published by each edge node to the VPS discovery hub.
type NodeRecord struct {
	NodeID         string      `json:"node_id"`
	LANGroup       string      `json:"lan_group,omitempty"`
	LANEndpoint    string      `json:"lan_endpoint,omitempty"`
	RelayEndpoint  string      `json:"relay_endpoint,omitempty"`
	GuardState     GuardState  `json:"guard_state"`
	GuardReason    string      `json:"guard_reason,omitempty"`
	MaxInflight    int         `json:"max_inflight"`
	ActiveInflight int         `json:"active_inflight"`
	Models         []ModelInfo `json:"models"`
	LastSeenAt     time.Time   `json:"last_seen_at"`
	TTLSeconds     int         `json:"ttl_seconds"`
}

// IsFresh reports whether the node heartbeat has not expired at now.
func (n NodeRecord) IsFresh(now time.Time) bool {
	ttl := n.TTLSeconds
	if ttl <= 0 {
		ttl = 30
	}
	return !n.LastSeenAt.IsZero() && now.Sub(n.LastSeenAt) <= time.Duration(ttl)*time.Second
}

// HasModel reports whether the node advertises modelID and whether it is hot-loaded.
func (n NodeRecord) HasModel(modelID string) (found bool, hotLoaded bool) {
	for _, m := range n.Models {
		if m.ID == modelID {
			return true, m.HotLoaded
		}
	}
	return false, false
}

// PoolNamespace prefixes enforce explicit local vs cloud routing boundaries.
const (
	PoolLocalPrefix  = "pool/local-"
	PoolCloudPrefix  = "pool/cloud-"
	PoolHybridPrefix = "pool/hybrid-"
)

// TransportKind identifies how an inference call reached its serving backend.
type TransportKind string

const (
	TransportLAN   TransportKind = "lan"
	TransportRelay TransportKind = "relay"
	TransportCloud TransportKind = "cloud"
)

// AuditRecord captures metadata for one inference call without logging secrets or raw prompts.
type AuditRecord struct {
	RequestID        string        `json:"request_id"`
	CallerID         string        `json:"caller_id"`
	RequestedModel   string        `json:"requested_model"`
	ResolvedPool     string        `json:"resolved_pool,omitempty"`
	ServedNode       string        `json:"served_node,omitempty"`
	Transport        TransportKind `json:"transport,omitempty"`
	ServedModel      string        `json:"served_model,omitempty"`
	Status           int           `json:"status"`
	Failovers        int           `json:"failovers"`
	TTFTMs           int64         `json:"ttft_ms"`
	TotalMs          int64         `json:"total_ms"`
	PromptTokens     int           `json:"prompt_tokens,omitempty"`
	CompletionTokens int           `json:"completion_tokens,omitempty"`
	ErrorCode        string        `json:"error_code,omitempty"`
	Timestamp        time.Time     `json:"timestamp"`
}

// OpenAIErrorPayload matches OpenAI-compatible JSON error envelopes.
type OpenAIErrorPayload struct {
	Error OpenAIErrorDetail `json:"error"`
}

type OpenAIErrorDetail struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code"`
	Reason  string `json:"reason,omitempty"`
}
