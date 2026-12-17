package contracts

import "time"

// Signal priority tiers for the PostgreSQL durable priority queue.
// Lower numbers have higher priority.
const (
	PriorityUrgent      = 0 // Direct owner message, explicit approval, or cancel interrupt
	PriorityInteractive = 1 // Interactive thread follow-up or group mention
	PriorityEvent       = 2 // Non-user events (GitHub webhooks, Dagu/agent results, offloaded jobs)
	PriorityBackground  = 3 // Scheduled cron, dreaming, and maintenance
)

// Execution lanes isolate interactive user responsiveness from async backend work.
const (
	LaneInteractive = "interactive"
	LaneBackend     = "backend"
)

// Specialist backend execution pools selected by the backend classifier.
const (
	PoolDeterministic  = "deterministic"   // Zero-LLM deterministic actions (label, close dup, merge approved PR, ack)
	PoolMechanical     = "mechanical"      // Low-cost/fast model (summaries, light triage, draft replies)
	PoolCodingStandard = "coding_standard" // Sandboxed repo/code/test workers via Dagu (Codex, OpenCode, agy --sandbox)
	PoolDeepPlanner    = "deep_planner"    // Strong reasoning model for complex architecture or multi-repo debugging
)

// FollowUpKind classifies an owner message arriving while a task in the same conversation is active.
const (
	FollowUpIndependent   = "independent"
	FollowUpClarification = "clarification"
	FollowUpRefinement    = "refinement"
	FollowUpCancel        = "cancel"
)

// Canonical channel event kinds.
const (
	EventMessage     = "message"
	EventEdit        = "edit"
	EventDelete      = "delete"
	EventApproval    = "approval"
	EventReaction    = "reaction"
	EventCancel      = "cancel"
	EventWebhook     = "webhook"
	EventAgentResult = "agent_result"
	EventCron        = "cron"
)

// AttachmentRef carries an opaque pointer and integrity hash for media or documents.
type AttachmentRef struct {
	ID       string `json:"id,omitempty"`
	URI      string `json:"uri,omitempty"`
	MimeType string `json:"mime_type,omitempty"`
	Filename string `json:"filename,omitempty"`
	SHA256   string `json:"sha256,omitempty"`
	Size     int64  `json:"size,omitempty"`
}

// ChannelMessage is the provider-agnostic canonical ingress envelope accepted by MessageAggregator.
type ChannelMessage struct {
	Provider       string          `json:"provider"`
	AccountID      string          `json:"account_id"`
	SourceEventID  string          `json:"source_event_id"`
	PrincipalID    string          `json:"principal_id,omitempty"`
	EventKind      string          `json:"event_kind,omitempty"`
	ConversationID string          `json:"conversation_id,omitempty"`
	ThreadID       string          `json:"thread_id,omitempty"`
	ReplyToID      string          `json:"reply_to_id,omitempty"`
	ReplyTarget    *ReplyTarget    `json:"reply_target,omitempty"`
	Text           string          `json:"text,omitempty"`
	IsDirect       bool            `json:"is_direct,omitempty"`
	Attachments    []AttachmentRef `json:"attachments,omitempty"`
	Metadata       map[string]any  `json:"metadata,omitempty"`
	EmittedAt      time.Time       `json:"emitted_at"`
}

// ApprovalBinding cryptographically binds a human approval to exact target revisions and action payload.
// PayloadBase64 preserves the exact approved bytes byte-for-byte across PostgreSQL JSONB storage.
type ApprovalBinding struct {
	Repo          string `json:"repo,omitempty"`
	BaseSHA       string `json:"base_sha,omitempty"`
	HeadSHA       string `json:"head_sha,omitempty"`
	Action        string `json:"action"`
	PayloadSHA256 string `json:"payload_sha256"`
	PayloadBase64 string `json:"payload_base64,omitempty"`
	TaskRevision  int    `json:"task_revision,omitempty"`

	// G3 generalized L2 write binding fields (additive, backwards-compatible).
	Account         string     `json:"account,omitempty"`
	Target          string     `json:"target,omitempty"`
	ResourceVersion string     `json:"resource_version,omitempty"`
	ExpiresAt       *time.Time `json:"expires_at,omitempty"`
	PolicyRevision  string     `json:"policy_revision,omitempty"`
}
