package contracts

import (
	"encoding/json"
	"time"
)

// Signal is the universal normalized envelope for all emitters (IM, email, GitHub, cron, consumers, nodes).
type Signal struct {
	SchemaVersion  string          `json:"schema_version"`
	Source         string          `json:"source"`
	EventID        string          `json:"event_id"`
	EmittedAt      time.Time       `json:"emitted_at"`
	Actor          string          `json:"actor,omitempty"`
	ReplyTarget    *ReplyTarget    `json:"reply_target,omitempty"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload"`
	Priority       *int            `json:"priority,omitempty"`
	Lane           string          `json:"lane,omitempty"`
	Provider       string          `json:"provider,omitempty"`
	AccountID      string          `json:"account_id,omitempty"`
	ConversationID string          `json:"conversation_id,omitempty"`
	ThreadID       string          `json:"thread_id,omitempty"`
	ReplyToID      string          `json:"reply_to_id,omitempty"`
	EventKind      string          `json:"event_kind,omitempty"`
	IsDirect       *bool           `json:"is_direct,omitempty"`
}

type ReplyTarget struct {
	Channel string `json:"channel"`
	Address string `json:"address"`
}

// TaskStatus defines the finite state machine for assistant-tracked tasks.
type TaskStatus string

const (
	TaskNew             TaskStatus = "new"
	TaskActive          TaskStatus = "active"
	TaskWaitingUser     TaskStatus = "waiting_user"
	TaskWaitingConsumer TaskStatus = "waiting_consumer"
	TaskWaitingWorker   TaskStatus = "waiting_worker"
	TaskWaitingApproval TaskStatus = "waiting_approval"
	TaskCompleted       TaskStatus = "completed"
	TaskFailed          TaskStatus = "failed"
	TaskCancelled       TaskStatus = "cancelled"
)

// ValidTaskTransition enforces the task lifecycle state machine.
func ValidTaskTransition(from, to TaskStatus) bool {
	if from == to {
		return false
	}
	switch from {
	case TaskNew:
		return to == TaskActive || to == TaskCancelled
	case TaskActive:
		return to == TaskWaitingUser || to == TaskWaitingConsumer || to == TaskWaitingWorker ||
			to == TaskWaitingApproval || to == TaskCompleted || to == TaskFailed || to == TaskCancelled
	case TaskWaitingUser:
		return to == TaskActive || to == TaskCancelled || to == TaskFailed
	case TaskWaitingConsumer:
		return to == TaskActive || to == TaskWaitingWorker || to == TaskFailed || to == TaskCancelled
	case TaskWaitingWorker:
		return to == TaskWaitingConsumer || to == TaskActive || to == TaskFailed || to == TaskCancelled
	case TaskWaitingApproval:
		return to == TaskWaitingUser || to == TaskActive || to == TaskCancelled || to == TaskFailed
	default:
		return false
	}
}

// IssueDraftContext retains the inputs needed while a draft awaits owner changes.
type IssueDraftContext struct {
	Question      string `json:"question,omitempty"`
	PreviousDraft string `json:"previous_draft,omitempty"`
	Text          string `json:"text"`
	Repo          string `json:"repo"`
	Template      string `json:"template"`
}

type Task struct {
	IssueDraft        *IssueDraftContext `json:"-"`
	ParentTaskID      string             `json:"parent_task_id,omitempty"`
	ID                string             `json:"id"`
	Title             string             `json:"title"`
	Status            TaskStatus         `json:"status"`
	OriginChannel     *ReplyTarget       `json:"origin_channel,omitempty"`
	Summary           string             `json:"summary,omitempty"`
	ConversationID    string             `json:"conversation_id,omitempty"`
	TurnID            int64              `json:"turn_id,omitempty"`
	Revision          int                `json:"revision,omitempty"`
	SupersededBy      string             `json:"superseded_by,omitempty"`
	CancelRequestedAt *time.Time         `json:"cancel_requested_at,omitempty"`
	Pool              string             `json:"pool,omitempty"`
	Domain            Domain             `json:"domain,omitempty"`
	ApprovalBinding   *ApprovalBinding   `json:"approval_binding,omitempty"`
	CreatedAt         time.Time          `json:"created_at"`
	UpdatedAt         time.Time          `json:"updated_at"`
}

type TaskEvent struct {
	ID            string     `json:"id"`
	TaskID        string     `json:"task_id"`
	SignalSource  string     `json:"signal_source"`
	SignalEventID string     `json:"signal_event_id"`
	FromStatus    TaskStatus `json:"from_status,omitempty"`
	ToStatus      TaskStatus `json:"to_status"`
	Rationale     string     `json:"rationale"`
	CreatedAt     time.Time  `json:"created_at"`
}

type OutboxStatus string

const (
	OutboxUncertain OutboxStatus = "uncertain"
	OutboxPending   OutboxStatus = "pending"
	OutboxDelivered OutboxStatus = "delivered"
	OutboxDropped   OutboxStatus = "dropped"
	OutboxFailed    OutboxStatus = "failed"
)

type OutboxAction struct {
	ActionID    string          `json:"action_id"`
	TaskID      string          `json:"task_id"`
	Consumer    string          `json:"consumer"`
	Operation   string          `json:"operation"`
	Payload     json.RawMessage `json:"payload"`
	Status      OutboxStatus    `json:"status"`
	Attempts    int             `json:"attempts"`
	LastError   string          `json:"last_error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	DeliveredAt *time.Time      `json:"delivered_at,omitempty"`
}

type ConsumerConstraints struct {
	DataPolicy          string            `json:"data_policy"`
	DeadlineAt          *time.Time        `json:"deadline_at,omitempty"`
	WorkerSelector      map[string]string `json:"worker_selector,omitempty"`
	AllowedTools        []string          `json:"allowed_tools,omitempty"`
	AllowedDestinations []string          `json:"allowed_destinations,omitempty"`
}

// Domain describes data access, independently of the lane scheduling the work.
type Domain string

const (
	DomainOps      Domain = "ops"
	DomainPersonal Domain = "personal"
)

type PrivilegeLevel string

const (
	PrivilegeL0 PrivilegeLevel = "L0" // disabled
	PrivilegeL1 PrivilegeLevel = "L1" // read only
	PrivilegeL2 PrivilegeLevel = "L2" // approved writes
	PrivilegeL3 PrivilegeLevel = "L3" // bounded automation
)

type WorkIntent struct {
	SchemaVersion           string                `json:"schema_version"`
	ActionID                string                `json:"action_id"`
	TaskID                  string                `json:"task_id"`
	Consumer                string                `json:"consumer"`
	Operation               string                `json:"operation"`
	Domain                  Domain                `json:"domain,omitempty"`
	Account                 string                `json:"account,omitempty"`
	PolicyRevision          string                `json:"policy_revision,omitempty"`
	Constraints             ConsumerConstraints   `json:"constraints"`
	ApprovalBinding         *ApprovalBinding      `json:"approval_binding,omitempty"`
	Input                   json.RawMessage       `json:"input"`
	ExpectedOutput          map[string]any        `json:"expected_output,omitempty"`
	SuppliedMemoryRevisions []SuppliedRevisionRef `json:"supplied_memory_revisions,omitempty"`
	AcceptanceChecks        []string              `json:"acceptance_checks,omitempty"`
}

type ArtifactRef struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type ConsumerResult struct {
	ActionID           string        `json:"action_id"`
	TaskID             string        `json:"task_id"`
	Status             string        `json:"status"` // succeeded | failed | deferred | dropped | cancelled
	ExternalRunID      string        `json:"external_run_id,omitempty"`
	ExternalMessageID  string        `json:"external_message_id,omitempty"`
	ExternalMessageIDs []string      `json:"external_message_ids,omitempty"`
	WorkerID           string        `json:"worker_id,omitempty"`
	FailedStep         string        `json:"failed_step,omitempty"`
	Summary            string        `json:"summary,omitempty"`
	Artifacts          []ArtifactRef `json:"artifacts,omitempty"`
	Error              string        `json:"error,omitempty"`
}

// PreWriteError marks a consumer error confirmed to have occurred before any
// remote mutation request was sent (such as a read-only deduplication GET).
// Dispatchers may safely retry these failures instead of leaving non-idempotent
// outbox actions permanently uncertain.
type PreWriteError struct {
	Err error
}

func (e *PreWriteError) Error() string {
	if e == nil || e.Err == nil {
		return "pre-write error"
	}
	return e.Err.Error()
}

func (e *PreWriteError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Memory & Dreaming contracts

type MemoryKind string

const (
	MemoryPreference MemoryKind = "preference"
	MemoryFact       MemoryKind = "fact"
	MemoryProject    MemoryKind = "project"
	MemoryLesson     MemoryKind = "lesson"
)

type MemoryStatus string

const (
	MemoryActive     MemoryStatus = "active"
	MemorySuperseded MemoryStatus = "superseded"
	MemoryRetracted  MemoryStatus = "retracted"
)

type MemorySource string

const (
	MemorySourceAssistant MemorySource = "assistant_inferred"
	MemorySourceDream     MemorySource = "dream_consolidated"
	MemorySourceHumanEdit MemorySource = "human_edit"
)

type MemoryEntry struct {
	ID           string       `json:"id"`
	Kind         MemoryKind   `json:"kind"`
	Scope        string       `json:"scope"`
	Statement    string       `json:"statement"`
	EvidenceRefs []string     `json:"evidence_refs"`
	Source       MemorySource `json:"source"`
	Status       MemoryStatus `json:"status"`
	SupersededBy string       `json:"superseded_by,omitempty"`
	DreamRunID   string       `json:"dream_run_id,omitempty"`
	CreatedAt    time.Time    `json:"created_at"`
	UpdatedAt    time.Time    `json:"updated_at"`
	ValidUntil   *time.Time   `json:"valid_until,omitempty"`
	Revision     int          `json:"revision"`
}

type ImprovementTier string

const (
	TierAutoApply      ImprovementTier = "tier_a"
	TierShadowMeasured ImprovementTier = "tier_b"
	TierHumanApproval  ImprovementTier = "tier_c"
)

type ImprovementProposal struct {
	ID          string          `json:"id"`
	DreamRunID  string          `json:"dream_run_id"`
	Tier        ImprovementTier `json:"tier"`
	Target      string          `json:"target"`
	Description string          `json:"description"`
	Diff        string          `json:"diff"`
	Evidence    []string        `json:"evidence_refs"`
	Applied     bool            `json:"applied"`
	CreatedAt   time.Time       `json:"created_at"`
}

type DreamRun struct {
	SourceSignalID string    `json:"source_signal_id,omitempty"`
	ID             string    `json:"id"`
	StartedAt      time.Time `json:"started_at"`
	FinishedAt     time.Time `json:"finished_at,omitempty"`
	WatermarkFrom  time.Time `json:"watermark_from"`
	WatermarkTo    time.Time `json:"watermark_to"`
	SignalsScanned int       `json:"signals_scanned"`
	EntriesUpdated int       `json:"entries_updated"`
	EntriesPruned  int       `json:"entries_pruned"`
	ProposalsCount int       `json:"proposals_count"`
	Status         string    `json:"status"` // completed | skipped | failed | rolled_back
	Error          string    `json:"error,omitempty"`
}
