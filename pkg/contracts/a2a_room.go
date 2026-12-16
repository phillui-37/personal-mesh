package contracts

import "time"

// A2ARoomStatus represents the lifecycle state of a multi-agent collaboration room.
type A2ARoomStatus string

const (
	A2ARoomOpen   A2ARoomStatus = "open"
	A2ARoomClosed A2ARoomStatus = "closed"
)

// A2AMemberRole classifies a participant inside an A2A room.
type A2AMemberRole string

const (
	A2ARoleSuper    A2AMemberRole = "super"
	A2ARoleWorker   A2AMemberRole = "worker"
	A2ARoleReviewer A2AMemberRole = "reviewer"
	A2ARoleObserver A2AMemberRole = "observer"
)

func ValidA2AMemberRole(role A2AMemberRole) bool {
	switch role {
	case A2ARoleSuper, A2ARoleWorker, A2ARoleReviewer, A2ARoleObserver:
		return true
	default:
		return false
	}
}

// A2AMessageKind classifies an event appended to an A2A room stream.
type A2AMessageKind string

const (
	A2AMsgPost     A2AMessageKind = "post"
	A2AMsgAsk      A2AMessageKind = "ask"
	A2AMsgAnswer   A2AMessageKind = "answer"
	A2AMsgStatus   A2AMessageKind = "status"
	A2AMsgWatchdog A2AMessageKind = "watchdog"
)

// A2AAskStatus tracks the lifecycle of a structured agent-to-agent question.
type A2AAskStatus string

const (
	A2AAskOpen      A2AAskStatus = "open"
	A2AAskAnswered  A2AAskStatus = "answered"
	A2AAskTimedOut  A2AAskStatus = "timed_out"
	A2AAskCancelled A2AAskStatus = "cancelled"
)

// A2ARoom represents a task-scoped cross-device collaboration room.
// Private owner memory and high-risk approvals are hard-isolated from rooms in code.
type A2ARoom struct {
	RoomID              string        `json:"room_id"`
	OwnerID             string        `json:"owner_id"`
	Title               string        `json:"title"`
	Topic               string        `json:"topic,omitempty"`
	TaskContext         string        `json:"task_context,omitempty"`
	AllowedMemoryScopes []string      `json:"allowed_memory_scopes"`
	Status              A2ARoomStatus `json:"status"`
	DefaultAskBudget    int           `json:"default_ask_budget"`
	StaleTimeoutSeconds int           `json:"stale_timeout_seconds"`
	CreatedBy           string        `json:"created_by,omitempty"`
	RoomClock           int64         `json:"room_clock"`
	LatestSeq           int64         `json:"latest_seq"`
	MemberCount         int           `json:"member_count"`
	OpenAsksCount       int           `json:"open_asks_count"`
	CreatedAt           time.Time     `json:"created_at"`
	UpdatedAt           time.Time     `json:"updated_at"`
	ClosedAt            *time.Time    `json:"closed_at,omitempty"`
}

// A2ARoomMember records an agent participating in an A2A room.
type A2ARoomMember struct {
	RoomID       string        `json:"room_id"`
	AgentID      string        `json:"agent_id"`
	DeviceID     string        `json:"device_id,omitempty"`
	Role         A2AMemberRole `json:"role"`
	Capabilities []string      `json:"capabilities"`
	LastReadSeq  int64         `json:"last_read_seq"`
	LastSeenAt   time.Time     `json:"last_seen_at"`
	JoinedAt     time.Time     `json:"joined_at"`
}

// A2ARoomMessage is a single-writer ordered message inside an A2A room.
// Messages converge deterministically via (lamport_clock, sender_node, seq).
type A2ARoomMessage struct {
	Seq          int64          `json:"seq"`
	MessageID    string         `json:"message_id"`
	RoomID       string         `json:"room_id"`
	SenderAgent  string         `json:"sender_agent"`
	SenderNode   string         `json:"sender_node"`
	SenderSeq    int64          `json:"sender_seq"`
	LamportClock int64          `json:"lamport_clock"`
	Kind         A2AMessageKind `json:"kind"`
	Body         string         `json:"body"`
	Mentions     []string       `json:"mentions"`
	ReplyTo      string         `json:"reply_to,omitempty"`
	AskID        string         `json:"ask_id,omitempty"`
	ParentAskID  string         `json:"parent_ask_id,omitempty"`
	AskTarget    string         `json:"ask_target,omitempty"`
	AskChain     []string       `json:"ask_chain,omitempty"`
	AskBudget    int            `json:"ask_budget,omitempty"`
	AskStatus    A2AAskStatus   `json:"ask_status,omitempty"`
	CreatedAt    time.Time      `json:"created_at"`
}

// A2ACreateRoomRequest creates a new task-scoped collaboration room.
type A2ACreateRoomRequest struct {
	RoomID              string   `json:"room_id,omitempty"`
	Title               string   `json:"title"`
	Topic               string   `json:"topic,omitempty"`
	TaskContext         string   `json:"task_context,omitempty"`
	AllowedMemoryScopes []string `json:"allowed_memory_scopes,omitempty"`
	DefaultAskBudget    int      `json:"default_ask_budget,omitempty"`
	StaleTimeoutSeconds int      `json:"stale_timeout_seconds,omitempty"`
	CreatedBy           string   `json:"created_by,omitempty"`
}

// A2AJoinRoomRequest registers or refreshes an agent's membership in a room.
type A2AJoinRoomRequest struct {
	AgentID      string        `json:"agent_id"`
	DeviceID     string        `json:"device_id,omitempty"`
	Role         A2AMemberRole `json:"role,omitempty"`
	Capabilities []string      `json:"capabilities,omitempty"`
}

// A2APostMessageRequest appends a single-writer message to a room stream.
type A2APostMessageRequest struct {
	SenderAgent  string         `json:"sender_agent"`
	SenderNode   string         `json:"sender_node,omitempty"`
	SenderSeq    int64          `json:"sender_seq,omitempty"`
	LamportClock int64          `json:"lamport_clock,omitempty"`
	Kind         A2AMessageKind `json:"kind,omitempty"`
	Body         string         `json:"body"`
	Mentions     []string       `json:"mentions,omitempty"`
	ReplyTo      string         `json:"reply_to,omitempty"`
	AskID        string         `json:"ask_id,omitempty"`
}

// A2AAskRequest submits a structured agent-to-agent question guarded by cycle detection and budget halving.
type A2AAskRequest struct {
	SenderAgent  string `json:"sender_agent"`
	SenderNode   string `json:"sender_node,omitempty"`
	SenderSeq    int64  `json:"sender_seq,omitempty"`
	LamportClock int64  `json:"lamport_clock,omitempty"`
	TargetAgent  string `json:"target_agent"`
	Body         string `json:"body"`
	ParentAskID  string `json:"parent_ask_id,omitempty"`
	Budget       int    `json:"budget,omitempty"`
}

// A2APostResult returns the persisted message and explicit @mention wakeup targets.
type A2APostResult struct {
	Message     A2ARoomMessage `json:"message"`
	WakeTargets []string       `json:"wake_targets"`
	RoomClock   int64          `json:"room_clock"`
}

// A2AReadResponse returns resumable cursor-ordered messages for an agent.
type A2AReadResponse struct {
	RoomID       string           `json:"room_id"`
	Messages     []A2ARoomMessage `json:"messages"`
	NextSeq      int64            `json:"next_seq"`
	RoomClock    int64            `json:"room_clock"`
	WakeRequired bool             `json:"wake_required"`
	OpenAsks     []A2ARoomMessage `json:"open_asks"`
}

// A2ARoomDetail aggregates room metadata, members, open asks, and recent messages for Cockpit and MCP inspection.
type A2ARoomDetail struct {
	Room     A2ARoom          `json:"room"`
	Members  []A2ARoomMember  `json:"members"`
	Messages []A2ARoomMessage `json:"messages"`
	OpenAsks []A2ARoomMessage `json:"open_asks"`
}

// A2AMemorySearchRequest queries room-scoped non-private shared memory.
type A2AMemorySearchRequest struct {
	AgentID  string `json:"agent_id,omitempty"`
	Query    string `json:"query,omitempty"`
	Scope    string `json:"scope,omitempty"`
	MaxItems int    `json:"max_items,omitempty"`
	MaxChars int    `json:"max_chars,omitempty"`
}

// A2AMemorySearchItem is a single sanitized public memory claim visible to an A2A room.
type A2AMemorySearchItem struct {
	MemoryID          string            `json:"memory_id"`
	Scope             string            `json:"scope"`
	RecordType        ClaimRecordType   `json:"record_type"`
	Subject           string            `json:"subject,omitempty"`
	ContentBody       string            `json:"content_body"`
	Tags              []string          `json:"tags,omitempty"`
	VerificationState VerificationState `json:"verification_state"`
	ServerRevision    int64             `json:"server_revision"`
}

// A2AMemorySearchResponse returns room-isolated memory matches and explicit isolation metadata.
type A2AMemorySearchResponse struct {
	RoomID         string                `json:"room_id"`
	AllowedScopes  []string              `json:"allowed_scopes"`
	Items          []A2AMemorySearchItem `json:"items"`
	ExcludedCount  int                   `json:"excluded_count"`
	IsolationNote  string                `json:"isolation_note"`
}

// A2ASweepResult reports deterministic watchdog timeouts processed with zero LLM calls.
type A2ASweepResult struct {
	TimedOutCount int              `json:"timed_out_count"`
	WatchdogMsgs  []A2ARoomMessage `json:"watchdog_messages"`
}
