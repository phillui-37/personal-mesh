package companion

import (
	"encoding/json"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

type LocalOutboxItem struct {
	LocalID         string                            `json:"local_id"`
	ClientMutationID string                           `json:"client_mutation_id"`
	Request         contracts.MemoryMutationRequest   `json:"request"`
	State           string                            `json:"state"`
	Attempts        int                               `json:"attempts"`
	LastError       string                            `json:"last_error,omitempty"`
	ConflictID      string                            `json:"conflict_id,omitempty"`
	ServerRevision  int64                             `json:"server_revision,omitempty"`
	CreatedAt       time.Time                         `json:"created_at"`
	UpdatedAt       time.Time                         `json:"updated_at"`
}

type EpochReviewRequest struct {
	Decision string `json:"decision"`
	BaseRevision int64 `json:"base_revision"`
}

type EpochReviewResponse struct {
	State string `json:"state"`
	ClientMutationID string `json:"client_mutation_id"`
}

// DisposableCache stores the local projection of B-owned data.
type DisposableCache struct {
	LedgerEpoch    string                                  `json:"ledger_epoch,omitempty"`
	CursorRevision int64                                   `json:"cursor_revision"`
	LatestRevision int64                                   `json:"latest_revision"`
	Claims         map[string]contracts.SharedMemoryClaim  `json:"claims"`
	Tombstones     map[string]contracts.MemoryTombstone    `json:"tombstones"`
	Conflicts      []contracts.MemoryConflict              `json:"conflicts"`
	DeviceOutbox   []contracts.DeviceOutboxEvent           `json:"device_outbox"`
	LastSyncedAt   *time.Time                              `json:"last_synced_at,omitempty"`
}

// ResetForEpoch discards state that belongs to a prior ledger epoch.
func (c *DisposableCache) ResetForEpoch(epoch string) {
	c.Claims = map[string]contracts.SharedMemoryClaim{}
	c.Tombstones = map[string]contracts.MemoryTombstone{}
	c.CursorRevision = 0
	c.LatestRevision = 0
	c.LedgerEpoch = epoch
	c.Conflicts = []contracts.MemoryConflict{}
	c.DeviceOutbox = []contracts.DeviceOutboxEvent{}
	c.LastSyncedAt = nil
}

// CandidateCard represents an inferred item awaiting user confirmation.
type CandidateCard struct {
	CandidateID      string                   `json:"candidate_id"`
	RecordType       contracts.ClaimRecordType `json:"record_type"`
	Scope            string                   `json:"scope"`
	Subject          string                   `json:"subject,omitempty"`
	ContentBody      string                   `json:"content_body"`
	DataClass        contracts.DataClass      `json:"data_class"`
	AllowedPurposes  []string                 `json:"allowed_purposes,omitempty"`
	PermittedRoutes  []string                 `json:"permitted_routes,omitempty"`
	Pinned           bool                     `json:"pinned,omitempty"`
	SourceType       string                   `json:"source_type"`
	SourceID         string                   `json:"source_id,omitempty"`
	Status           string                   `json:"status"`
	MemoryID         string                   `json:"memory_id,omitempty"`
	LocalMutationID  string                   `json:"local_mutation_id,omitempty"`
	CreatedAt        time.Time                `json:"created_at"`
	UpdatedAt        time.Time                `json:"updated_at"`
}

// MutationCallResult contains the receipt or error returned by B.
type MutationCallResult struct {
	Receipt      contracts.MemoryMutationReceipt `json:"receipt"`
	StatusCode   int                             `json:"status_code"`
	ErrorCode    string                          `json:"error_code,omitempty"`
	ErrorMessage string                          `json:"error_message,omitempty"`
	LedgerEpoch string `json:"ledger_epoch,omitempty"`
}

// SyncSummary reports the outcomes of one local synchronization pass.
type SyncSummary struct {
	PushedCount           int  `json:"pushed_count"`
	ReplayedCount         int  `json:"replayed_count"`
	ConflictCount         int  `json:"conflict_count"`
	RejectedCount         int  `json:"rejected_count"`
	ForgottenRejectedCount int `json:"forgotten_rejected_count"`
	CacheRebuilt          bool `json:"cache_rebuilt"`
}

// MemoryView combines a cached claim with its local sync state.
type MemoryView struct {
	contracts.SharedMemoryClaim
	SyncState string `json:"sync_state"`
	LocalID   string `json:"local_id,omitempty"`
	LastError string `json:"last_error,omitempty"`
}

// ConflictView combines the server claim and proposed local mutation.
type ConflictView struct {
	Conflict        contracts.MemoryConflict        `json:"conflict"`
	ServerClaim     *contracts.SharedMemoryClaim    `json:"server_claim,omitempty"`
	ProposedPayload contracts.MemoryMutationRequest `json:"proposed_payload"`
}

// ConflictResolveRequest contains user-selected values for conflict resolution.
type ConflictResolveRequest struct {
	ContentBody    string                    `json:"content_body,omitempty"`
	ContentJSON    json.RawMessage           `json:"content_json,omitempty"`
	Scope          string                    `json:"scope,omitempty"`
	Subject        string                    `json:"subject,omitempty"`
	RecordType     contracts.ClaimRecordType `json:"record_type,omitempty"`
	DataClass      contracts.DataClass        `json:"data_class,omitempty"`
	ResolutionNote string                    `json:"resolution_note,omitempty"`
	Pinned         *bool                     `json:"pinned,omitempty"`
}

// LocalStatus summarizes daemon connectivity and local queue counts.
type LocalStatus struct {
	Online                bool       `json:"online"`
	LastSyncError         string     `json:"last_sync_error,omitempty"`
	OwnerID               string     `json:"owner_id"`
	DeviceID              string     `json:"device_id"`
	LedgerEpoch           string     `json:"ledger_epoch"`
	CursorRevision        int64      `json:"cursor_revision"`
	LatestRevision        int64      `json:"latest_revision"`
	PendingOutboxCount    int        `json:"pending_outbox_count"`
	OpenConflictCount     int        `json:"open_conflict_count"`
	PendingCandidateCount int        `json:"pending_candidate_count"`
	UnreadOutboxCount     int        `json:"unread_outbox_count"`
	LastSyncedAt          *time.Time `json:"last_synced_at,omitempty"`
}
