package contracts

import "time"

type AspectID string
const (
	AspectCore AspectID = "core"
	AspectWork AspectID = "work"
	AspectPersonalDev AspectID = "personal_dev"
	AspectDaily AspectID = "daily"
)
type SlotKind string
const (
	SlotPinnedRules SlotKind = "pinned_rules"
	SlotStableProfile SlotKind = "stable_profile"
	SlotAdaptivePreferences SlotKind = "adaptive_preferences"
	SlotActiveContext SlotKind = "active_context"
)
type EpistemicTag string
const (
	TagUserStated EpistemicTag = "user_stated"
	TagObservedPattern EpistemicTag = "observed_pattern"
	TagInferredCandidate EpistemicTag = "inferred_candidate"
)
type RiskTier string
const (
	Tier1 RiskTier = "tier1"
	Tier2 RiskTier = "tier2"
	Tier3 RiskTier = "tier3"
)
type DeltaOp string
const (
	OpAddCandidate DeltaOp = "add_candidate"
	OpReinforce DeltaOp = "reinforce"
	OpProposeSupersede DeltaOp = "propose_supersede"
	OpExpire DeltaOp = "expire"
	OpProposeNewAspect DeltaOp = "propose_new_aspect"
)
type SlotState string
const (
	StateCandidate SlotState = "candidate"
	StateActive SlotState = "active"
	StateReview SlotState = "review"
	StateExpired SlotState = "expired"
	StateRejected SlotState = "rejected"
)

type SnapshotSource struct { MemoryID string `json:"memory_id"`; ServerRevision int64 `json:"server_revision"` }
type SnapshotSlot struct {
	SlotID string `json:"slot_id"`; Key string `json:"key"`; ValueCode string `json:"value_code"`; Scope string `json:"scope"`
	Aspect AspectID `json:"aspect"`; Kind SlotKind `json:"kind"`; Tag EpistemicTag `json:"tag"`; Tier RiskTier `json:"tier"`
	State SlotState `json:"state"`; SensitivityClass DataClass `json:"sensitivity_class"`; Sources []SnapshotSource `json:"sources"`
	EvidenceCount int `json:"evidence_count"`; LastReinforcedAt time.Time `json:"last_reinforced_at"`; ExpiresAt *time.Time `json:"expires_at,omitempty"`
}
type UserSnapshot struct { OwnerID string `json:"owner_id"`; LedgerEpoch string `json:"ledger_epoch"`; SnapshotVersion int64 `json:"snapshot_version"`; ParentVersion int64 `json:"parent_version"`; BaseRevision int64 `json:"base_revision"`; CompiledByModel string `json:"compiled_by_model"`; CreatedAt time.Time `json:"created_at"`; Slots []SnapshotSlot `json:"slots"` }
type SnapshotPatch struct { Op DeltaOp `json:"op"`; SlotID string `json:"slot_id"`; Key string `json:"key"`; ValueCode string `json:"value_code"`; Scope string `json:"scope"`; SessionID string `json:"session_id"`; Aspect AspectID `json:"aspect"`; Kind SlotKind `json:"kind"`; Tag EpistemicTag `json:"tag"`; Tier RiskTier `json:"tier"`; Sources []SnapshotSource `json:"sources"`; ExpiresAt *time.Time `json:"expires_at,omitempty"` }
type CompileRequest struct { OwnerID string `json:"owner_id"`; DeviceID string `json:"device_id"`; ExpectedLedgerEpoch string `json:"expected_ledger_epoch"`; CommandID string `json:"command_id"`; CompiledByModel string `json:"compiled_by_model"`; ParentVersion int64 `json:"parent_version"`; FromRevision int64 `json:"from_revision"`; ThroughRevision int64 `json:"through_revision"`; Patches []SnapshotPatch `json:"patches"` }
type AspectProposal struct { ProposalID string `json:"proposal_id"`; Aspect AspectID `json:"aspect"`; Sources []SnapshotSource `json:"sources"`; Status string `json:"status"` }
type ProposalList struct { Proposals []AspectProposal `json:"proposals"` }
type AspectDecision struct { Write Write `json:"write"`; ProposalID string `json:"proposal_id"`; Decision string `json:"decision"` }
type SlotDecision struct { Write Write `json:"write"`; SlotID string `json:"slot_id"`; Decision string `json:"decision"` }
type Write struct { Identity Identity `json:"identity"`; ExpectedLedgerEpoch string `json:"expected_ledger_epoch"`; CommandID string `json:"command_id"`; ParentVersion int64 `json:"parent_version"` }
type Identity struct { OwnerID string `json:"owner_id"`; DeviceID string `json:"device_id"` }
type RollbackRequest struct { Write Write `json:"write"`; TargetVersion int64 `json:"target_version"` }
type SnapshotChange struct { SlotID string `json:"slot_id"`; Change string `json:"change"`; SourceMemoryIDs []string `json:"source_memory_ids"` }
type SnapshotDigest struct { DigestID string `json:"digest_id"`; LedgerEpoch string `json:"ledger_epoch"`; FromVersion int64 `json:"from_version"`; ToVersion int64 `json:"to_version"`; Changes []SnapshotChange `json:"changes"` }
type DigestQuery struct { Identity Identity `json:"identity"`; AfterVersion int64 `json:"after_version"` }
type DigestList struct { Digests []SnapshotDigest `json:"digests"` }
type SnapshotQuery struct { Identity Identity `json:"identity"`; Aspect AspectID `json:"aspect"`; TaskTags []string `json:"task_tags,omitempty"`; Purpose string `json:"purpose"`; ModelRoute string `json:"model_route"` }
type TurnMaterial struct { MaterialID string `json:"material_id"`; Kind string `json:"kind"`; RefID string `json:"ref_id"`; SHA256 string `json:"sha256"`; Scope string `json:"scope"`; Aspect AspectID `json:"aspect"`; Sources []SnapshotSource `json:"sources"` }
type TurnContextManifest struct { OwnerID string `json:"owner_id"`; DeviceID string `json:"device_id"`; LedgerEpoch string `json:"ledger_epoch"`; TurnID string `json:"turn_id"`; RequestID string `json:"request_id"`; ModelRoute string `json:"model_route"`; Purpose string `json:"purpose"`; SnapshotVersion int64 `json:"snapshot_version"`; LoadedAspects []AspectID `json:"loaded_aspects"`; Materials []TurnMaterial `json:"materials"`; RecordedAt time.Time `json:"recorded_at"` }
type TraceMaterial struct { MaterialID string `json:"material_id"`; Kind string `json:"kind"`; Display string `json:"display"`; Material *TurnMaterial `json:"material,omitempty"` }
type TurnAttribution struct { Passage string `json:"passage"`; MaterialIDs []string `json:"material_ids"` }
type TurnTraceQuery struct { Identity Identity `json:"identity"`; TurnID string `json:"turn_id"`; LedgerEpoch string `json:"ledger_epoch"`; Passage string `json:"passage"` }
type TurnContextTraceResponse struct { TurnID string `json:"turn_id"`; RequestID string `json:"request_id"`; LedgerEpoch string `json:"ledger_epoch"`; ModelRoute string `json:"model_route"`; Purpose string `json:"purpose"`; SnapshotVersion int64 `json:"snapshot_version"`; LoadedAspects []AspectID `json:"loaded_aspects"`; SuppliedContext []TraceMaterial `json:"supplied_context"`; BestEffortAttribution []TurnAttribution `json:"best_effort_attribution"` }
type AspectCandidateScore struct { Aspect AspectID `json:"aspect"`; Confidence float64 `json:"confidence"` }
