package contracts

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"sort"
	"time"
)

var handoffIdentifierPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// IsSafeHandoffIdentifier reports whether id is valid as a handoff identifier.
func IsSafeHandoffIdentifier(id string) bool {
	return handoffIdentifierPattern.MatchString(id)
}

func CanonicalOfferHash(offer HandoffOffer) (string, error) {
	canonical := offer
	canonical.Deadline = offer.Deadline.UTC()
	canonical.AllowedTools = append([]string{}, offer.AllowedTools...)
	sort.Strings(canonical.AllowedTools)
	canonical.AllowedDestinations = append([]string{}, offer.AllowedDestinations...)
	sort.Strings(canonical.AllowedDestinations)
	canonical.AcceptanceChecks = append([]string{}, offer.AcceptanceChecks...)
	sort.Strings(canonical.AcceptanceChecks)
	canonical.InputRefs = append([]ArtifactHashRef{}, offer.InputRefs...)
	sort.Slice(canonical.InputRefs, func(i, j int) bool { return canonical.InputRefs[i].URI < canonical.InputRefs[j].URI })
	canonical.SuppliedMemoryRevisions = append([]SnapshotSource{}, offer.SuppliedMemoryRevisions...)
	sort.Slice(canonical.SuppliedMemoryRevisions, func(i, j int) bool {
		return canonical.SuppliedMemoryRevisions[i].MemoryID < canonical.SuppliedMemoryRevisions[j].MemoryID
	})
	raw, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

type HandoffTemplate struct {
	ContractVersion     string   `json:"contract_version"`
	DaguDAG             string   `json:"dagu_dag"`
	AllowedTools        []string `json:"allowed_tools"`
	AllowedDestinations []string `json:"allowed_destinations"`
	AcceptanceChecks    []string `json:"acceptance_checks"`
}

type HandoffOffer struct {
	HandoffTemplate
	ClientRequestID         string                `json:"client_request_id"`
	TaskID                  string                `json:"task_id,omitempty"`
	PromiseID               string                `json:"promise_id,omitempty"`
	InputRefs               []ArtifactHashRef     `json:"input_refs"`
	Deadline                time.Time             `json:"deadline"`
	SuppliedMemoryRevisions []SnapshotSource      `json:"supplied_memory_revisions"`
}

type WorkerClaim struct {
	DaguDAG   string            `json:"dagu_dag"`
	DaguRunID string            `json:"dagu_run_id"`
	WorkerID  string            `json:"worker_id"`
	OutputRefs []ArtifactHashRef `json:"output_refs"`
}

type CheckEvidence struct {
	Check    string            `json:"check"`
	Passed   bool              `json:"passed"`
	Evidence []ArtifactHashRef `json:"evidence"`
}

type Verification struct {
	Verdict string          `json:"verdict"`
	Checks  []CheckEvidence `json:"checks"`
}

type Handoff struct {
	HandoffOffer
	HandoffID       string        `json:"handoff_id"`
	OwnerID         string        `json:"owner_id"`
	DeviceID        string        `json:"device_id"`
	DaguRunID       string        `json:"dagu_run_id"`
	State           string        `json:"state"`
	Claim           *WorkerClaim  `json:"claim,omitempty"`
	Verification    *Verification `json:"verification,omitempty"`
	VerifierDeviceID *string       `json:"verifier_device_id,omitempty"`
}

type RoutineDefinition struct {
	Schedule                 string          `json:"schedule"`
	Timezone                 string          `json:"timezone"`
	OverlapPolicy            string          `json:"overlap_policy"`
	MissedRunPolicy          string          `json:"missed_run_policy"`
	DeadlineSeconds          int64           `json:"deadline_seconds"`
	WorkerUnavailablePolicy  string          `json:"worker_unavailable_policy"`
	PermittedFallback        *string         `json:"permitted_fallback,omitempty"`
	HandoffTemplate          HandoffTemplate `json:"handoff_template"`
}

type Routine struct {
	RoutineDefinition
	OwnerID     string    `json:"owner_id"`
	RoutineID   string    `json:"routine_id"`
	Version     int64     `json:"version"`
	EffectiveAt time.Time `json:"effective_at"`
}

type Occurrence struct {
	OwnerID      string    `json:"owner_id"`
	RoutineID    string    `json:"routine_id"`
	Version      int64     `json:"version"`
	ScheduledFor time.Time `json:"scheduled_for"`
	Deadline     time.Time `json:"deadline"`
	State        string    `json:"state"`
	Reason       string    `json:"reason"`
	HandoffID    *string   `json:"handoff_id,omitempty"`
}

type HandoffEnvelope struct {
	DaguDAG             string   `json:"dagu_dag"`
	WorkerRoute         string   `json:"worker_route"`
	WorkerID            string   `json:"worker_id"`
	AllowedTools        []string `json:"allowed_tools"`
	AllowedDestinations []string `json:"allowed_destinations"`
}
