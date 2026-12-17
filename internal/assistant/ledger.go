package assistant

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var (
	// ErrIdempotencyMismatch indicates an existing (device_id, client_mutation_id) was reused with different payload content.
	ErrIdempotencyMismatch = errors.New("assistant: client_mutation_id reused with different payload")
	// ErrEditConflict indicates a concurrent modification occurred since base_revision; conflict preserved for review.
	ErrEditConflict = errors.New("assistant: concurrent edit conflict")
	// ErrMemoryForgotten indicates the target memory_id was explicitly forgotten and tombstoned.
	ErrMemoryForgotten = errors.New("assistant: memory has been forgotten")
	// ErrInvalidMutation indicates the memory mutation request violated schema, temporal, or provenance rules.
	ErrInvalidMutation = errors.New("assistant: invalid memory mutation")
	// ErrSecretProhibited indicates credentials or private keys were detected in a memory mutation payload.
	ErrSecretProhibited = errors.New("assistant: credentials or private keys are prohibited in memory")
	// ErrConflictNotFound indicates the referenced conflict record was not found or is not open.
	ErrConflictNotFound = errors.New("assistant: conflict not found or already resolved")
	ErrLedgerEpochMismatch = errors.New("assistant: ledger epoch changed")
)

type LedgerEpochMismatchError struct {
	Current string
}

func (e *LedgerEpochMismatchError) Error() string { return ErrLedgerEpochMismatch.Error() }
func (e *LedgerEpochMismatchError) Unwrap() error { return ErrLedgerEpochMismatch }

type ArtifactOpener func(ctx context.Context, ref contracts.ArtifactHashRef) (io.ReadCloser, error)

// SharedMemoryStore defines the B-owned cross-device versioned claim ledger,
// conflict preservation, forget-tombstone, retrieval audit, and device outbox boundary.
type SharedMemoryStore interface {
	ApplyMutation(ctx context.Context, req contracts.MemoryMutationRequest) (contracts.MemoryMutationReceipt, error)
	GetClaim(ctx context.Context, ownerID, memoryID string) (*contracts.SharedMemoryClaim, error)
	ListRevisions(ctx context.Context, ownerID, memoryID string) ([]contracts.SharedMemoryRevision, error)
	SyncSince(ctx context.Context, ownerID, deviceID string, sinceRevision int64, limit int, advanceCursor bool) (contracts.MemorySyncResponse, error)
	GetDeviceCursor(ctx context.Context, ownerID, deviceID string) (int64, error)
	ListConflicts(ctx context.Context, ownerID, status string) ([]contracts.MemoryConflict, error)
	Retrieve(ctx context.Context, req contracts.MemoryRetrieveRequest) (contracts.MemoryRetrieveResponse, error)
	ListRetrievalAudits(ctx context.Context, ownerID string, limit int) ([]contracts.MemoryRetrievalAudit, error)
	EmitDeviceOutbox(ctx context.Context, ev contracts.DeviceOutboxEvent) (contracts.DeviceOutboxEvent, error)
	PullDeviceOutbox(ctx context.Context, ownerID, deviceID string, sinceSeq int64, limit int, includeAcked bool) ([]contracts.DeviceOutboxEvent, error)
	AckDeviceOutbox(ctx context.Context, ownerID, deviceID string, eventSeq int64) error
	ExportLedger(ctx context.Context, ownerID string) (contracts.LedgerBundle, error)
	VerifyRestore(ctx context.Context, bundle contracts.LedgerBundle, openArtifact ArtifactOpener) error
}

func validateMutationRequest(req contracts.MemoryMutationRequest) (contracts.MemoryMutationRequest, error) {
	out := req
	if strings.TrimSpace(out.SchemaVersion) == "" {
		out.SchemaVersion = "1"
	} else if out.SchemaVersion != "1" {
		return out, fmt.Errorf("%w: unsupported schema_version %q", ErrInvalidMutation, out.SchemaVersion)
	}
	out.OwnerID = strings.TrimSpace(out.OwnerID)
	out.DeviceID = strings.TrimSpace(out.DeviceID)
	out.ClientMutationID = strings.TrimSpace(out.ClientMutationID)
	out.Actor = strings.TrimSpace(out.Actor)
	out.MemoryID = strings.TrimSpace(out.MemoryID)
	out.TargetConflictID = strings.TrimSpace(out.TargetConflictID)
	out.Scope = strings.TrimSpace(out.Scope)
	out.Subject = strings.TrimSpace(out.Subject)
	out.SourceType = strings.TrimSpace(out.SourceType)
	out.SourceID = strings.TrimSpace(out.SourceID)
	out.SourceTimezone = strings.TrimSpace(out.SourceTimezone)
	out.SupersedesID = strings.TrimSpace(out.SupersedesID)
	out.CorrectionReason = strings.TrimSpace(out.CorrectionReason)
	out.ContentType = strings.TrimSpace(out.ContentType)
	// Check raw tags for prohibited secrets BEFORE lowercasing/whitespace normalization.
	if contracts.ContainsProhibitedSecret(strings.Join(out.Tags, " ")) {
		return out, ErrSecretProhibited
	}
	out.Tags = contracts.NormalizeMemoryTags(out.Tags)

	if out.OwnerID == "" || out.DeviceID == "" || out.ClientMutationID == "" || out.Actor == "" {
		return out, fmt.Errorf("%w: owner_id, device_id, client_mutation_id, and actor are required", ErrInvalidMutation)
	}
	if !contracts.ValidMutationOperation(out.Operation) {
		return out, fmt.Errorf("%w: unsupported operation %q", ErrInvalidMutation, out.Operation)
	}
	if out.SourceSentAt != nil && out.SourceTimezone == "" {
		return out, fmt.Errorf("%w: source_timezone is required when source_sent_at is set", ErrInvalidMutation)
	}
	if out.ValidFrom != nil && out.ValidTo != nil && out.ValidTo.Before(*out.ValidFrom) {
		return out, fmt.Errorf("%w: valid_to must not precede valid_from", ErrInvalidMutation)
	}

	if contracts.ContainsProhibitedSecret(out.ContentBody) ||
		contracts.ContainsProhibitedSecret(string(out.ContentJSON)) ||
		contracts.ContainsProhibitedSecret(out.Subject) ||
		contracts.ContainsProhibitedSecret(out.CorrectionReason) {
		return out, ErrSecretProhibited
	}

	if out.Operation == contracts.MutationForget {
		if out.MemoryID == "" {
			return out, fmt.Errorf("%w: memory_id is required for forget", ErrInvalidMutation)
		}
		return out, nil
	}

	if out.Operation == contracts.MutationCreate {
		if out.MemoryID == "" {
			out.MemoryID = deriveMemoryID(out.DeviceID, out.ClientMutationID)
		}
	} else {
		if out.MemoryID == "" {
			return out, fmt.Errorf("%w: memory_id is required for %s", ErrInvalidMutation, out.Operation)
		}
		if out.BaseRevision <= 0 {
			return out, fmt.Errorf("%w: base_revision > 0 is required for %s", ErrInvalidMutation, out.Operation)
		}
	}
	if out.Operation == contracts.MutationConflictResolve && out.TargetConflictID == "" {
		return out, fmt.Errorf("%w: target_conflict_id is required for conflict_resolve", ErrInvalidMutation)
	}

	if !contracts.ValidClaimRecordType(out.RecordType) {
		return out, fmt.Errorf("%w: invalid record_type %q", ErrInvalidMutation, out.RecordType)
	}
	if out.Scope == "" {
		return out, fmt.Errorf("%w: scope is required", ErrInvalidMutation)
	}
	if !contracts.ValidClaimStatus(out.ClaimStatus) || out.ClaimStatus == contracts.ClaimForgotten {
		return out, fmt.Errorf("%w: invalid claim_status %q", ErrInvalidMutation, out.ClaimStatus)
	}
	if !contracts.ValidVerificationState(out.VerificationState) {
		return out, fmt.Errorf("%w: invalid verification_state %q", ErrInvalidMutation, out.VerificationState)
	}
	if !contracts.ValidDataClass(out.DataClass) {
		return out, fmt.Errorf("%w: invalid data_class %q", ErrInvalidMutation, out.DataClass)
	}
	if out.SourceType == "" {
		return out, fmt.Errorf("%w: source_type is required", ErrInvalidMutation)
	}
	if isAutomatedInferenceSource(out.SourceType) && out.VerificationState == contracts.VerifyUserVerified {
		return out, fmt.Errorf("%w: %s cannot self-declare verification_state user_verified", ErrInvalidMutation, out.SourceType)
	}
	if strings.TrimSpace(out.ContentBody) == "" && len(out.ContentJSON) == 0 {
		return out, fmt.Errorf("%w: content_body or content_json is required", ErrInvalidMutation)
	}
	if out.ContentType == "" {
		if len(out.ContentJSON) > 0 && strings.TrimSpace(out.ContentBody) == "" {
			out.ContentType = "application/json"
		} else {
			out.ContentType = "text/plain"
		}
	}
	for i, ref := range out.ArtifactRefs {
		if strings.TrimSpace(ref.URI) == "" || strings.TrimSpace(ref.SHA256) == "" {
			return out, fmt.Errorf("%w: artifact_refs[%d] requires uri and sha256", ErrInvalidMutation, i)
		}
	}

	return out, nil
}

func isAutomatedInferenceSource(sourceType string) bool {
	s := strings.ToLower(strings.TrimSpace(sourceType))
	return s == "assistant_inference" || s == "llm_summary" || s == "dream_consolidated"
}

func deriveMemoryID(deviceID, clientMutationID string) string {
	sum := sha256.Sum256([]byte("mem|" + deviceID + "|" + clientMutationID))
	return "mem-" + hex.EncodeToString(sum[:8])
}

func hashMutationRequest(req contracts.MemoryMutationRequest) (string, error) {
	// Normalize JSON value encoding if present so equivalent inputs hash consistently.
	canonical := req
	canonical.ExpectedLedgerEpoch = ""
	if len(canonical.ContentJSON) > 0 {
		var parsed any
		if err := json.Unmarshal(canonical.ContentJSON, &parsed); err != nil {
			return "", fmt.Errorf("%w: invalid content_json: %v", ErrInvalidMutation, err)
		}
		b, err := json.Marshal(parsed)
		if err != nil {
			return "", err
		}
		canonical.ContentJSON = b
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func verifyLedgerBundle(ctx context.Context, trusted, target contracts.LedgerBundle, openArtifact ArtifactOpener) error {
	if trusted.FormatVersion != 1 || trusted.OwnerID == "" || target.OwnerID != trusted.OwnerID ||
		target.LedgerEpoch != trusted.LedgerEpoch || target.HeadRevision < trusted.HeadRevision {
		return errors.New("restore ledger identity or head mismatch")
	}
	if !reflect.DeepEqual(trusted, target) {
		return errors.New("restored ledger differs from trusted export")
	}
	if len(trusted.Artifacts) > 0 && openArtifact == nil {
		return errors.New("artifact resolver is required")
	}
	for _, ref := range trusted.Artifacts {
		reader, err := openArtifact(ctx, ref)
		if err != nil { return fmt.Errorf("open artifact %q: %w", ref.URI, err) }
		hash := sha256.New()
		size, copyErr := io.Copy(hash, reader)
		closeErr := reader.Close()
		if copyErr != nil { return fmt.Errorf("read artifact %q: %w", ref.URI, copyErr) }
		if closeErr != nil { return fmt.Errorf("close artifact %q: %w", ref.URI, closeErr) }
		if hex.EncodeToString(hash.Sum(nil)) != ref.SHA256 || (ref.SizeBytes > 0 && size != ref.SizeBytes) {
			return fmt.Errorf("artifact %q hash or size mismatch", ref.URI)
		}
	}
	return nil
}

func retrieveItemFromClaim(c contracts.SharedMemoryClaim) contracts.MemoryRetrieveItem {
	return contracts.MemoryRetrieveItem{
		MemoryID: c.MemoryID, ServerRevision: c.CurrentRevision, RecordType: c.RecordType,
		Scope: c.Scope, Subject: c.Subject, ClaimStatus: c.ClaimStatus,
		VerificationState: c.VerificationState, DataClass: c.DataClass, Tags: append([]string(nil), c.Tags...), Pinned: c.Pinned,
		ContentBody: c.ContentBody, ContentJSON: c.ContentJSON, ArtifactRefs: c.ArtifactRefs,
		SourceType: c.SourceType, SourceDeviceID: c.SourceDeviceID, SourceSentAt: c.SourceSentAt,
		SourceTimezone: c.SourceTimezone, EventAt: c.EventAt, DueAt: c.DueAt,
		CompletedAt: c.CompletedAt, RecordedAt: c.RecordedAt,
		Provenance: contracts.SuppliedRevisionRef{
			MemoryID: c.MemoryID, ServerRevision: c.CurrentRevision, DataClass: c.DataClass,
		},
	}
}
