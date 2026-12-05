package companion

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// Daemon owns local state and synchronizes it with the shared-memory service.
type Daemon struct {
	cfg           Config
	store         *LocalStore
	client        *Client
	mu            sync.Mutex
	syncMu        sync.Mutex
	online        bool
	lastSyncError string

	// Refresh sequences are guarded by mu.
	refreshSeq        uint64
	handoffRefreshSeq map[string]uint64
	routineRefreshSeq uint64
}

const candidateMutationIDPrefix = "mut-cand-"

var (
	ErrLocalConflictNotFound     = errors.New("conflict not found")
	ErrCandidateNotFound         = errors.New("candidate not found")
	ErrCandidateDismissed        = errors.New("candidate dismissed")
	ErrCandidateAlreadyConfirmed = errors.New("candidate already confirmed")
	ErrReservedMutationID        = errors.New("client_mutation_id prefix mut-cand- is reserved for candidate confirmation")
	ErrMutationIDCollision       = errors.New("candidate confirmation mutation_id already occupied by unrelated outbox item")
)

// NewDaemon creates a companion daemon from its config, store, and client.
func NewDaemon(cfg Config, store *LocalStore, client *Client) *Daemon {
	return &Daemon{cfg: cfg, store: store, client: client, handoffRefreshSeq: make(map[string]uint64)}
}

func (d *Daemon) proxySnapshot(ctx context.Context, method, path string, body any) (int, []byte, error) {
	return d.client.ProxySnapshot(ctx, method, path, body)
}

// EnqueueMutation normalizes and durably queues a mutation for synchronization.
func (d *Daemon) EnqueueMutation(
	request contracts.MemoryMutationRequest,
) (LocalOutboxItem, error) {
	if strings.HasPrefix(strings.TrimSpace(request.ClientMutationID), candidateMutationIDPrefix) {
		return LocalOutboxItem{}, ErrReservedMutationID
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.enqueueMutationLocked(request)
}

func (d *Daemon) enqueueMutationLocked(
	request contracts.MemoryMutationRequest,
) (LocalOutboxItem, error) {
	item, items, err := d.prepareMutationLocked(request)
	if err != nil {
		return LocalOutboxItem{}, err
	}
	if err := d.store.SaveOutbox(items); err != nil {
		return LocalOutboxItem{}, err
	}
	return item, nil
}

func (d *Daemon) prepareMutationLocked(
	request contracts.MemoryMutationRequest,
) (LocalOutboxItem, []LocalOutboxItem, error) {
	request.OwnerID = d.cfg.OwnerID
	request.DeviceID = d.cfg.DeviceID
	if contracts.ContainsProhibitedSecret(strings.Join(request.Tags, " ")) {
		return LocalOutboxItem{}, nil, errors.New("prohibited secret material in memory tags")
	}
	if request.Actor == "" {
		request.Actor = d.cfg.Actor
	}
	if request.SchemaVersion == "" {
		request.SchemaVersion = "1"
	}
	if request.DataClass == "" {
		request.DataClass = contracts.DataClassPersonal
	}
	if request.RecordType == "" {
		request.RecordType = contracts.ClaimRecordFact
	}
	if request.ClaimStatus == "" {
		request.ClaimStatus = contracts.ClaimSupported
	}
	if request.VerificationState == "" {
		request.VerificationState = contracts.VerifyUserVerified
	}
	if request.SourceType == "" {
		request.SourceType = "companion_explicit"
	}
	cache, err := d.store.LoadCache()
	if err != nil {
		return LocalOutboxItem{}, nil, err
	}
	if request.ExpectedLedgerEpoch == "" && cache.LedgerEpoch != "" {
		request.ExpectedLedgerEpoch = cache.LedgerEpoch
	}
	if request.ClientMutationID == "" {
		randomID := make([]byte, 8)
		if _, err := rand.Read(randomID); err != nil {
			return LocalOutboxItem{}, nil, err
		}
		request.ClientMutationID = "mut-" + hex.EncodeToString(randomID)
	}
	if request.Operation == contracts.MutationCreate && request.MemoryID == "" {
		sum := sha256.Sum256([]byte(
			"mem|" + request.DeviceID + "|" + request.ClientMutationID,
		))
		request.MemoryID = "mem-" + hex.EncodeToString(sum[:8])
	}
	if request.Operation != contracts.MutationCreate &&
		request.Operation != contracts.MutationForget {
		if current, exists := cache.Claims[request.MemoryID]; exists {
			enrichMutationFromClaim(&request, current)
		}
	}
	if request.Tags != nil {
		norm := contracts.NormalizeMemoryTags(request.Tags)
		if norm == nil {
			request.Tags = []string{}
		} else {
			request.Tags = norm
		}
	}

	items, err := d.store.LoadOutbox()
	if err != nil {
		return LocalOutboxItem{}, nil, err
	}
	now := time.Now().UTC()
	item := LocalOutboxItem{
		LocalID:          request.ClientMutationID,
		ClientMutationID: request.ClientMutationID,
		Request:          request,
		State:            "pending_sync",
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	items = append(items, item)
	return item, items, nil
}

func enrichMutationFromClaim(
	request *contracts.MemoryMutationRequest,
	claim contracts.SharedMemoryClaim,
) {
	if request.SchemaVersion == "" {
		request.SchemaVersion = claim.SchemaVersion
	}
	if request.RecordType == "" {
		request.RecordType = claim.RecordType
	}
	if request.Scope == "" {
		request.Scope = claim.Scope
	}
	if request.Subject == "" {
		request.Subject = claim.Subject
	}
	if request.DataClass == "" {
		request.DataClass = claim.DataClass
	}
	if request.ClaimStatus == "" {
		request.ClaimStatus = claim.ClaimStatus
	}
	if request.VerificationState == "" {
		request.VerificationState = claim.VerificationState
	}
	if request.ContentType == "" {
		request.ContentType = claim.ContentType
	}
	if request.ContentBody == "" && len(request.ContentJSON) == 0 {
		request.ContentBody = claim.ContentBody
		request.ContentJSON = claim.ContentJSON
	}
	if len(request.ContentJSON) == 0 && request.ContentBody == claim.ContentBody {
		request.ContentJSON = claim.ContentJSON
	}
	if len(request.AllowedPurposes) == 0 {
		request.AllowedPurposes = claim.AllowedPurposes
	}
	if len(request.PermittedRoutes) == 0 {
		request.PermittedRoutes = claim.PermittedRoutes
	}
	if request.Tags == nil {
		request.Tags = claim.Tags
	}
	if !request.Pinned && claim.Pinned {
		request.Pinned = true
	}
	if len(request.ArtifactRefs) == 0 {
		request.ArtifactRefs = claim.ArtifactRefs
	}
	if request.SourceID == "" {
		request.SourceID = claim.SourceID
	}
	if !request.Imported {
		request.Imported = claim.Imported
	}
	if request.SourceSentAt == nil {
		request.SourceSentAt = claim.SourceSentAt
	}
	if request.SourceTimezone == "" {
		request.SourceTimezone = claim.SourceTimezone
	}
	if request.EventAt == nil {
		request.EventAt = claim.EventAt
	}
	if request.ValidFrom == nil {
		request.ValidFrom = claim.ValidFrom
	}
	if request.ValidTo == nil {
		request.ValidTo = claim.ValidTo
	}
	if request.DueAt == nil {
		request.DueAt = claim.DueAt
	}
	if request.CompletedAt == nil {
		request.CompletedAt = claim.CompletedAt
	}
	if request.SupersedesID == "" {
		request.SupersedesID = claim.SupersedesID
	}
	if request.CorrectionReason == "" {
		request.CorrectionReason = claim.CorrectionReason
	}
}

// SyncNow pushes queued mutations and refreshes the local cache.
func (d *Daemon) SyncNow(ctx context.Context) (SyncSummary, error) {
	d.syncMu.Lock()
	defer d.syncMu.Unlock()
	_ = d.FlushPendingHandoffs(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()

	var summary SyncSummary
	items, err := d.store.LoadOutbox()
	if err != nil {
		return summary, err
	}
	if err := d.reconcilePendingCandidatesLocked(items); err != nil {
		return summary, err
	}
	outboxDirty := false
	for index := 0; index < len(items); {
		item := items[index]
		if item.State != "pending_sync" {
			index++
			continue
		}
		if item.Request.ExpectedLedgerEpoch != "" {
			cache, loadErr := d.store.LoadCache()
			if loadErr != nil {
				return summary, loadErr
			}
			if cache.LedgerEpoch != "" && cache.LedgerEpoch != item.Request.ExpectedLedgerEpoch {
				item.State = "epoch_review"
				item.LastError = "ledger epoch changed"
				item.UpdatedAt = time.Now().UTC()
				items[index] = item
				cache.ResetForEpoch(cache.LedgerEpoch)
				if err := d.store.SaveCache(cache); err != nil {
					return summary, err
				}
				if err := d.syncBeforeEpochReview(ctx, &summary); err != nil {
					d.setSyncState(false, err.Error())
					return summary, err
				}
				if err := d.store.SaveOutbox(items); err != nil {
					return summary, err
				}
				index++
				continue
			}
		}

		result, err := d.client.PostMutation(ctx, item.Request)
		if result.ErrorCode == "ledger_epoch_mismatch" {
			item.State = "epoch_review"
			item.LastError = result.ErrorMessage
			item.UpdatedAt = time.Now().UTC()
			items[index] = item
			cache, loadErr := d.store.LoadCache()
			if loadErr != nil {
				return summary, loadErr
			}
			cache.ResetForEpoch(result.LedgerEpoch)
			if err := d.store.SaveCache(cache); err != nil {
				return summary, err
			}
			if err := d.syncBeforeEpochReview(ctx, &summary); err != nil {
				d.setSyncState(false, err.Error())
				return summary, err
			}
			if err := d.store.SaveOutbox(items); err != nil {
				return summary, err
			}
			index++
			continue
		}
		if err != nil || result.StatusCode >= 500 {
			item.Attempts++
			if err != nil {
				item.LastError = err.Error()
			} else {
				item.LastError = result.ErrorMessage
				if item.LastError == "" {
					item.LastError = fmt.Sprintf(
						"mutation returned HTTP %d",
						result.StatusCode,
					)
				}
				err = errors.New(item.LastError)
			}
			item.UpdatedAt = time.Now().UTC()
			items[index] = item
			if saveErr := d.store.SaveOutbox(items); saveErr != nil {
				return summary, saveErr
			}
			d.setSyncState(false, item.LastError)
			return summary, err
		}

		switch result.StatusCode {
		case httpStatusOK, httpStatusCreated:
			summary.PushedCount++
			if result.Receipt.Replayed {
				summary.ReplayedCount++
			}
			items = append(items[:index], items[index+1:]...)
			outboxDirty = true
			continue
		case httpStatusConflict:
			item.State = "conflict"
			item.ConflictID = result.Receipt.ConflictID
			item.ServerRevision = result.Receipt.ServerRevision
			item.LastError = result.ErrorMessage
			summary.ConflictCount++
		case httpStatusGone:
			cache, loadErr := d.store.LoadCache()
			if loadErr != nil {
				return summary, loadErr
			}
			delete(cache.Claims, item.Request.MemoryID)
			if _, exists := cache.Tombstones[item.Request.MemoryID]; !exists {
				cache.Tombstones[item.Request.MemoryID] = contracts.MemoryTombstone{
					MemoryID:         item.Request.MemoryID,
					OwnerID:          d.cfg.OwnerID,
					DeviceID:         d.cfg.DeviceID,
					ClientMutationID: item.ClientMutationID,
					DeletedAt:        time.Now().UTC(),
				}
			}
			if err := d.store.SaveCache(cache); err != nil {
				return summary, err
			}
			items = append(items[:index], items[index+1:]...)
			if err := d.store.SaveOutbox(items); err != nil {
				return summary, err
			}
			summary.ForgottenRejectedCount++
			outboxDirty = false
			continue
		default:
			item.State = "rejected"
			item.LastError = result.ErrorMessage
			if item.LastError == "" {
				item.LastError = fmt.Sprintf(
					"mutation returned HTTP %d",
					result.StatusCode,
				)
			}
			summary.RejectedCount++
		}

		item.UpdatedAt = time.Now().UTC()
		items[index] = item
		outboxDirty = true
		index++
	}
	if outboxDirty {
		if err := d.store.SaveOutbox(items); err != nil {
			return summary, err
		}
	}

	cache, err := d.store.LoadCache()
	if err != nil {
		return summary, err
	}
	since := cache.CursorRevision
	rebuilt := false
	for page := 0; page < 50; page++ {
		response, err := d.client.SyncMemory(
			ctx,
			d.cfg.OwnerID,
			d.cfg.DeviceID,
			since,
			100,
			true,
		)
		if err != nil {
			d.setSyncState(false, err.Error())
			return summary, err
		}

		epochChanged := cache.LedgerEpoch != "" &&
			response.LedgerEpoch != "" &&
			cache.LedgerEpoch != response.LedgerEpoch
		rolledBack := cache.CursorRevision > response.LatestRevision
		if epochChanged || rolledBack {
			if !rebuilt {
				cache.ResetForEpoch(response.LedgerEpoch)
				rebuilt = true
				summary.CacheRebuilt = true
				if err := d.store.SaveCache(cache); err != nil {
					return summary, err
				}
				since = 0
				continue
			}
		}

		for _, revision := range response.Revisions {
			if revision.Operation == contracts.MutationForget ||
				revision.ClaimStatus == contracts.ClaimForgotten {
				delete(cache.Claims, revision.MemoryID)
				continue
			}
			claim := claimFromRevision(revision)
			if prior, exists := cache.Claims[revision.MemoryID]; exists {
				claim.SourceSentAt = firstTime(claim.SourceSentAt, prior.SourceSentAt)
				claim.SourceTimezone = firstString(claim.SourceTimezone, prior.SourceTimezone)
				claim.EventAt = firstTime(claim.EventAt, prior.EventAt)
				claim.ValidFrom = firstTime(claim.ValidFrom, prior.ValidFrom)
				claim.ValidTo = firstTime(claim.ValidTo, prior.ValidTo)
				claim.DueAt = firstTime(claim.DueAt, prior.DueAt)
				claim.CompletedAt = firstTime(claim.CompletedAt, prior.CompletedAt)
				claim.SupersedesID = firstString(claim.SupersedesID, prior.SupersedesID)
				claim.CorrectionReason = firstString(
					claim.CorrectionReason,
					prior.CorrectionReason,
				)
				if len(claim.ArtifactRefs) == 0 {
					claim.ArtifactRefs = prior.ArtifactRefs
				}
				claim.Imported = claim.Imported || prior.Imported
			}
			cache.Claims[revision.MemoryID] = claim
		}
		for _, tombstone := range response.Tombstones {
			delete(cache.Claims, tombstone.MemoryID)
			cache.Tombstones[tombstone.MemoryID] = tombstone
			for index := 0; index < len(items); {
				if items[index].Request.MemoryID == tombstone.MemoryID {
					items = append(items[:index], items[index+1:]...)
					outboxDirty = true
					continue
				}
				index++
			}
		}

		since = response.CursorRevision
		cache.CursorRevision = response.CursorRevision
		cache.LatestRevision = response.LatestRevision
		cache.LedgerEpoch = response.LedgerEpoch
		if !response.HasMore {
			break
		}
	}
	if since < cache.LatestRevision {
		err := errors.New("memory sync exceeded 50 pages; retry sync to continue")
		d.setSyncState(false, err.Error())
		return summary, err
	}

	cache.Conflicts, err = d.client.ListConflicts(ctx, d.cfg.OwnerID, "open")
	if err != nil {
		d.setSyncState(false, err.Error())
		return summary, err
	}
	cache.DeviceOutbox, err = d.client.PullDeviceOutbox(
		ctx,
		d.cfg.OwnerID,
		d.cfg.DeviceID,
		0,
		100,
		false,
	)
	if err != nil {
		d.setSyncState(false, err.Error())
		return summary, err
	}
	cache.DeviceOutbox = d.dedupeOutboxByEventID(cache.DeviceOutbox)
	now := time.Now().UTC()
	cache.LastSyncedAt = &now
	if err := d.store.SaveCache(cache); err != nil {
		return summary, err
	}
	if outboxDirty {
		if err := d.store.SaveOutbox(items); err != nil {
			return summary, err
		}
	}
	d.setSyncState(true, "")
	return summary, nil
}

func (d *Daemon) syncBeforeEpochReview(ctx context.Context, summary *SyncSummary) error {
	cache, err := d.store.LoadCache()
	if err != nil {
		return err
	}
	since := cache.CursorRevision
	for page := 0; page < 50; page++ {
		response, err := d.client.SyncMemory(ctx, d.cfg.OwnerID, d.cfg.DeviceID, since, 100, true)
		if err != nil {
			return err
		}
		if cache.LedgerEpoch != "" && cache.LedgerEpoch != response.LedgerEpoch {
			cache.ResetForEpoch(response.LedgerEpoch)
			summary.CacheRebuilt = true
			since = 0
			if err := d.store.SaveCache(cache); err != nil {
				return err
			}
			continue
		}
		for _, revision := range response.Revisions {
			if revision.Operation == contracts.MutationForget || revision.ClaimStatus == contracts.ClaimForgotten {
				delete(cache.Claims, revision.MemoryID)
				continue
			}
			cache.Claims[revision.MemoryID] = claimFromRevision(revision)
		}
		for _, tombstone := range response.Tombstones {
			delete(cache.Claims, tombstone.MemoryID)
			cache.Tombstones[tombstone.MemoryID] = tombstone
		}
		cache.LedgerEpoch = response.LedgerEpoch
		cache.CursorRevision = response.CursorRevision
		cache.LatestRevision = response.LatestRevision
		since = response.CursorRevision
		if !response.HasMore {
			break
		}
	}
	now := time.Now().UTC()
	cache.LastSyncedAt = &now
	return d.store.SaveCache(cache)
}

func (d *Daemon) ReviewEpoch(ctx context.Context, localID string, review EpochReviewRequest) (EpochReviewResponse, error) {
	d.syncMu.Lock()
	defer d.syncMu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	items, err := d.store.LoadOutbox()
	if err != nil {
		return EpochReviewResponse{}, err
	}
	index := -1
	for i := range items {
		if items[i].LocalID == localID && items[i].State == "epoch_review" {
			index = i
			break
		}
	}
	if index < 0 {
		return EpochReviewResponse{}, ErrLocalConflictNotFound
	}
	item := items[index]
	if review.Decision == "discard" {
		items = append(items[:index], items[index+1:]...)
		if err := d.store.SaveOutbox(items); err != nil {
			return EpochReviewResponse{}, err
		}
		return EpochReviewResponse{State: "discarded", ClientMutationID: item.ClientMutationID}, nil
	}
	if review.Decision != "reissue" {
		return EpochReviewResponse{}, errors.New("decision must be discard or reissue")
	}
	if err := d.syncBeforeEpochReview(ctx, &SyncSummary{}); err != nil {
		return EpochReviewResponse{}, err
	}
	cache, err := d.store.LoadCache()
	if err != nil {
		return EpochReviewResponse{}, err
	}
	if cache.LedgerEpoch == "" {
		return EpochReviewResponse{}, errors.New("current ledger epoch is unavailable")
	}
	if item.Request.Operation != contracts.MutationCreate {
		claim, exists := cache.Claims[item.Request.MemoryID]
		if !exists {
			return EpochReviewResponse{}, errors.New("reviewed claim is unavailable in current ledger")
		}
		if review.BaseRevision <= 0 || review.BaseRevision != claim.CurrentRevision {
			return EpochReviewResponse{}, errors.New("base_revision must match current claim revision")
		}
		item.Request.BaseRevision = review.BaseRevision
	}
	item.Request.ClientMutationID = ""
	item.Request.ExpectedLedgerEpoch = cache.LedgerEpoch
	fresh, _, err := d.prepareMutationLocked(item.Request)
	if err != nil {
		return EpochReviewResponse{}, err
	}
	updated := make([]LocalOutboxItem, 0, len(items))
	for i := range items {
		if i == index {
			updated = append(updated, fresh)
			continue
		}
		updated = append(updated, items[i])
	}
	items = updated
	if err := d.store.SaveOutbox(items); err != nil {
		return EpochReviewResponse{}, err
	}
	return EpochReviewResponse{State: fresh.State, ClientMutationID: fresh.ClientMutationID}, nil
}

const (
	httpStatusOK       = 200
	httpStatusCreated  = 201
	httpStatusConflict = 409
	httpStatusGone     = 410
)

func claimFromRevision(revision contracts.SharedMemoryRevision) contracts.SharedMemoryClaim {
	return contracts.SharedMemoryClaim{
		MemoryID:          revision.MemoryID,
		OwnerID:           revision.OwnerID,
		SchemaVersion:     revision.SchemaVersion,
		RecordType:        revision.RecordType,
		Scope:             revision.Scope,
		Subject:           revision.Subject,
		CurrentRevision:   revision.ServerRevision,
		ClaimStatus:       revision.ClaimStatus,
		VerificationState: revision.VerificationState,
		DataClass:         revision.DataClass,
		AllowedPurposes:   revision.AllowedPurposes,
		PermittedRoutes:   revision.PermittedRoutes,
		Tags:              revision.Tags,
		Pinned:            revision.Pinned,
		ContentType:       revision.ContentType,
		ContentBody:       revision.ContentBody,
		ContentJSON:       revision.ContentJSON,
		ArtifactRefs:      revision.ArtifactRefs,
		Actor:             revision.Actor,
		SourceDeviceID:    revision.SourceDeviceID,
		SourceType:        revision.SourceType,
		SourceID:          revision.SourceID,
		Imported:          revision.Imported,
		SourceSentAt:      revision.SourceSentAt,
		SourceTimezone:    revision.SourceTimezone,
		EventAt:           revision.EventAt,
		ValidFrom:         revision.ValidFrom,
		ValidTo:           revision.ValidTo,
		DueAt:             revision.DueAt,
		CompletedAt:       revision.CompletedAt,
		RecordedAt:        revision.RecordedAt,
		SupersedesID:      revision.SupersedesID,
		CorrectionReason:  revision.CorrectionReason,
	}
}

func (d *Daemon) setSyncState(online bool, lastError string) {
	d.online = online
	d.lastSyncError = lastError
}

func firstString(value string, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

func firstTime(value *time.Time, fallback *time.Time) *time.Time {
	if value != nil {
		return value
	}
	return fallback
}

// Status returns connectivity and local queue information.
func (d *Daemon) Status() (LocalStatus, error) {
	d.mu.Lock()
	online := d.online
	lastSyncError := d.lastSyncError
	d.mu.Unlock()

	cache, err := d.store.LoadCache()
	if err != nil {
		return LocalStatus{}, err
	}
	outbox, err := d.store.LoadOutbox()
	if err != nil {
		return LocalStatus{}, err
	}
	candidates, err := d.ListCandidates()
	if err != nil {
		return LocalStatus{}, err
	}
	conflicts, err := d.ListConflicts()
	if err != nil {
		return LocalStatus{}, err
	}

	pending := 0
	for _, item := range outbox {
		if item.State == "pending_sync" {
			pending++
		}
	}
	pendingCandidates := 0
	for _, candidate := range candidates {
		if candidate.Status == "pending" {
			pendingCandidates++
		}
	}
	unread := 0
	for _, event := range cache.DeviceOutbox {
		if !event.Acked {
			unread++
		}
	}
	return LocalStatus{
		Online:                online,
		LastSyncError:         lastSyncError,
		OwnerID:               d.cfg.OwnerID,
		DeviceID:              d.cfg.DeviceID,
		LedgerEpoch:           cache.LedgerEpoch,
		CursorRevision:        cache.CursorRevision,
		LatestRevision:        cache.LatestRevision,
		PendingOutboxCount:    pending,
		OpenConflictCount:     len(conflicts),
		PendingCandidateCount: pendingCandidates,
		UnreadOutboxCount:     unread,
		LastSyncedAt:          cache.LastSyncedAt,
	}, nil
}

// ListMemories merges synced claims with local mutations.
func (d *Daemon) ListMemories() ([]MemoryView, error) {
	cache, err := d.store.LoadCache()
	if err != nil {
		return nil, err
	}
	items, err := d.store.LoadOutbox()
	if err != nil {
		return nil, err
	}

	memories := make(map[string]MemoryView, len(cache.Claims)+len(items))
	for memoryID, claim := range cache.Claims {
		memories[memoryID] = MemoryView{
			SharedMemoryClaim: claim,
			SyncState:         "synced",
		}
	}
	for _, item := range items {
		memoryID := item.Request.MemoryID
		if memoryID == "" {
			memoryID = item.LocalID
		}
		claim := cache.Claims[memoryID]
		applyMutationToClaim(&claim, item.Request)
		claim.MemoryID = memoryID
		memories[memoryID] = MemoryView{
			SharedMemoryClaim: claim,
			SyncState:         item.State,
			LocalID:           item.LocalID,
			LastError:         item.LastError,
		}
	}

	result := make([]MemoryView, 0, len(memories))
	for _, memory := range memories {
		result = append(result, memory)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Pinned != result[j].Pinned {
			return result[i].Pinned
		}
		if result[i].CurrentRevision != result[j].CurrentRevision {
			return result[i].CurrentRevision > result[j].CurrentRevision
		}
		return result[i].MemoryID < result[j].MemoryID
	})
	return result, nil
}

func applyMutationToClaim(
	claim *contracts.SharedMemoryClaim,
	request contracts.MemoryMutationRequest,
) {
	claim.RecordType = request.RecordType
	claim.Scope = request.Scope
	claim.Subject = request.Subject
	claim.ClaimStatus = request.ClaimStatus
	claim.VerificationState = request.VerificationState
	claim.DataClass = request.DataClass
	claim.AllowedPurposes = request.AllowedPurposes
	claim.PermittedRoutes = request.PermittedRoutes
	claim.Tags = contracts.NormalizeMemoryTags(request.Tags)
	claim.Pinned = request.Pinned
	claim.ContentType = request.ContentType
	claim.ContentBody = request.ContentBody
	claim.ContentJSON = request.ContentJSON
	claim.ArtifactRefs = request.ArtifactRefs
	claim.SourceDeviceID = request.DeviceID
	claim.SourceType = request.SourceType
	claim.SourceID = request.SourceID
	claim.Imported = request.Imported
	claim.SourceSentAt = request.SourceSentAt
	claim.SourceTimezone = request.SourceTimezone
	claim.EventAt = request.EventAt
	claim.ValidFrom = request.ValidFrom
	claim.ValidTo = request.ValidTo
	claim.DueAt = request.DueAt
	claim.CompletedAt = request.CompletedAt
	claim.SupersedesID = request.SupersedesID
	claim.CorrectionReason = request.CorrectionReason
}

// AddCandidate saves an inferred item without sending it to B.
func (d *Daemon) AddCandidate(candidate CandidateCard) (CandidateCard, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	candidates, err := d.store.LoadCandidates()
	if err != nil {
		return candidate, err
	}
	randomID := make([]byte, 8)
	if _, err := rand.Read(randomID); err != nil {
		return candidate, err
	}
	now := time.Now().UTC()
	candidate.CandidateID = hex.EncodeToString(randomID)
	candidate.LocalMutationID = ""
	candidate.MemoryID = ""
	if candidate.SourceType == "" {
		candidate.SourceType = "assistant_inference"
	}
	candidate.Status = "pending"
	candidate.CreatedAt = now
	candidate.UpdatedAt = now
	candidates = append(candidates, candidate)
	return candidate, d.store.SaveCandidates(candidates)
}

// ListCandidates returns the locally persisted candidate cards.
func (d *Daemon) ListCandidates() ([]CandidateCard, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.store.LoadCandidates()
}

// ConfirmCandidate turns a pending candidate into a user-verified mutation.
func (d *Daemon) ConfirmCandidate(
	id string,
	override *CandidateCard,
) (CandidateCard, LocalOutboxItem, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	candidates, err := d.store.LoadCandidates()
	if err != nil {
		return CandidateCard{}, LocalOutboxItem{}, err
	}
	for index := range candidates {
		candidate := &candidates[index]
		if candidate.CandidateID != id {
			continue
		}
		switch candidate.Status {
		case "dismissed":
			return CandidateCard{}, LocalOutboxItem{}, ErrCandidateDismissed
		case "confirmed":
			items, err := d.store.LoadOutbox()
			if err != nil {
				return CandidateCard{}, LocalOutboxItem{}, err
			}
			for _, item := range items {
				if item.ClientMutationID == candidate.LocalMutationID &&
					(candidate.MemoryID == "" || item.Request.MemoryID == candidate.MemoryID) {
					return *candidate, item, nil
				}
			}
			cache, err := d.store.LoadCache()
			if err != nil {
				return CandidateCard{}, LocalOutboxItem{}, err
			}
			state := "not_in_outbox"
			reconstructed := d.candidateMutationRequest(*candidate, candidate.LocalMutationID)
			if cache.LedgerEpoch != "" {
				reconstructed.ExpectedLedgerEpoch = cache.LedgerEpoch
			}
			if candidate.MemoryID != "" {
				if claim, ok := cache.Claims[candidate.MemoryID]; ok {
					state = "synced"
					if claim.Actor != "" {
						reconstructed.Actor = claim.Actor
					}
				} else if _, ok := cache.Tombstones[candidate.MemoryID]; ok {
					state = "synced"
				}
			}
			return *candidate, LocalOutboxItem{
				LocalID:          candidate.LocalMutationID,
				ClientMutationID: candidate.LocalMutationID,
				Request:          reconstructed,
				State:            state,
				CreatedAt:        candidate.UpdatedAt,
				UpdatedAt:        candidate.UpdatedAt,
			}, nil
		case "pending":
		default:
			return CandidateCard{}, LocalOutboxItem{}, fmt.Errorf("unsupported candidate status %q", candidate.Status)
		}

		clientMutationID := candidateConfirmationMutationID(d.cfg.DeviceID, candidate.CandidateID)
		expectedMemoryID := candidateExpectedMemoryID(d.cfg.DeviceID, *candidate, clientMutationID)
		items, err := d.store.LoadOutbox()
		if err != nil {
			return CandidateCard{}, LocalOutboxItem{}, err
		}
		occupiedByUnrelated := false
		for _, item := range items {
			if matchesCandidateConfirmationItem(item, clientMutationID, expectedMemoryID) {
				applyConfirmedOutboxItemToCandidate(candidate, item, time.Now().UTC())
				if err := d.store.SaveCandidates(candidates); err != nil {
					return CandidateCard{}, LocalOutboxItem{}, err
				}
				return *candidate, item, nil
			}
			if item.ClientMutationID == clientMutationID {
				occupiedByUnrelated = true
			}
		}
		if occupiedByUnrelated {
			return CandidateCard{}, LocalOutboxItem{}, ErrMutationIDCollision
		}

		if override != nil {
			applyCandidateOverride(candidate, *override)
		}

		item, err := d.enqueueMutationLocked(d.candidateMutationRequest(*candidate, clientMutationID))
		if err != nil {
			return CandidateCard{}, LocalOutboxItem{}, err
		}
		now := time.Now().UTC()
		candidate.Status = "confirmed"
		candidate.LocalMutationID = item.ClientMutationID
		candidate.MemoryID = item.Request.MemoryID
		candidate.UpdatedAt = now
		if err := d.store.SaveCandidates(candidates); err != nil {
			return CandidateCard{}, LocalOutboxItem{}, err
		}
		return *candidate, item, nil
	}
	return CandidateCard{}, LocalOutboxItem{}, ErrCandidateNotFound
}

func candidateConfirmationMutationID(deviceID, candidateID string) string {
	sum := sha256.Sum256([]byte("candidate-confirm|" + deviceID + "|" + candidateID))
	return candidateMutationIDPrefix + hex.EncodeToString(sum[:16])
}

func candidateConfirmationMemoryID(deviceID, clientMutationID string) string {
	sum := sha256.Sum256([]byte("mem|" + deviceID + "|" + clientMutationID))
	return "mem-" + hex.EncodeToString(sum[:8])
}

func candidateExpectedMemoryID(deviceID string, candidate CandidateCard, clientMutationID string) string {
	if trimmed := strings.TrimSpace(candidate.MemoryID); trimmed != "" {
		return trimmed
	}
	return candidateConfirmationMemoryID(deviceID, clientMutationID)
}

func matchesCandidateConfirmationItem(
	item LocalOutboxItem,
	clientMutationID string,
	expectedMemoryID string,
) bool {
	return item.ClientMutationID == clientMutationID &&
		item.Request.Operation == contracts.MutationCreate &&
		item.Request.SourceType == "companion_confirm" &&
		item.Request.MemoryID == expectedMemoryID
}

func applyConfirmedOutboxItemToCandidate(
	candidate *CandidateCard,
	item LocalOutboxItem,
	now time.Time,
) {
	candidate.Status = "confirmed"
	candidate.LocalMutationID = item.ClientMutationID
	candidate.MemoryID = item.Request.MemoryID
	candidate.RecordType = item.Request.RecordType
	candidate.Scope = item.Request.Scope
	candidate.Subject = item.Request.Subject
	candidate.ContentBody = item.Request.ContentBody
	candidate.DataClass = item.Request.DataClass
	candidate.AllowedPurposes = append([]string(nil), item.Request.AllowedPurposes...)
	candidate.PermittedRoutes = append([]string(nil), item.Request.PermittedRoutes...)
	candidate.Pinned = item.Request.Pinned
	candidate.UpdatedAt = now
}

func (d *Daemon) reconcilePendingCandidatesLocked(items []LocalOutboxItem) error {
	hasCandidateConfirmation := false
	for _, item := range items {
		if item.Request.Operation == contracts.MutationCreate &&
			item.Request.SourceType == "companion_confirm" &&
			strings.HasPrefix(item.ClientMutationID, candidateMutationIDPrefix) {
			hasCandidateConfirmation = true
			break
		}
	}
	if !hasCandidateConfirmation {
		return nil
	}
	candidates, err := d.store.LoadCandidates()
	if err != nil {
		return err
	}
	dirty := false
	now := time.Now().UTC()
	for index := range candidates {
		candidate := &candidates[index]
		if candidate.Status != "pending" {
			continue
		}
		clientMutationID := candidateConfirmationMutationID(d.cfg.DeviceID, candidate.CandidateID)
		expectedMemoryID := candidateExpectedMemoryID(d.cfg.DeviceID, *candidate, clientMutationID)
		for _, item := range items {
			if matchesCandidateConfirmationItem(item, clientMutationID, expectedMemoryID) {
				applyConfirmedOutboxItemToCandidate(candidate, item, now)
				dirty = true
				break
			}
		}
	}
	if !dirty {
		return nil
	}
	return d.store.SaveCandidates(candidates)
}

func (d *Daemon) candidateMutationRequest(candidate CandidateCard, clientMutationID string) contracts.MemoryMutationRequest {
	dataClass := candidate.DataClass
	if dataClass == "" {
		dataClass = contracts.DataClassPersonal
	}
	recordType := candidate.RecordType
	if recordType == "" {
		recordType = contracts.ClaimRecordFact
	}
	memoryID := strings.TrimSpace(candidate.MemoryID)
	if memoryID == "" && clientMutationID != "" {
		memoryID = candidateConfirmationMemoryID(d.cfg.DeviceID, clientMutationID)
	}
	return contracts.MemoryMutationRequest{
		SchemaVersion:     "1",
		OwnerID:           d.cfg.OwnerID,
		DeviceID:          d.cfg.DeviceID,
		Actor:             d.cfg.Actor,
		ClientMutationID:  clientMutationID,
		Operation:         contracts.MutationCreate,
		MemoryID:          memoryID,
		RecordType:        recordType,
		Scope:             candidate.Scope,
		Subject:           candidate.Subject,
		ContentBody:       candidate.ContentBody,
		DataClass:         dataClass,
		AllowedPurposes:   append([]string(nil), candidate.AllowedPurposes...),
		PermittedRoutes:   append([]string(nil), candidate.PermittedRoutes...),
		Pinned:            candidate.Pinned,
		VerificationState: contracts.VerifyUserVerified,
		ClaimStatus:       contracts.ClaimSupported,
		SourceType:        "companion_confirm",
	}
}

func applyCandidateOverride(candidate *CandidateCard, override CandidateCard) {
	if override.RecordType != "" {
		candidate.RecordType = override.RecordType
	}
	if override.Scope != "" {
		candidate.Scope = override.Scope
	}
	if override.Subject != "" {
		candidate.Subject = override.Subject
	}
	if override.ContentBody != "" {
		candidate.ContentBody = override.ContentBody
	}
	if override.DataClass != "" {
		candidate.DataClass = override.DataClass
	}
}

// DismissCandidate marks a candidate as rejected by the user.
func (d *Daemon) DismissCandidate(id string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	candidates, err := d.store.LoadCandidates()
	if err != nil {
		return err
	}
	for index := range candidates {
		if candidates[index].CandidateID == id {
			switch candidates[index].Status {
			case "confirmed":
				return ErrCandidateAlreadyConfirmed
			case "dismissed":
				return nil
			}
			clientMutationID := candidateConfirmationMutationID(d.cfg.DeviceID, candidates[index].CandidateID)
			expectedMemoryID := candidateExpectedMemoryID(d.cfg.DeviceID, candidates[index], clientMutationID)
			items, err := d.store.LoadOutbox()
			if err != nil {
				return err
			}
			for _, item := range items {
				if matchesCandidateConfirmationItem(item, clientMutationID, expectedMemoryID) {
					applyConfirmedOutboxItemToCandidate(&candidates[index], item, time.Now().UTC())
					if saveErr := d.store.SaveCandidates(candidates); saveErr != nil {
						return saveErr
					}
					return ErrCandidateAlreadyConfirmed
				}
			}
			candidates[index].Status = "dismissed"
			candidates[index].UpdatedAt = time.Now().UTC()
			return d.store.SaveCandidates(candidates)
		}
	}
	return ErrCandidateNotFound
}

// ListConflicts combines server conflicts with locally queued conflict results.
func (d *Daemon) ListConflicts() ([]ConflictView, error) {
	cache, err := d.store.LoadCache()
	if err != nil {
		return nil, err
	}
	items, err := d.store.LoadOutbox()
	if err != nil {
		return nil, err
	}

	conflicts := make(map[string]contracts.MemoryConflict, len(cache.Conflicts))
	proposals := make(map[string]contracts.MemoryMutationRequest, len(cache.Conflicts))
	for _, conflict := range cache.Conflicts {
		conflicts[conflict.ConflictID] = conflict
		if len(conflict.ProposedPayload) > 0 {
			var proposed contracts.MemoryMutationRequest
			if err := json.Unmarshal(conflict.ProposedPayload, &proposed); err == nil {
				proposals[conflict.ConflictID] = proposed
			}
		}
	}
	for _, item := range items {
		if item.State != "conflict" || item.ConflictID == "" {
			continue
		}
		conflict, exists := conflicts[item.ConflictID]
		if !exists {
			conflict = contracts.MemoryConflict{
				ConflictID:      item.ConflictID,
				MemoryID:        item.Request.MemoryID,
				OwnerID:         d.cfg.OwnerID,
				CurrentRevision: item.ServerRevision,
				Status:          "open",
			}
			conflicts[item.ConflictID] = conflict
		}
		proposals[item.ConflictID] = item.Request
	}

	result := make([]ConflictView, 0, len(conflicts))
	for conflictID, conflict := range conflicts {
		view := ConflictView{
			Conflict:        conflict,
			ProposedPayload: proposals[conflictID],
		}
		if claim, exists := cache.Claims[conflict.MemoryID]; exists {
			view.ServerClaim = &claim
		}
		result = append(result, view)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Conflict.ConflictID < result[j].Conflict.ConflictID
	})
	return result, nil
}

// ResolveConflict queues and attempts to sync a user-selected resolution.
func (d *Daemon) ResolveConflict(
	ctx context.Context,
	conflictID string,
	resolution ConflictResolveRequest,
) (LocalOutboxItem, SyncSummary, bool, error) {
	conflicts, err := d.ListConflicts()
	if err != nil {
		return LocalOutboxItem{}, SyncSummary{}, false, err
	}
	var selected *ConflictView
	for index := range conflicts {
		if conflicts[index].Conflict.ConflictID == conflictID {
			selected = &conflicts[index]
			break
		}
	}
	if selected == nil {
		return LocalOutboxItem{}, SyncSummary{}, false, ErrLocalConflictNotFound
	}

	cache, err := d.store.LoadCache()
	if err != nil {
		return LocalOutboxItem{}, SyncSummary{}, false, err
	}
	conflict := selected.Conflict
	memoryID := conflict.MemoryID
	claim, hasClaim := cache.Claims[memoryID]
	baseRevision := conflict.CurrentRevision
	if hasClaim && claim.CurrentRevision > 0 {
		baseRevision = claim.CurrentRevision
	}
	proposed := selected.ProposedPayload

	recordType := resolution.RecordType
	if recordType == "" {
		if hasClaim {
			recordType = claim.RecordType
		} else {
			recordType = proposed.RecordType
		}
	}
	scope := resolution.Scope
	if scope == "" {
		if hasClaim {
			scope = claim.Scope
		} else {
			scope = proposed.Scope
		}
	}
	subject := resolution.Subject
	if subject == "" {
		if hasClaim {
			subject = claim.Subject
		} else {
			subject = proposed.Subject
		}
	}
	dataClass := resolution.DataClass
	if dataClass == "" {
		if hasClaim {
			dataClass = claim.DataClass
		} else {
			dataClass = proposed.DataClass
		}
	}
	contentBody := resolution.ContentBody
	contentJSON := resolution.ContentJSON
	if contentBody == "" && len(contentJSON) == 0 {
		if hasClaim {
			contentBody = claim.ContentBody
			contentJSON = claim.ContentJSON
		} else {
			contentBody = proposed.ContentBody
			contentJSON = proposed.ContentJSON
		}
	}
	pinned := false
	if hasClaim {
		pinned = claim.Pinned
	} else {
		pinned = proposed.Pinned
	}
	if resolution.Pinned != nil {
		pinned = *resolution.Pinned
	}

	item, err := func() (LocalOutboxItem, error) {
		d.mu.Lock()
		defer d.mu.Unlock()

		item, items, err := d.prepareMutationLocked(contracts.MemoryMutationRequest{
			Operation:         contracts.MutationConflictResolve,
			TargetConflictID:  conflictID,
			MemoryID:          memoryID,
			BaseRevision:      baseRevision,
			RecordType:        recordType,
			Scope:             scope,
			Subject:           subject,
			ContentBody:       contentBody,
			ContentJSON:       contentJSON,
			Pinned:            pinned,
			DataClass:         dataClass,
			ClaimStatus:       contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified,
			SourceType:        "companion_conflict_resolve",
			ResolutionNote:    resolution.ResolutionNote,
		})
		if err != nil {
			return LocalOutboxItem{}, err
		}
		filtered := items[:0]
		for _, queued := range items {
			if queued.ConflictID == conflictID && queued.State == "conflict" {
				continue
			}
			filtered = append(filtered, queued)
		}
		if err := d.store.SaveOutbox(filtered); err != nil {
			return LocalOutboxItem{}, err
		}
		return item, nil
	}()
	if err != nil {
		return LocalOutboxItem{}, SyncSummary{}, false, err
	}

	summary, syncErr := d.SyncNow(ctx)
	remaining, loadErr := d.store.LoadOutbox()
	if loadErr != nil {
		return item, summary, false, loadErr
	}
	for _, queued := range remaining {
		if queued.ClientMutationID == item.ClientMutationID {
			if queued.State == "rejected" {
				return queued, summary, false, errors.New(queued.LastError)
			}
			if queued.State == "conflict" {
				return queued, summary, false, errors.New("conflict resolution was rejected as a conflict")
			}
			if syncErr != nil {
				return item, summary, false, nil
			}
			return queued, summary, false, nil
		}
	}
	if syncErr != nil {
		return item, summary, false, syncErr
	}
	return item, summary, summary.PushedCount > 0, nil
}

// AckOutboxEvent acknowledges one event for this device.
func (d *Daemon) AckOutboxEvent(ctx context.Context, sequence int64) error {
	if err := d.client.AckDeviceOutbox(
		ctx,
		d.cfg.OwnerID,
		d.cfg.DeviceID,
		sequence,
	); err != nil {
		return err
	}
	cache, err := d.store.LoadCache()
	if err != nil {
		return err
	}
	for index := range cache.DeviceOutbox {
		if cache.DeviceOutbox[index].EventSeq == sequence {
			cache.DeviceOutbox[index].Acked = true
		}
	}
	return d.store.SaveCache(cache)
}

// Run synchronizes repeatedly until the context is canceled.
func (d *Daemon) Run(ctx context.Context) {
	ticker := time.NewTicker(d.cfg.SyncInterval())
	defer ticker.Stop()
	for {
		_, _ = d.SyncNow(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
