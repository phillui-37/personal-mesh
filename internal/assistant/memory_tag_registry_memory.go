package assistant

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// SetMaxActiveTagsFn configures the live owner active-tag cap on MemoryLedger.
func (m *MemoryLedger) SetMaxActiveTagsFn(fn func() int) {
	m.mu.Lock()
	m.maxActiveTagsFn = fn
	m.mu.Unlock()
}

func (m *MemoryLedger) effectiveMaxActiveTagsLocked() int {
	if m.maxActiveTagsFn != nil {
		if v := m.maxActiveTagsFn(); v > 0 {
			return v
		}
	}
	return DefaultMaxActiveMemoryTags
}

func (m *MemoryLedger) ensureTagMapsLocked() {
	if m.tags == nil {
		m.tags = make(map[string]*MemoryTag)
	}
	if m.claimTags == nil {
		m.claimTags = make(map[string]map[string]struct{})
	}
}

func (m *MemoryLedger) findTagByOwnerSlugLocked(ownerID, slug string) *MemoryTag {
	for _, tg := range m.tags {
		if tg.OwnerID == ownerID && tg.Slug == slug {
			return tg
		}
	}
	return nil
}

func (m *MemoryLedger) activeTagCountLocked(ownerID string) int {
	n := 0
	for _, tg := range m.tags {
		if tg.OwnerID == ownerID && tg.ArchivedAt == nil {
			n++
		}
	}
	return n
}

func (m *MemoryLedger) activeSharedSlugsLocked(ownerID string) map[string]bool {
	m.ensureTagMapsLocked()
	out := make(map[string]bool)
	for _, tg := range m.tags {
		if tg.OwnerID == ownerID && tg.ArchivedAt == nil && tg.Visibility == MemoryTagVisibilityShared {
			out[tg.Slug] = true
		}
	}
	return out
}

func (m *MemoryLedger) syncClaimTagsLocked(
	ownerID, memoryID string,
	rawTags []string,
	dataClass contracts.DataClass,
	permittedRoutes []string,
	assignedBy string,
	skipArchived bool,
	maxActive int,
	now time.Time,
) (activeSlugs []string, sharedSlugs []string) {
	m.ensureTagMapsLocked()
	existing := m.claimTags[memoryID]
	if existing == nil {
		existing = make(map[string]struct{})
	}
	// Preserve links to archived tags while replacing active tag links.
	kept := make(map[string]struct{})
	for tid := range existing {
		if tg := m.tags[tid]; tg != nil && tg.ArchivedAt != nil {
			kept[tid] = struct{}{}
		}
	}
	m.claimTags[memoryID] = kept

	norm := contracts.NormalizeMemoryTags(rawTags)
	if len(norm) == 0 {
		return []string{}, []string{}
	}
	if assignedBy == "" {
		assignedBy = MemoryTagSourceOwner
	}
	defaultVis := inferDefaultTagVisibility(dataClass, permittedRoutes)
	for _, rawSlug := range norm {
		slug, err := ValidateMemoryTagSlug(rawSlug)
		if err != nil {
			continue
		}
		tg := m.findTagByOwnerSlugLocked(ownerID, slug)
		if tg == nil {
			if maxActive > 0 && m.activeTagCountLocked(ownerID) >= maxActive {
				continue
			}
			tg = &MemoryTag{
				TagID:      newMemoryTagID(),
				OwnerID:    ownerID,
				Slug:       slug,
				Visibility: defaultVis,
				Source:     assignedBy,
				CreatedAt:  now,
				UpdatedAt:  now,
			}
			m.tags[tg.TagID] = tg
		} else if tg.ArchivedAt != nil && skipArchived {
			continue
		}
		kept[tg.TagID] = struct{}{}
		if tg.ArchivedAt == nil {
			activeSlugs = append(activeSlugs, tg.Slug)
			if tg.Visibility == MemoryTagVisibilityShared {
				sharedSlugs = append(sharedSlugs, tg.Slug)
			}
		}
	}
	sort.Strings(activeSlugs)
	sort.Strings(sharedSlugs)
	return activeSlugs, sharedSlugs
}

func (m *MemoryLedger) clearClaimTagsLocked(memoryID string) {
	if m.claimTags != nil {
		delete(m.claimTags, memoryID)
	}
}

func (m *MemoryLedger) recomputeClaimsForTagOpLocked(ownerID, opID string, memoryIDs []string, now time.Time) {
	for _, memID := range memoryIDs {
		c := m.claims[memID]
		if c == nil || c.OwnerID != ownerID || c.ForgottenAt != nil || c.ClaimStatus == contracts.ClaimForgotten || c.ClaimStatus == contracts.ClaimSuperseded {
			continue
		}
		var activeSlugs, sharedSlugs []string
		for tid := range m.claimTags[memID] {
			tg := m.tags[tid]
			if tg == nil || tg.ArchivedAt != nil {
				continue
			}
			activeSlugs = append(activeSlugs, tg.Slug)
			if tg.Visibility == MemoryTagVisibilityShared {
				sharedSlugs = append(sharedSlugs, tg.Slug)
			}
		}
		sort.Strings(activeSlugs)
		sort.Strings(sharedSlugs)

		prior := c.CurrentRevision
		m.nextRev++
		revNum := m.nextRev
		c.CurrentRevision = revNum
		c.Tags = activeSlugs
		c.SearchTokens = FormatSearchTokens(c.Scope, c.Subject, c.ContentBody, sharedSlugs)
		// Preserve c.RecordedAt untouched so decay weighting is unaffected by tag housekeeping.

		rev := contracts.SharedMemoryRevision{
			ServerRevision:    revNum,
			MemoryID:          c.MemoryID,
			OwnerID:           c.OwnerID,
			SchemaVersion:     c.SchemaVersion,
			Operation:         contracts.MutationCorrect,
			BaseRevision:      prior,
			PriorRevision:     &prior,
			DeviceID:          "assistant-core",
			ClientMutationID:  fmt.Sprintf("tagop:%s:%s", opID, c.MemoryID),
			PayloadSHA256:     deterministicID("sha", opID, c.MemoryID, strings.Join(activeSlugs, ",")),
			RecordType:        c.RecordType,
			Scope:             c.Scope,
			Subject:           c.Subject,
			ClaimStatus:       c.ClaimStatus,
			VerificationState: c.VerificationState,
			DataClass:         c.DataClass,
			AllowedPurposes:   append([]string(nil), c.AllowedPurposes...),
			PermittedRoutes:   append([]string(nil), c.PermittedRoutes...),
			Tags:              append([]string(nil), activeSlugs...),
			Pinned:            c.Pinned,
			ContentType:       c.ContentType,
			ContentBody:       c.ContentBody,
			ContentJSON:       append([]byte(nil), c.ContentJSON...),
			ArtifactRefs:      append([]contracts.ArtifactHashRef(nil), c.ArtifactRefs...),
			Actor:             "system:tag-registry",
			SourceDeviceID:    c.SourceDeviceID,
			SourceType:        c.SourceType,
			SourceID:          c.SourceID,
			Imported:          c.Imported,
			SourceSentAt:      c.SourceSentAt,
			SourceTimezone:    c.SourceTimezone,
			EventAt:           c.EventAt,
			ValidFrom:         c.ValidFrom,
			ValidTo:           c.ValidTo,
			DueAt:             c.DueAt,
			CompletedAt:       c.CompletedAt,
			RecordedAt:        now,
			SupersedesID:      c.SupersedesID,
			CorrectionReason:  c.CorrectionReason,
		}
		m.revisions = append(m.revisions, rev)
		m.invalidateSnapshotSourcesLocked(ownerID, c.MemoryID, prior)
	}
}

func (m *MemoryLedger) ListTags(_ context.Context, ownerID string, includeArchived bool, modelRoute string) ([]MemoryTag, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return nil, fmt.Errorf("%w: owner_id is required", ErrMemoryTagInvalid)
	}
	isLocal := IsLocalModelRoute(modelRoute)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureTagMapsLocked()

	counts := make(map[string]int)
	for memID, tids := range m.claimTags {
		c := m.claims[memID]
		if c == nil || c.OwnerID != owner || c.ForgottenAt != nil || c.ClaimStatus == contracts.ClaimForgotten || c.ClaimStatus == contracts.ClaimSuperseded {
			continue
		}
		if !isLocal && !contracts.RoutePermitsClaim(modelRoute, c.PermittedRoutes, c.DataClass) {
			continue
		}
		for tid := range tids {
			counts[tid]++
		}
	}
	var out []MemoryTag
	for _, tg := range m.tags {
		if tg.OwnerID != owner {
			continue
		}
		if !includeArchived && tg.ArchivedAt != nil {
			continue
		}
		if !isLocal && tg.Visibility != MemoryTagVisibilityShared {
			continue
		}
		cp := *tg
		cp.ClaimCount = counts[tg.TagID]
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ClaimCount != out[j].ClaimCount {
			return out[i].ClaimCount > out[j].ClaimCount
		}
		return out[i].Slug < out[j].Slug
	})
	return out, nil
}

func (m *MemoryLedger) CreateTag(_ context.Context, ownerID string, req MemoryTagCreateRequest, maxActive int) (MemoryTag, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return MemoryTag{}, fmt.Errorf("%w: owner_id is required", ErrMemoryTagInvalid)
	}
	slug, err := ValidateMemoryTagSlug(req.Slug)
	if err != nil {
		return MemoryTag{}, err
	}
	display, err := normalizeSafeTagText(req.DisplayName, 80)
	if err != nil {
		return MemoryTag{}, err
	}
	desc, err := normalizeSafeTagText(req.Description, 200)
	if err != nil {
		return MemoryTag{}, err
	}
	vis, err := normalizeTagVisibility(req.Visibility)
	if err != nil {
		return MemoryTag{}, err
	}
	if maxActive <= 0 {
		maxActive = DefaultMaxActiveMemoryTags
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureTagMapsLocked()
	if m.findTagByOwnerSlugLocked(owner, slug) != nil {
		return MemoryTag{}, fmt.Errorf("%w: tag %q already exists", ErrMemoryTagConflict, slug)
	}
	if m.activeTagCountLocked(owner) >= maxActive {
		return MemoryTag{}, fmt.Errorf("%w: active tag limit (%d) reached", ErrMemoryTagCapHit, maxActive)
	}
	now := m.nowFn().UTC()
	tg := &MemoryTag{
		TagID:       newMemoryTagID(),
		OwnerID:     owner,
		Slug:        slug,
		DisplayName: display,
		Description: desc,
		Visibility:  vis,
		Source:      MemoryTagSourceOwner,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	m.tags[tg.TagID] = tg
	return *tg, nil
}

func (m *MemoryLedger) UpdateTag(_ context.Context, ownerID, tagID string, req MemoryTagUpdateRequest) (MemoryTag, error) {
	owner := strings.TrimSpace(ownerID)
	tid := strings.TrimSpace(tagID)
	if owner == "" || tid == "" {
		return MemoryTag{}, fmt.Errorf("%w: owner_id and tag_id are required", ErrMemoryTagInvalid)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureTagMapsLocked()
	tg := m.tags[tid]
	if tg == nil || tg.OwnerID != owner {
		return MemoryTag{}, ErrMemoryTagNotFound
	}
	now := m.nowFn().UTC()
	needsSync := false
	if req.Slug != nil {
		slug, err := ValidateMemoryTagSlug(*req.Slug)
		if err != nil {
			return MemoryTag{}, err
		}
		if slug != tg.Slug {
			if other := m.findTagByOwnerSlugLocked(owner, slug); other != nil && other.TagID != tid {
				return MemoryTag{}, fmt.Errorf("%w: tag %q already exists", ErrMemoryTagConflict, slug)
			}
			tg.Slug = slug
			needsSync = true
		}
	}
	if req.DisplayName != nil {
		disp, err := normalizeSafeTagText(*req.DisplayName, 80)
		if err != nil {
			return MemoryTag{}, err
		}
		tg.DisplayName = disp
	}
	if req.Description != nil {
		desc, err := normalizeSafeTagText(*req.Description, 200)
		if err != nil {
			return MemoryTag{}, err
		}
		tg.Description = desc
	}
	if req.Visibility != nil {
		vis, err := normalizeTagVisibility(*req.Visibility)
		if err != nil {
			return MemoryTag{}, err
		}
		if vis != tg.Visibility {
			tg.Visibility = vis
			needsSync = true
		}
	}
	if req.Archived != nil {
		if *req.Archived && tg.ArchivedAt == nil {
			ts := now
			tg.ArchivedAt = &ts
			needsSync = true
		} else if !*req.Archived && tg.ArchivedAt != nil {
			maxActive := m.effectiveMaxActiveTagsLocked()
			if m.activeTagCountLocked(owner) >= maxActive {
				return MemoryTag{}, fmt.Errorf("%w: active tag limit (%d) reached", ErrMemoryTagCapHit, maxActive)
			}
			tg.ArchivedAt = nil
			needsSync = true
		}
	}
	tg.UpdatedAt = now
	cp := *tg
	if needsSync {
		var affected []string
		for memID, tids := range m.claimTags {
			if _, ok := tids[tid]; ok {
				affected = append(affected, memID)
			}
		}
		sort.Strings(affected)
		m.recomputeClaimsForTagOpLocked(owner, fmt.Sprintf("upd-%s-%d", tid, now.UnixNano()), affected, now)
		cp.ClaimCount = len(affected)
	}
	return cp, nil
}

func (m *MemoryLedger) MergeTag(_ context.Context, ownerID, sourceTagID, targetTagID string) (MemoryTag, error) {
	owner := strings.TrimSpace(ownerID)
	srcID := strings.TrimSpace(sourceTagID)
	dstID := strings.TrimSpace(targetTagID)
	if owner == "" || srcID == "" || dstID == "" || srcID == dstID {
		return MemoryTag{}, fmt.Errorf("%w: distinct source and target tag_id are required", ErrMemoryTagInvalid)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureTagMapsLocked()
	src := m.tags[srcID]
	dst := m.tags[dstID]
	if src == nil || src.OwnerID != owner || dst == nil || dst.OwnerID != owner {
		return MemoryTag{}, ErrMemoryTagNotFound
	}
	now := m.nowFn().UTC()
	var affected []string
	for memID, tids := range m.claimTags {
		if _, ok := tids[srcID]; ok {
			delete(tids, srcID)
			tids[dstID] = struct{}{}
			affected = append(affected, memID)
		}
	}
	delete(m.tags, srcID)
	dst.UpdatedAt = now
	sort.Strings(affected)
	m.recomputeClaimsForTagOpLocked(owner, fmt.Sprintf("mrg-%s-%s-%d", srcID, dstID, now.UnixNano()), affected, now)

	cp := *dst
	count := 0
	for memID, tids := range m.claimTags {
		c := m.claims[memID]
		if c != nil && c.OwnerID == owner && c.ForgottenAt == nil && c.ClaimStatus != contracts.ClaimForgotten && c.ClaimStatus != contracts.ClaimSuperseded {
			if _, ok := tids[dstID]; ok {
				count++
			}
		}
	}
	cp.ClaimCount = count
	return cp, nil
}

func (m *MemoryLedger) DeleteTag(_ context.Context, ownerID, tagID string) error {
	owner := strings.TrimSpace(ownerID)
	tid := strings.TrimSpace(tagID)
	if owner == "" || tid == "" {
		return fmt.Errorf("%w: owner_id and tag_id are required", ErrMemoryTagInvalid)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureTagMapsLocked()
	tg := m.tags[tid]
	if tg == nil || tg.OwnerID != owner {
		return ErrMemoryTagNotFound
	}
	now := m.nowFn().UTC()
	var affected []string
	for memID, tids := range m.claimTags {
		if _, ok := tids[tid]; ok {
			delete(tids, tid)
			affected = append(affected, memID)
		}
	}
	delete(m.tags, tid)
	sort.Strings(affected)
	m.recomputeClaimsForTagOpLocked(owner, fmt.Sprintf("del-%s-%d", tid, now.UnixNano()), affected, now)
	return nil
}

func (m *MemoryLedger) ApplyAssistantTagOps(
	_ context.Context,
	ownerID, turnRoute, signalEventID string,
	ops []MemoryTagOp,
	maxActive int,
) (int, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" || len(ops) == 0 {
		return 0, nil
	}
	if maxActive <= 0 {
		maxActive = DefaultMaxActiveMemoryTags
	}
	if len(ops) > MaxAssistantTagOpsPerTurn {
		ops = ops[:MaxAssistantTagOpsPerTurn]
	}
	isLocal := IsLocalModelRoute(turnRoute)

	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensureTagMapsLocked()
	now := m.nowFn().UTC()
	applied := 0
	var affected []string

	for _, op := range ops {
		memID := strings.TrimSpace(op.MemoryID)
		if memID == "" || op.ExpectedRevision <= 0 {
			continue
		}
		c := m.claims[memID]
		if c == nil || c.OwnerID != owner || c.ForgottenAt != nil || c.ClaimStatus == contracts.ClaimForgotten || c.ClaimStatus == contracts.ClaimSuperseded {
			continue
		}
		if c.VerificationState == contracts.VerifyUnverified || c.VerificationState == contracts.VerifyInferred {
			continue
		}
		if c.CurrentRevision != op.ExpectedRevision {
			continue
		}
		if !contracts.PurposePermitted("assistant_context", c.AllowedPurposes) || !contracts.RoutePermitsClaim(turnRoute, c.PermittedRoutes, c.DataClass) {
			continue
		}
		if m.claimTags[memID] == nil {
			m.claimTags[memID] = make(map[string]struct{})
		}
		changed := false
		rem := op.RemoveTags
		if len(rem) > MaxTagsPerAssistantOp {
			rem = rem[:MaxTagsPerAssistantOp]
		}
		for _, rawSlug := range rem {
			slug, serr := ValidateMemoryTagSlug(rawSlug)
			if serr != nil {
				continue
			}
			tg := m.findTagByOwnerSlugLocked(owner, slug)
			if tg == nil || tg.ArchivedAt != nil || (!isLocal && tg.Visibility != MemoryTagVisibilityShared) {
				continue
			}
			if _, ok := m.claimTags[memID][tg.TagID]; ok {
				delete(m.claimTags[memID], tg.TagID)
				changed = true
			}
		}
		add := op.AddTags
		if len(add) > MaxTagsPerAssistantOp {
			add = add[:MaxTagsPerAssistantOp]
		}
		defaultVis := inferDefaultTagVisibility(c.DataClass, c.PermittedRoutes)
		for _, rawSlug := range add {
			slug, serr := ValidateMemoryTagSlug(rawSlug)
			if serr != nil {
				continue
			}
			tg := m.findTagByOwnerSlugLocked(owner, slug)
			if tg == nil {
				if !isLocal && defaultVis != MemoryTagVisibilityShared {
					continue
				}
				if m.activeTagCountLocked(owner) >= maxActive {
					continue
				}
				tg = &MemoryTag{
					TagID:      newMemoryTagID(),
					OwnerID:    owner,
					Slug:       slug,
					Visibility: defaultVis,
					Source:     MemoryTagSourceAssistant,
					CreatedAt:  now,
					UpdatedAt:  now,
				}
				m.tags[tg.TagID] = tg
			} else if tg.ArchivedAt != nil || (!isLocal && tg.Visibility != MemoryTagVisibilityShared) {
				continue
			}
			if _, ok := m.claimTags[memID][tg.TagID]; !ok {
				m.claimTags[memID][tg.TagID] = struct{}{}
				changed = true
			}
		}
		if changed {
			applied++
			affected = append(affected, memID)
		}
	}
	if len(affected) > 0 {
		m.recomputeClaimsForTagOpLocked(owner, fmt.Sprintf("auto-%s-%d", sanitizeOpFragment(signalEventID), now.UnixNano()), affected, now)
	}
	return applied, nil
}

var _ MemoryTagRegistry = (*MemoryLedger)(nil)
