package assistant

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	MemoryTagVisibilityShared    = "shared"
	MemoryTagVisibilityLocalOnly = "local_only"

	MemoryTagSourceOwner     = "owner"
	MemoryTagSourceAssistant = "assistant"
	MemoryTagSourceDreaming  = "dreaming"
	MemoryTagSourceBackfill  = "backfill"

	DefaultMaxActiveMemoryTags = 200
	MaxAssistantTagOpsPerTurn  = 2
	MaxTagsPerAssistantOp      = 5
)

var (
	ErrMemoryTagInvalid  = errors.New("assistant: invalid memory tag")
	ErrMemoryTagConflict = errors.New("assistant: memory tag conflict")
	ErrMemoryTagNotFound = errors.New("assistant: memory tag not found")
	ErrMemoryTagCapHit   = errors.New("assistant: owner active memory tag cap reached")
)

// MemoryTag represents one reusable canonical tag dictionary row in memory_tags.
type MemoryTag struct {
	TagID       string     `json:"tag_id"`
	OwnerID     string     `json:"owner_id"`
	Slug        string     `json:"slug"`
	DisplayName string     `json:"display_name,omitempty"`
	Description string     `json:"description,omitempty"`
	Visibility  string     `json:"visibility"` // "shared" | "local_only"
	Source      string     `json:"source"`     // "owner" | "assistant" | "dreaming" | "backfill"
	ClaimCount  int        `json:"claim_count"`
	ArchivedAt  *time.Time `json:"archived_at,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

// MemoryTagCreateRequest creates a reusable owner tag in memory_tags.
type MemoryTagCreateRequest struct {
	Slug        string `json:"slug"`
	DisplayName string `json:"display_name,omitempty"`
	Description string `json:"description,omitempty"`
	Visibility  string `json:"visibility,omitempty"` // default "shared"
}

// MemoryTagUpdateRequest edits, renames, archives, or unarchives an existing memory_tags entry.
type MemoryTagUpdateRequest struct {
	Slug        *string `json:"slug,omitempty"`
	DisplayName *string `json:"display_name,omitempty"`
	Description *string `json:"description,omitempty"`
	Visibility  *string `json:"visibility,omitempty"`
	Archived    *bool   `json:"archived,omitempty"`
}

// MemoryTagOp is a strictly metadata-only tag mutation proposed by Lane 1 for an existing verified claim.
type MemoryTagOp struct {
	MemoryID         string   `json:"memory_id"`
	ExpectedRevision int64    `json:"expected_revision,omitempty"`
	AddTags          []string `json:"add_tags,omitempty"`
	RemoveTags       []string `json:"remove_tags,omitempty"`
}

// MemoryTagRegistry defines the normalized M-M tag dictionary interface implemented by SQLLedger (and MemoryLedger).
type MemoryTagRegistry interface {
	ListTags(ctx context.Context, ownerID string, includeArchived bool, modelRoute string) ([]MemoryTag, error)
	CreateTag(ctx context.Context, ownerID string, req MemoryTagCreateRequest, maxActive int) (MemoryTag, error)
	UpdateTag(ctx context.Context, ownerID, tagID string, req MemoryTagUpdateRequest) (MemoryTag, error)
	MergeTag(ctx context.Context, ownerID, sourceTagID, targetTagID string) (MemoryTag, error)
	DeleteTag(ctx context.Context, ownerID, tagID string) error
	ApplyAssistantTagOps(ctx context.Context, ownerID, turnRoute, signalEventID string, ops []MemoryTagOp, maxActive int) (int, error)
}

func newMemoryTagID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "mtag-" + hex.EncodeToString(b[:])
}

// ValidateMemoryTagSlug normalizes one tag slug and rejects secrets or prompt-injection tokens.
func ValidateMemoryTagSlug(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: slug is required", ErrMemoryTagInvalid)
	}
	if contracts.ContainsProhibitedSecret(trimmed) || ContainsSelfEvolveInjection(trimmed) {
		return "", fmt.Errorf("%w: slug contains prohibited content", ErrMemoryTagInvalid)
	}
	norm := contracts.NormalizeMemoryTags([]string{trimmed})
	if len(norm) == 0 || norm[0] == "" {
		return "", fmt.Errorf("%w: slug %q normalized to empty", ErrMemoryTagInvalid, raw)
	}
	slug := norm[0]
	if utf8.RuneCountInString(slug) > 48 {
		return "", fmt.Errorf("%w: slug exceeds 48 characters", ErrMemoryTagInvalid)
	}
	return slug, nil
}

func normalizeTagVisibility(raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return MemoryTagVisibilityShared, nil
	}
	if v != MemoryTagVisibilityShared && v != MemoryTagVisibilityLocalOnly {
		return "", fmt.Errorf("%w: visibility must be shared or local_only", ErrMemoryTagInvalid)
	}
	return v, nil
}

func inferDefaultTagVisibility(dataClass contracts.DataClass, permittedRoutes []string) string {
	if dataClass == contracts.DataClassSensitive || dataClass == contracts.DataClassRestricted {
		return MemoryTagVisibilityLocalOnly
	}
	if len(permittedRoutes) > 0 {
		allLocal := true
		for _, r := range permittedRoutes {
			if !IsLocalModelRoute(r) {
				allLocal = false
				break
			}
		}
		if allLocal {
			return MemoryTagVisibilityLocalOnly
		}
	}
	return MemoryTagVisibilityShared
}

func normalizeSafeTagText(raw string, maxRunes int) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	if contracts.ContainsProhibitedSecret(s) || ContainsSelfEvolveInjection(s) {
		return "", fmt.Errorf("%w: metadata contains prohibited content", ErrMemoryTagInvalid)
	}
	runes := []rune(s)
	if len(runes) > maxRunes {
		s = strings.TrimSpace(string(runes[:maxRunes]))
	}
	return s, nil
}

// syncClaimTagsTx atomically synchronizes memory_tags and memory_claim_tags for a claim inside
// the active ledger transaction. Returns (activeSlugs, sharedSlugs) so callers materialize
// activeSlugs into memory_claims.tags / memory_revisions.tags and omit local_only slugs from search_tokens.
func syncClaimTagsTx(
	ctx context.Context,
	tx *sql.Tx,
	ownerID, memoryID string,
	rawTags []string,
	dataClass contracts.DataClass,
	permittedRoutes []string,
	assignedBy string,
	skipArchived bool,
	maxActive int,
	now time.Time,
) (activeSlugs []string, sharedSlugs []string, err error) {
	// Only replace links to active (non-archived) tags so archived tag links remain preserved
	// across claim edits until explicit tag deletion or terminal claim mutation (forget/supersede).
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM memory_claim_tags
		WHERE memory_id = $1
		  AND tag_id IN (SELECT tag_id FROM memory_tags WHERE owner_id = $2 AND archived_at IS NULL)`,
		memoryID, ownerID,
	); err != nil {
		if isMissingTableErr(err) {
			norm := contracts.NormalizeMemoryTags(rawTags)
			return norm, norm, nil
		}
		return nil, nil, fmt.Errorf("clear active memory_claim_tags: %w", err)
	}
	norm := contracts.NormalizeMemoryTags(rawTags)
	if len(norm) == 0 {
		return []string{}, []string{}, nil
	}
	if assignedBy == "" {
		assignedBy = MemoryTagSourceOwner
	}
	defaultVis := inferDefaultTagVisibility(dataClass, permittedRoutes)

	for _, rawSlug := range norm {
		slug, serr := ValidateMemoryTagSlug(rawSlug)
		if serr != nil {
			continue
		}
		var tagID, vis string
		var archivedAt sql.NullTime
		qerr := tx.QueryRowContext(ctx,
			`SELECT tag_id, visibility, archived_at FROM memory_tags WHERE owner_id = $1 AND slug = $2`,
			ownerID, slug,
		).Scan(&tagID, &vis, &archivedAt)
		switch {
		case errors.Is(qerr, sql.ErrNoRows):
			if maxActive > 0 {
				var activeCount int
				if cerr := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_tags WHERE owner_id = $1 AND archived_at IS NULL`, ownerID).Scan(&activeCount); cerr != nil {
					return nil, nil, fmt.Errorf("count active memory_tags: %w", cerr)
				}
				if activeCount >= maxActive {
					// Enforce per-owner active-tag cap without blocking memory persistence.
					continue
				}
			}
			tagID = newMemoryTagID()
			vis = defaultVis
			if _, ierr := tx.ExecContext(ctx, `
				INSERT INTO memory_tags (tag_id, owner_id, slug, display_name, description, visibility, source, created_at, updated_at)
				VALUES ($1, $2, $3, '', '', $4, $5, $6, $6)`,
				tagID, ownerID, slug, vis, assignedBy, now,
			); ierr != nil {
				return nil, nil, fmt.Errorf("insert memory_tag %q: %w", slug, ierr)
			}
		case qerr != nil:
			return nil, nil, fmt.Errorf("lookup memory_tag %q: %w", slug, qerr)
		default:
			if archivedAt.Valid && skipArchived {
				continue
			}
		}
		if _, lerr := tx.ExecContext(ctx, `
			INSERT INTO memory_claim_tags (memory_id, tag_id, assigned_by, created_at)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (memory_id, tag_id) DO NOTHING`,
			memoryID, tagID, assignedBy, now,
		); lerr != nil {
			return nil, nil, fmt.Errorf("insert memory_claim_tags (%s, %s): %w", memoryID, tagID, lerr)
		}
		if !archivedAt.Valid {
			activeSlugs = append(activeSlugs, slug)
			if vis == MemoryTagVisibilityShared {
				sharedSlugs = append(sharedSlugs, slug)
			}
		}
	}
	sort.Strings(activeSlugs)
	sort.Strings(sharedSlugs)
	return activeSlugs, sharedSlugs, nil
}

// clearClaimTagsTx removes M-M links for a terminal (forgotten/superseded) claim while preserving
// the reusable memory_tags dictionary rows.
func clearClaimTagsTx(ctx context.Context, tx *sql.Tx, memoryID string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM memory_claim_tags WHERE memory_id = $1`, memoryID); err != nil {
		if isMissingTableErr(err) {
			return nil
		}
		return fmt.Errorf("clear memory_claim_tags for %s: %w", memoryID, err)
	}
	return nil
}

// BackfillMemoryTags idempotently populates memory_tags and memory_claim_tags from active
// memory_claims that carry legacy JSON tags without M-M rows yet, serialized under the ledger lock.
// Aggregated tag visibility uses the strictest visibility across all claims sharing (owner_id, slug),
// and claims containing any local_only tag have their search_tokens rebuilt omitting private slugs.
func (s *SQLLedger) BackfillMemoryTags(ctx context.Context) error {
	if s == nil || s.db == nil {
		return nil
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockLedgerMetaTx(ctx, tx); err != nil {
		if isMissingTableErr(err) {
			return nil
		}
		return err
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT memory_id, owner_id, scope, subject, COALESCE(content_body, ''), tags, data_class, permitted_routes
		FROM memory_claims
		WHERE forgotten_at IS NULL
		  AND claim_status NOT IN ('forgotten', 'superseded')
		  AND tags::text <> '[]'
		  AND tags::text <> ''`)
	if err != nil {
		if isMissingTableErr(err) {
			return nil
		}
		return err
	}
	type claimRow struct {
		memoryID        string
		ownerID         string
		scope           string
		subject         string
		contentBody     string
		tags            []string
		dataClass       contracts.DataClass
		permittedRoutes []string
	}
	var allClaims []claimRow
	strictestVis := map[string]string{} // ownerID + "\x00" + slug -> visibility
	for rows.Next() {
		var memID, ownerID, scope, subject, body, rawTags, dc, rawRoutes string
		if err := rows.Scan(&memID, &ownerID, &scope, &subject, &body, &rawTags, &dc, &rawRoutes); err != nil {
			_ = rows.Close()
			return err
		}
		var tags, routes []string
		_ = json.Unmarshal([]byte(rawTags), &tags)
		_ = json.Unmarshal([]byte(rawRoutes), &routes)
		normTags := contracts.NormalizeMemoryTags(tags)
		if len(normTags) == 0 {
			continue
		}
		vis := inferDefaultTagVisibility(contracts.DataClass(dc), routes)
		for _, rawSl := range normTags {
			sl, serr := ValidateMemoryTagSlug(rawSl)
			if serr != nil {
				continue
			}
			key := ownerID + "\x00" + sl
			if strictestVis[key] != MemoryTagVisibilityLocalOnly {
				strictestVis[key] = vis
			}
		}
		allClaims = append(allClaims, claimRow{
			memoryID:        memID,
			ownerID:         ownerID,
			scope:           scope,
			subject:         subject,
			contentBody:     body,
			tags:            normTags,
			dataClass:       contracts.DataClass(dc),
			permittedRoutes: routes,
		})
	}
	rowsErr := rows.Err()
	_ = rows.Close()
	if rowsErr != nil {
		return rowsErr
	}
	if len(allClaims) == 0 {
		return tx.Commit()
	}

	// Pre-create missing memory_tags rows with the strictest aggregated visibility per (owner, slug).
	for key, vis := range strictestVis {
		parts := strings.SplitN(key, "\x00", 2)
		if len(parts) != 2 {
			continue
		}
		ownerID, slug := parts[0], parts[1]
		var existingID string
		qerr := tx.QueryRowContext(ctx, `SELECT tag_id FROM memory_tags WHERE owner_id = $1 AND slug = $2`, ownerID, slug).Scan(&existingID)
		if errors.Is(qerr, sql.ErrNoRows) {
			if _, ierr := tx.ExecContext(ctx, `
				INSERT INTO memory_tags (tag_id, owner_id, slug, display_name, description, visibility, source, created_at, updated_at)
				VALUES ($1, $2, $3, '', '', $4, $5, $6, $6)`,
				newMemoryTagID(), ownerID, slug, vis, MemoryTagSourceBackfill, now,
			); ierr != nil {
				if isMissingTableErr(ierr) {
					return nil
				}
				return fmt.Errorf("backfill insert memory_tag %q: %w", slug, ierr)
			}
		} else if qerr != nil {
			if isMissingTableErr(qerr) {
				return nil
			}
			return qerr
		}
	}

	for _, c := range allClaims {
		var existingLinks int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_claim_tags WHERE memory_id = $1`, c.memoryID).Scan(&existingLinks); err != nil {
			if isMissingTableErr(err) {
				return nil
			}
			return err
		}
		if existingLinks > 0 {
			continue
		}
		activeSlugs, sharedSlugs, err := syncClaimTagsTx(ctx, tx, c.ownerID, c.memoryID, c.tags, c.dataClass, c.permittedRoutes, MemoryTagSourceBackfill, false, 0, now)
		if err != nil {
			return err
		}
		if len(sharedSlugs) < len(activeSlugs) {
			// Rebuild search_tokens omitting local_only tag slugs so external keyword queries cannot probe them.
			newTokens := FormatSearchTokens(c.scope, c.subject, c.contentBody, sharedSlugs)
			if _, uerr := tx.ExecContext(ctx, `UPDATE memory_claims SET search_tokens = $1 WHERE memory_id = $2`, newTokens, c.memoryID); uerr != nil {
				return fmt.Errorf("rebuild backfilled search_tokens for %s: %w", c.memoryID, uerr)
			}
		}
	}
	return tx.Commit()
}

// lockLedgerMetaTx acquires the global ledger serialization lock before allocating revisions or mutating bulk tags.
func lockLedgerMetaTx(ctx context.Context, tx *sql.Tx) error {
	var epoch string
	err := tx.QueryRowContext(ctx, `SELECT ledger_epoch FROM memory_ledger_meta WHERE singleton_id = 1 FOR UPDATE`).Scan(&epoch)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("lock memory_ledger_meta: %w", err)
	}
	return nil
}

// recomputeClaimsForTagOpTx recomputes materialized tags, search_tokens, and bumps server_revision
// for every active claim in memoryIDs under the active serialized ledger transaction while strictly
// preserving original memory_claims.recorded_at so metadata-only tag edits never reset recency decay.
func (s *SQLLedger) recomputeClaimsForTagOpTx(ctx context.Context, tx *sql.Tx, ownerID, opID string, memoryIDs []string, now time.Time) error {
	seen := map[string]bool{}
	for _, memID := range memoryIDs {
		if memID == "" || seen[memID] {
			continue
		}
		seen[memID] = true

		var c contracts.SharedMemoryClaim
		var rawPurposes, rawRoutes, rawTags, rawArtifacts string
		var contentBody, contentJSON sql.NullString
		var sourceSentAt, eventAt, validFrom, validTo, dueAt, completedAt, forgottenAt sql.NullTime
		err := tx.QueryRowContext(ctx, `
			SELECT memory_id, owner_id, schema_version, record_type, scope, subject, current_revision,
			       claim_status, verification_state, data_class, allowed_purposes, permitted_routes, tags, pinned,
			       content_type, content_body, content_json, artifact_refs,
			       actor, source_device_id, source_type, source_id, imported,
			       source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
			       recorded_at, supersedes_id, correction_reason, forgotten_at
			FROM memory_claims
			WHERE memory_id = $1 AND owner_id = $2`,
			memID, ownerID,
		).Scan(
			&c.MemoryID, &c.OwnerID, &c.SchemaVersion, &c.RecordType, &c.Scope, &c.Subject, &c.CurrentRevision,
			&c.ClaimStatus, &c.VerificationState, &c.DataClass, &rawPurposes, &rawRoutes, &rawTags, &c.Pinned,
			&c.ContentType, &contentBody, &contentJSON, &rawArtifacts,
			&c.Actor, &c.SourceDeviceID, &c.SourceType, &c.SourceID, &c.Imported,
			&sourceSentAt, &c.SourceTimezone, &eventAt, &validFrom, &validTo, &dueAt, &completedAt,
			&c.RecordedAt, &c.SupersedesID, &c.CorrectionReason, &forgottenAt,
		)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		if forgottenAt.Valid || c.ClaimStatus == contracts.ClaimForgotten || c.ClaimStatus == contracts.ClaimSuperseded {
			continue
		}

		// Load active (non-archived) tags for this claim from M-M join.
		tagRows, err := tx.QueryContext(ctx, `
			SELECT mt.slug, mt.visibility
			FROM memory_claim_tags mct
			JOIN memory_tags mt ON mt.tag_id = mct.tag_id
			WHERE mct.memory_id = $1 AND mt.owner_id = $2 AND mt.archived_at IS NULL
			ORDER BY mt.slug ASC`,
			memID, ownerID,
		)
		if err != nil {
			return err
		}
		activeSlugs := []string{}
		sharedSlugs := []string{}
		for tagRows.Next() {
			var slug, vis string
			if serr := tagRows.Scan(&slug, &vis); serr != nil {
				tagRows.Close()
				return serr
			}
			activeSlugs = append(activeSlugs, slug)
			if vis == MemoryTagVisibilityShared {
				sharedSlugs = append(sharedSlugs, slug)
			}
		}
		if err := tagRows.Err(); err != nil {
			tagRows.Close()
			return err
		}
		tagRows.Close()

		tagsJSON := mustJSONOrEmptyArray(activeSlugs)
		bodyStr := ""
		if contentBody.Valid {
			bodyStr = contentBody.String
		}
		// Omit local_only tag slugs from search_tokens so external keyword scans never match private tags.
		searchTokens := FormatSearchTokens(c.Scope, c.Subject, bodyStr, sharedSlugs)
		clientMutID := fmt.Sprintf("tag-op:%s:%s", opID, memID)
		payloadHash := hashStringSHA256(clientMutID + "|" + tagsJSON)

		var revNum int64
		if err := tx.QueryRowContext(ctx, `
			INSERT INTO memory_revisions (
				memory_id, owner_id, schema_version, operation, base_revision, prior_revision,
				device_id, client_mutation_id, payload_sha256,
				record_type, scope, subject, claim_status, verification_state, data_class,
				allowed_purposes, permitted_routes, tags, pinned, content_type, content_body, content_json, artifact_refs,
				actor, source_device_id, source_type, source_id, imported,
				source_sent_at, source_timezone, event_at, valid_from, valid_to, due_at, completed_at,
				recorded_at, supersedes_id, correction_reason
			) VALUES ($1,$2,$3,'correct',$4,$5,'assistant-core',$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36)
			RETURNING server_revision`,
			c.MemoryID, c.OwnerID, c.SchemaVersion, c.CurrentRevision, c.CurrentRevision,
			clientMutID, payloadHash,
			string(c.RecordType), c.Scope, c.Subject, string(c.ClaimStatus), string(c.VerificationState), string(c.DataClass),
			rawPurposes, rawRoutes, tagsJSON, c.Pinned, c.ContentType, contentBody, contentJSON, rawArtifacts,
			c.Actor, c.SourceDeviceID, c.SourceType, c.SourceID, c.Imported,
			sourceSentAt, c.SourceTimezone, eventAt, validFrom, validTo, dueAt, completedAt,
			c.RecordedAt, c.SupersedesID, c.CorrectionReason,
		).Scan(&revNum); err != nil {
			return fmt.Errorf("insert tag-op revision for %s: %w", memID, err)
		}

		// Preserve original memory_claims.recorded_at so metadata-only tag edits never reset recency decay!
		if _, err := tx.ExecContext(ctx, `
			UPDATE memory_claims
			SET current_revision = $1, tags = $2, search_tokens = $3
			WHERE memory_id = $4`,
			revNum, tagsJSON, searchTokens, memID,
		); err != nil {
			return fmt.Errorf("update claim tags for %s: %w", memID, err)
		}

		if err := insertReceiptTx(ctx, tx, contracts.MemoryMutationReceipt{
			DeviceID:         "assistant-core",
			ClientMutationID: clientMutID,
			Status:           "committed",
			MemoryID:         memID,
			ServerRevision:   revNum,
			PayloadSHA256:    payloadHash,
			RecordedAt:       now,
		}); err != nil {
			return err
		}
		if err := insertOutboxTx(ctx, tx, contracts.DeviceOutboxEvent{
			EventID:         deterministicID("out", "assistant-core", clientMutID, "sync"),
			OwnerID:         ownerID,
			OriginKind:      contracts.OutboxOriginMemorySync,
			SourceLabel:     "memory_tag_op",
			RelatedMemoryID: memID,
			RelatedRevision: revNum,
			Payload:         mustJSON(map[string]any{"operation": "correct", "server_revision": revNum, "tag_op": opID}),
			CreatedAt:       now,
		}); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE user_snapshot_slots SET state='expired'
			WHERE owner_id=$1 AND snapshot_version IN (SELECT snapshot_version FROM user_snapshots WHERE owner_id=$1)
			AND slot_id IN (SELECT slot_id FROM user_snapshot_slot_sources WHERE owner_id=$1 AND memory_id=$2)`,
			ownerID, memID); err != nil && !isMissingTableErr(err) {
			return fmt.Errorf("invalidate snapshot slots for %s: %w", memID, err)
		}
	}
	return nil
}

// ListTags returns owner-scoped reusable tags with route-visible active claim counts.
// On external routes (!IsLocalModelRoute), only 'shared' tags are returned (and assistant/backfill
// shared tags with 0 route-visible claims are omitted to prevent private-claim existence leaks).
func (s *SQLLedger) ListTags(ctx context.Context, ownerID string, includeArchived bool, modelRoute string) ([]MemoryTag, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return nil, fmt.Errorf("%w: owner_id is required", ErrMemoryTagInvalid)
	}
	isLocal := strings.TrimSpace(modelRoute) == "" || IsLocalModelRoute(modelRoute)
	q := `SELECT tag_id, owner_id, slug, display_name, description, visibility, source, archived_at, created_at, updated_at
	      FROM memory_tags
	      WHERE owner_id = $1`
	if !includeArchived {
		q += ` AND archived_at IS NULL`
	}
	if !isLocal {
		q += ` AND visibility = 'shared'`
	}
	q += ` ORDER BY slug ASC`

	rows, err := s.db.QueryContext(ctx, q, owner)
	if err != nil {
		return nil, err
	}
	var tags []MemoryTag
	for rows.Next() {
		var t MemoryTag
		var arch sql.NullTime
		if err := rows.Scan(&t.TagID, &t.OwnerID, &t.Slug, &t.DisplayName, &t.Description, &t.Visibility, &t.Source, &arch, &t.CreatedAt, &t.UpdatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		if arch.Valid {
			ts := arch.Time.UTC()
			t.ArchivedAt = &ts
		}
		tags = append(tags, t)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	// Compute route-visible active claim counts per tag.
	claimRows, err := s.db.QueryContext(ctx, `
		SELECT mct.tag_id, mc.data_class, mc.permitted_routes
		FROM memory_claim_tags mct
		JOIN memory_claims mc ON mc.memory_id = mct.memory_id
		WHERE mc.owner_id = $1
		  AND mc.forgotten_at IS NULL
		  AND mc.claim_status NOT IN ('forgotten', 'superseded')`,
		owner,
	)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	for claimRows.Next() {
		var tagID, dc, rawRoutes string
		if err := claimRows.Scan(&tagID, &dc, &rawRoutes); err != nil {
			claimRows.Close()
			return nil, err
		}
		if !isLocal {
			var routes []string
			_ = json.Unmarshal([]byte(rawRoutes), &routes)
			if !contracts.RoutePermitsClaim(modelRoute, routes, contracts.DataClass(dc)) {
				continue
			}
		}
		counts[tagID]++
	}
	if err := claimRows.Err(); err != nil {
		claimRows.Close()
		return nil, err
	}
	claimRows.Close()

	out := make([]MemoryTag, 0, len(tags))
	for _, t := range tags {
		t.ClaimCount = counts[t.TagID]
		if !isLocal && t.ClaimCount == 0 && t.Source != MemoryTagSourceOwner {
			continue
		}
		out = append(out, t)
	}
	return out, nil
}

// CreateTag creates a new reusable owner tag in memory_tags under ledger serialization.
func (s *SQLLedger) CreateTag(ctx context.Context, ownerID string, req MemoryTagCreateRequest, maxActive int) (MemoryTag, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return MemoryTag{}, fmt.Errorf("%w: owner_id is required", ErrMemoryTagInvalid)
	}
	slug, err := ValidateMemoryTagSlug(req.Slug)
	if err != nil {
		return MemoryTag{}, err
	}
	vis, err := normalizeTagVisibility(req.Visibility)
	if err != nil {
		return MemoryTag{}, err
	}
	disp, err := normalizeSafeTagText(req.DisplayName, 64)
	if err != nil {
		return MemoryTag{}, err
	}
	desc, err := normalizeSafeTagText(req.Description, 200)
	if err != nil {
		return MemoryTag{}, err
	}
	if maxActive <= 0 {
		maxActive = DefaultMaxActiveMemoryTags
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return MemoryTag{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockLedgerMetaTx(ctx, tx); err != nil {
		return MemoryTag{}, err
	}

	var existingID string
	if err := tx.QueryRowContext(ctx, `SELECT tag_id FROM memory_tags WHERE owner_id = $1 AND slug = $2`, owner, slug).Scan(&existingID); err == nil {
		return MemoryTag{}, fmt.Errorf("%w: tag %q already exists", ErrMemoryTagConflict, slug)
	}
	var activeCount int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_tags WHERE owner_id = $1 AND archived_at IS NULL`, owner).Scan(&activeCount); err != nil {
		return MemoryTag{}, err
	}
	if activeCount >= maxActive {
		return MemoryTag{}, fmt.Errorf("%w (%d/%d)", ErrMemoryTagCapHit, activeCount, maxActive)
	}

	now := time.Now().UTC()
	tag := MemoryTag{
		TagID:       newMemoryTagID(),
		OwnerID:     owner,
		Slug:        slug,
		DisplayName: disp,
		Description: desc,
		Visibility:  vis,
		Source:      MemoryTagSourceOwner,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO memory_tags (tag_id, owner_id, slug, display_name, description, visibility, source, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8)`,
		tag.TagID, tag.OwnerID, tag.Slug, tag.DisplayName, tag.Description, tag.Visibility, tag.Source, now,
	); err != nil {
		return MemoryTag{}, err
	}
	if err := tx.Commit(); err != nil {
		return MemoryTag{}, err
	}
	return tag, nil
}

// UpdateTag edits display_name/description/visibility, renames slug, or archives/unarchives a tag,
// atomically recomputing materialized claim tags and bumping claim revisions under ledger lock.
func (s *SQLLedger) UpdateTag(ctx context.Context, ownerID, tagID string, req MemoryTagUpdateRequest) (MemoryTag, error) {
	owner := strings.TrimSpace(ownerID)
	tid := strings.TrimSpace(tagID)
	if owner == "" || tid == "" {
		return MemoryTag{}, fmt.Errorf("%w: owner_id and tag_id are required", ErrMemoryTagInvalid)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return MemoryTag{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockLedgerMetaTx(ctx, tx); err != nil {
		return MemoryTag{}, err
	}

	var cur MemoryTag
	var arch sql.NullTime
	err = tx.QueryRowContext(ctx, `
		SELECT tag_id, owner_id, slug, display_name, description, visibility, source, archived_at, created_at, updated_at
		FROM memory_tags
		WHERE tag_id = $1 AND owner_id = $2`,
		tid, owner,
	).Scan(&cur.TagID, &cur.OwnerID, &cur.Slug, &cur.DisplayName, &cur.Description, &cur.Visibility, &cur.Source, &arch, &cur.CreatedAt, &cur.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return MemoryTag{}, ErrMemoryTagNotFound
	}
	if err != nil {
		return MemoryTag{}, err
	}
	if arch.Valid {
		ts := arch.Time.UTC()
		cur.ArchivedAt = &ts
	}

	needsClaimSync := false
	now := time.Now().UTC()
	if req.Slug != nil {
		newSlug, serr := ValidateMemoryTagSlug(*req.Slug)
		if serr != nil {
			return MemoryTag{}, serr
		}
		if newSlug != cur.Slug {
			var dup string
			if qerr := tx.QueryRowContext(ctx, `SELECT tag_id FROM memory_tags WHERE owner_id = $1 AND slug = $2 AND tag_id <> $3`, owner, newSlug, tid).Scan(&dup); qerr == nil {
				return MemoryTag{}, fmt.Errorf("%w: slug %q already in use", ErrMemoryTagConflict, newSlug)
			}
			cur.Slug = newSlug
			needsClaimSync = true
		}
	}
	if req.DisplayName != nil {
		disp, derr := normalizeSafeTagText(*req.DisplayName, 64)
		if derr != nil {
			return MemoryTag{}, derr
		}
		cur.DisplayName = disp
	}
	if req.Description != nil {
		desc, derr := normalizeSafeTagText(*req.Description, 200)
		if derr != nil {
			return MemoryTag{}, derr
		}
		cur.Description = desc
	}
	if req.Visibility != nil {
		vis, verr := normalizeTagVisibility(*req.Visibility)
		if verr != nil {
			return MemoryTag{}, verr
		}
		if vis != cur.Visibility {
			cur.Visibility = vis
			needsClaimSync = true
		}
	}
	if req.Archived != nil {
		if *req.Archived && cur.ArchivedAt == nil {
			ts := now
			cur.ArchivedAt = &ts
			needsClaimSync = true
		} else if !*req.Archived && cur.ArchivedAt != nil {
			// Enforce per-owner active-tag cap on unarchive under the ledger lock.
			maxActive := s.effectiveMaxActiveTags()
			var activeCount int
			if cerr := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_tags WHERE owner_id = $1 AND archived_at IS NULL`, owner).Scan(&activeCount); cerr != nil {
				return MemoryTag{}, cerr
			}
			if activeCount >= maxActive {
				return MemoryTag{}, fmt.Errorf("%w: active tag limit (%d) reached", ErrMemoryTagCapHit, maxActive)
			}
			cur.ArchivedAt = nil
			needsClaimSync = true
		}
	}
	cur.UpdatedAt = now
	if _, err := tx.ExecContext(ctx, `
		UPDATE memory_tags
		SET slug = $1, display_name = $2, description = $3, visibility = $4, archived_at = $5, updated_at = $6
		WHERE tag_id = $7 AND owner_id = $8`,
		cur.Slug, cur.DisplayName, cur.Description, cur.Visibility, cur.ArchivedAt, now, tid, owner,
	); err != nil {
		return MemoryTag{}, err
	}

	if needsClaimSync {
		affected, err := listLinkedMemoryIDsTx(ctx, tx, tid)
		if err != nil {
			return MemoryTag{}, err
		}
		opID := fmt.Sprintf("upd-%s-%d", tid, now.UnixNano())
		if err := s.recomputeClaimsForTagOpTx(ctx, tx, owner, opID, affected, now); err != nil {
			return MemoryTag{}, err
		}
		cur.ClaimCount = len(affected)
	}
	if err := tx.Commit(); err != nil {
		return MemoryTag{}, err
	}
	return cur, nil
}

// MergeTag merges sourceTagID into targetTagID atomically under ledger lock, repointing M-M links,
// removing sourceTagID, and bumping affected claim revisions while preserving recorded_at.
func (s *SQLLedger) MergeTag(ctx context.Context, ownerID, sourceTagID, targetTagID string) (MemoryTag, error) {
	owner := strings.TrimSpace(ownerID)
	srcID := strings.TrimSpace(sourceTagID)
	dstID := strings.TrimSpace(targetTagID)
	if owner == "" || srcID == "" || dstID == "" || srcID == dstID {
		return MemoryTag{}, fmt.Errorf("%w: distinct source and target tag IDs are required", ErrMemoryTagInvalid)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return MemoryTag{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockLedgerMetaTx(ctx, tx); err != nil {
		return MemoryTag{}, err
	}

	var srcOwner string
	if err := tx.QueryRowContext(ctx, `SELECT owner_id FROM memory_tags WHERE tag_id = $1`, srcID).Scan(&srcOwner); errors.Is(err, sql.ErrNoRows) || (err == nil && srcOwner != owner) {
		return MemoryTag{}, ErrMemoryTagNotFound
	} else if err != nil {
		return MemoryTag{}, err
	}
	var dst MemoryTag
	var dstArch sql.NullTime
	if err := tx.QueryRowContext(ctx, `
		SELECT tag_id, owner_id, slug, display_name, description, visibility, source, archived_at, created_at, updated_at
		FROM memory_tags WHERE tag_id = $1 AND owner_id = $2`,
		dstID, owner,
	).Scan(&dst.TagID, &dst.OwnerID, &dst.Slug, &dst.DisplayName, &dst.Description, &dst.Visibility, &dst.Source, &dstArch, &dst.CreatedAt, &dst.UpdatedAt); errors.Is(err, sql.ErrNoRows) {
		return MemoryTag{}, ErrMemoryTagNotFound
	} else if err != nil {
		return MemoryTag{}, err
	}
	if dstArch.Valid {
		ts := dstArch.Time.UTC()
		dst.ArchivedAt = &ts
	}

	affected, err := listLinkedMemoryIDsTx(ctx, tx, srcID)
	if err != nil {
		return MemoryTag{}, err
	}
	now := time.Now().UTC()
	for _, memID := range affected {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO memory_claim_tags (memory_id, tag_id, assigned_by, created_at)
			VALUES ($1, $2, 'owner', $3)
			ON CONFLICT (memory_id, tag_id) DO NOTHING`,
			memID, dstID, now,
		); err != nil {
			return MemoryTag{}, err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM memory_claim_tags WHERE tag_id = $1`, srcID); err != nil {
		return MemoryTag{}, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM memory_tags WHERE tag_id = $1 AND owner_id = $2`, srcID, owner); err != nil {
		return MemoryTag{}, err
	}
	opID := fmt.Sprintf("merge-%s-%s-%d", srcID, dstID, now.UnixNano())
	if err := s.recomputeClaimsForTagOpTx(ctx, tx, owner, opID, affected, now); err != nil {
		return MemoryTag{}, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_claim_tags WHERE tag_id = $1`, dstID).Scan(&dst.ClaimCount); err != nil {
		return MemoryTag{}, err
	}
	if err := tx.Commit(); err != nil {
		return MemoryTag{}, err
	}
	return dst, nil
}

// DeleteTag permanently deletes a tag and cleans all M-M links + materialized JSON + claim revisions.
func (s *SQLLedger) DeleteTag(ctx context.Context, ownerID, tagID string) error {
	owner := strings.TrimSpace(ownerID)
	tid := strings.TrimSpace(tagID)
	if owner == "" || tid == "" {
		return fmt.Errorf("%w: owner_id and tag_id are required", ErrMemoryTagInvalid)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockLedgerMetaTx(ctx, tx); err != nil {
		return err
	}
	var curOwner string
	if err := tx.QueryRowContext(ctx, `SELECT owner_id FROM memory_tags WHERE tag_id = $1`, tid).Scan(&curOwner); errors.Is(err, sql.ErrNoRows) || (err == nil && curOwner != owner) {
		return ErrMemoryTagNotFound
	} else if err != nil {
		return err
	}
	affected, err := listLinkedMemoryIDsTx(ctx, tx, tid)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM memory_claim_tags WHERE tag_id = $1`, tid); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM memory_tags WHERE tag_id = $1 AND owner_id = $2`, tid, owner); err != nil {
		return err
	}
	now := time.Now().UTC()
	opID := fmt.Sprintf("del-%s-%d", tid, now.UnixNano())
	if err := s.recomputeClaimsForTagOpTx(ctx, tx, owner, opID, affected, now); err != nil {
		return err
	}
	return tx.Commit()
}

// ApplyAssistantTagOps applies bounded metadata-only tag additions/removals proposed by Lane 1,
// enforcing ownership, active verified status, route/purpose policy, expected_revision, and
// per-owner max_active_tags cap inside the serialized ledger transaction.
func (s *SQLLedger) ApplyAssistantTagOps(
	ctx context.Context,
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

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockLedgerMetaTx(ctx, tx); err != nil {
		return 0, err
	}

	now := time.Now().UTC()
	applied := 0
	var affected []string
	for _, op := range ops {
		memID := strings.TrimSpace(op.MemoryID)
		if memID == "" {
			continue
		}
		var (
			cOwner      string
			curRev      int64
			claimStatus string
			verifyState string
			dataClass   string
			rawPurposes string
			rawRoutes   string
			forgottenAt sql.NullTime
		)
		err := tx.QueryRowContext(ctx, `
			SELECT owner_id, current_revision, claim_status, verification_state, data_class,
			       allowed_purposes, permitted_routes, forgotten_at
			FROM memory_claims
			WHERE memory_id = $1`,
			memID,
		).Scan(&cOwner, &curRev, &claimStatus, &verifyState, &dataClass, &rawPurposes, &rawRoutes, &forgottenAt)
		if err != nil || cOwner != owner || forgottenAt.Valid {
			continue
		}
		if contracts.ClaimStatus(claimStatus) == contracts.ClaimForgotten || contracts.ClaimStatus(claimStatus) == contracts.ClaimSuperseded {
			continue
		}
		if contracts.VerificationState(verifyState) == contracts.VerifyUnverified {
			continue
		}
		if op.ExpectedRevision > 0 && op.ExpectedRevision != curRev {
			continue
		}
		var purposes, routes []string
		_ = json.Unmarshal([]byte(rawPurposes), &purposes)
		_ = json.Unmarshal([]byte(rawRoutes), &routes)
		if !contracts.PurposePermitted("assistant_context", purposes) {
			continue
		}
		if !contracts.RoutePermitsClaim(turnRoute, routes, contracts.DataClass(dataClass)) {
			continue
		}

		changed := false
		isLocalTurn := IsLocalModelRoute(turnRoute)
		// Remove tags (bounded; enforce route visibility and non-archived status inside transaction).
		remTags := op.RemoveTags
		if len(remTags) > MaxTagsPerAssistantOp {
			remTags = remTags[:MaxTagsPerAssistantOp]
		}
		for _, rawSlug := range remTags {
			slug, serr := ValidateMemoryTagSlug(rawSlug)
			if serr != nil {
				continue
			}
			var tagID, tagVis string
			var archivedAt sql.NullTime
			if qerr := tx.QueryRowContext(ctx, `SELECT tag_id, visibility, archived_at FROM memory_tags WHERE owner_id = $1 AND slug = $2`, owner, slug).Scan(&tagID, &tagVis, &archivedAt); qerr != nil {
				continue
			}
			if archivedAt.Valid {
				continue
			}
			if !isLocalTurn && tagVis != MemoryTagVisibilityShared {
				continue
			}
			res, derr := tx.ExecContext(ctx, `DELETE FROM memory_claim_tags WHERE memory_id = $1 AND tag_id = $2`, memID, tagID)
			if derr == nil {
				if n, _ := res.RowsAffected(); n > 0 {
					changed = true
				}
			}
		}

		// Add tags (bounded, reuse-first, skip archived, enforce route visibility + maxActive cap under lock).
		addTags := op.AddTags
		if len(addTags) > MaxTagsPerAssistantOp {
			addTags = addTags[:MaxTagsPerAssistantOp]
		}
		defaultVis := inferDefaultTagVisibility(contracts.DataClass(dataClass), routes)
		for _, rawSlug := range addTags {
			slug, serr := ValidateMemoryTagSlug(rawSlug)
			if serr != nil {
				continue
			}
			var tagID, tagVis string
			var archivedAt sql.NullTime
			qerr := tx.QueryRowContext(ctx, `SELECT tag_id, visibility, archived_at FROM memory_tags WHERE owner_id = $1 AND slug = $2`, owner, slug).Scan(&tagID, &tagVis, &archivedAt)
			if errors.Is(qerr, sql.ErrNoRows) {
				if !isLocalTurn && defaultVis != MemoryTagVisibilityShared {
					continue
				}
				var activeCount int
				if cerr := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_tags WHERE owner_id = $1 AND archived_at IS NULL`, owner).Scan(&activeCount); cerr != nil || activeCount >= maxActive {
					continue
				}
				tagID = newMemoryTagID()
				if _, ierr := tx.ExecContext(ctx, `
					INSERT INTO memory_tags (tag_id, owner_id, slug, display_name, description, visibility, source, created_at, updated_at)
					VALUES ($1,$2,$3,'','',$4,$5,$6,$6)`,
					tagID, owner, slug, defaultVis, MemoryTagSourceAssistant, now,
				); ierr != nil {
					continue
				}
			} else if qerr != nil || archivedAt.Valid {
				continue
			} else if !isLocalTurn && tagVis != MemoryTagVisibilityShared {
				continue
			}
			res, ierr := tx.ExecContext(ctx, `
				INSERT INTO memory_claim_tags (memory_id, tag_id, assigned_by, created_at)
				VALUES ($1,$2,$3,$4)
				ON CONFLICT (memory_id, tag_id) DO NOTHING`,
				memID, tagID, MemoryTagSourceAssistant, now,
			)
			if ierr == nil {
				if n, _ := res.RowsAffected(); n > 0 {
					changed = true
				}
			}
		}

		if changed {
			applied++
			affected = append(affected, memID)
		}
	}
	if len(affected) > 0 {
		opID := fmt.Sprintf("auto-%s-%d", sanitizeOpFragment(signalEventID), now.UnixNano())
		if err := s.recomputeClaimsForTagOpTx(ctx, tx, owner, opID, affected, now); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return applied, nil
}

func listLinkedMemoryIDsTx(ctx context.Context, tx *sql.Tx, tagID string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT memory_id FROM memory_claim_tags WHERE tag_id = $1 ORDER BY memory_id ASC`, tagID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func hashStringSHA256(s string) string {
	return deterministicID("sha", s)
}

func sanitizeOpFragment(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 24 {
		s = s[:24]
	}
	if s == "" {
		return "turn"
	}
	return s
}

// filterTagsForExternalRoute filters a claim's materialized tag slugs on external routes
// so local_only tags attached to a shared claim never leak out of Retrieve.
func filterTagsForExternalRoute(tags []string, localOnlySlugs map[string]bool) []string {
	if len(tags) == 0 || len(localOnlySlugs) == 0 {
		return tags
	}
	out := make([]string, 0, len(tags))
	for _, t := range tags {
		if localOnlySlugs[strings.ToLower(strings.TrimSpace(t))] {
			continue
		}
		out = append(out, t)
	}
	return out
}

// filterTagsAllowlist keeps only tags positively authorized in allowed (fail-closed projection).
func filterTagsAllowlist(tags []string, allowed map[string]bool) []string {
	if len(tags) == 0 {
		return tags
	}
	if len(allowed) == 0 {
		return nil
	}
	out := make([]string, 0, len(tags))
	for _, t := range tags {
		if allowed[strings.ToLower(strings.TrimSpace(t))] {
			out = append(out, t)
		}
	}
	return out
}

// FormatTagVocabularyPrompt builds a compact reuse-first tag list (up to maxTags) for Lane 1 / Dreaming prompts.
func FormatTagVocabularyPrompt(tags []MemoryTag, maxTags int) string {
	if len(tags) == 0 {
		return ""
	}
	if maxTags <= 0 {
		maxTags = 40
	}
	sorted := append([]MemoryTag(nil), tags...)
	slices.SortFunc(sorted, func(a, b MemoryTag) int {
		if a.ClaimCount != b.ClaimCount {
			if a.ClaimCount > b.ClaimCount {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Slug, b.Slug)
	})
	if len(sorted) > maxTags {
		sorted = sorted[:maxTags]
	}
	var b strings.Builder
	b.WriteString("REUSABLE MEMORY TAGS (reuse existing slugs first; invent a new normalized tag only if none fits, max 5 tags):\n")
	for i, t := range sorted {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%s (%d)", t.Slug, t.ClaimCount)
		if t.Description != "" {
			fmt.Fprintf(&b, " [%s]", historyTextLimit(t.Description, 48))
		}
	}
	return b.String()
}
