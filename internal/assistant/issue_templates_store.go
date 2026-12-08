package assistant

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	MaxIssueTemplateNameRunes   = 80
	MaxIssueTemplateDescRunes   = 240
	MaxIssueTemplatePrefixRunes = 80
	MaxIssueTemplateBodyBytes   = 16384
	MaxIssueTemplateLabels      = 10
	MaxIssueTemplateLabelRunes  = 50
)

var (
	ErrIssueTemplateNotFound = errors.New("assistant: issue template not found")
	ErrIssueTemplateConflict = errors.New("assistant: issue template already exists for repo scope and slug")
	ErrIssueTemplateInvalid  = errors.New("assistant: invalid issue template")

	safeIssueTemplateIDRe   = regexp.MustCompile(`^igt_[0-9a-f]{16}$`)
	safeIssueTemplateSlugRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,47}$`)
	issueTemplateRepoRe     = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)
)

// IssueTemplate represents a Cockpit-editable GitHub issue template.
type IssueTemplate struct {
	ID            string    `json:"id"`
	OwnerID       string    `json:"owner_id"`
	Slug          string    `json:"slug"`
	Name          string    `json:"name"`
	Description   string    `json:"description"`
	RepoScope     string    `json:"repo_scope"`
	TitlePrefix   string    `json:"title_prefix"`
	DefaultLabels []string  `json:"default_labels"`
	BodyTemplate  string    `json:"body_template"`
	Enabled       bool      `json:"enabled"`
	SortOrder     int       `json:"sort_order"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// IssueTemplateInput carries validated fields for creating or updating an IssueTemplate.
type IssueTemplateInput struct {
	Slug          string   `json:"slug"`
	Name          string   `json:"name"`
	Description   string   `json:"description"`
	RepoScope     string   `json:"repo_scope"`
	TitlePrefix   string   `json:"title_prefix"`
	DefaultLabels []string `json:"default_labels"`
	BodyTemplate  string   `json:"body_template"`
	Enabled       bool     `json:"enabled"`
	SortOrder     int      `json:"sort_order"`
}

// IssueTemplateListFilter optionally narrows List results.
type IssueTemplateListFilter struct {
	Repo    string
	Enabled *bool
}

// IssueTemplateStore manages per-owner GitHub issue templates with PostgreSQL/SQLite parity.
type IssueTemplateStore struct {
	db      *sql.DB
	nowFn   func() time.Time
	mu      sync.RWMutex
	memMeta map[string]bool
	memRows map[string]IssueTemplate
}

// NewIssueTemplateStore constructs an IssueTemplateStore backed by db (or in-memory if db == nil).
func NewIssueTemplateStore(db *sql.DB) *IssueTemplateStore {
	return &IssueTemplateStore{
		db:      db,
		nowFn:   func() time.Time { return time.Now().UTC() },
		memMeta: make(map[string]bool),
		memRows: make(map[string]IssueTemplate),
	}
}

func (s *IssueTemplateStore) now() time.Time {
	s.mu.RLock()
	fn := s.nowFn
	s.mu.RUnlock()
	if fn == nil {
		return time.Now().UTC()
	}
	return fn().UTC()
}

func newIssueTemplateID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "igt_" + hex.EncodeToString(b[:]), nil
}

// ValidateIssueTemplateSlug normalizes and validates a template slug.
func ValidateIssueTemplateSlug(raw string) (string, error) {
	slug := strings.ToLower(strings.TrimSpace(raw))
	if !safeIssueTemplateSlugRe.MatchString(slug) {
		return "", fmt.Errorf("%w: slug must match ^[a-z0-9][a-z0-9_-]{0,47}$", ErrIssueTemplateInvalid)
	}
	return slug, nil
}

// NormalizeIssueTemplateLabels trims, deduplicates case-insensitively, and enforces count/length bounds.
func NormalizeIssueTemplateLabels(raw []string) ([]string, error) {
	out := make([]string, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, item := range raw {
		label := strings.TrimSpace(item)
		if label == "" {
			continue
		}
		if utf8.RuneCountInString(label) > MaxIssueTemplateLabelRunes {
			return nil, fmt.Errorf("%w: label exceeds %d runes", ErrIssueTemplateInvalid, MaxIssueTemplateLabelRunes)
		}
		key := strings.ToLower(label)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, label)
		if len(out) > MaxIssueTemplateLabels {
			return nil, fmt.Errorf("%w: at most %d default_labels are allowed", ErrIssueTemplateInvalid, MaxIssueTemplateLabels)
		}
	}
	return out, nil
}

func normalizeIssueTemplateInput(in IssueTemplateInput) (IssueTemplateInput, error) {
	slug, err := ValidateIssueTemplateSlug(in.Slug)
	if err != nil {
		return IssueTemplateInput{}, err
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return IssueTemplateInput{}, fmt.Errorf("%w: name is required", ErrIssueTemplateInvalid)
	}
	if utf8.RuneCountInString(name) > MaxIssueTemplateNameRunes {
		return IssueTemplateInput{}, fmt.Errorf("%w: name exceeds %d runes", ErrIssueTemplateInvalid, MaxIssueTemplateNameRunes)
	}
	desc := strings.TrimSpace(in.Description)
	if utf8.RuneCountInString(desc) > MaxIssueTemplateDescRunes {
		return IssueTemplateInput{}, fmt.Errorf("%w: description exceeds %d runes", ErrIssueTemplateInvalid, MaxIssueTemplateDescRunes)
	}
	scope := strings.ToLower(strings.TrimSpace(in.RepoScope))
	if scope != "" {
		if strings.Contains(scope, "..") || !issueTemplateRepoRe.MatchString(scope) {
			return IssueTemplateInput{}, fmt.Errorf("%w: repo_scope must be empty or owner/repo", ErrIssueTemplateInvalid)
		}
	}
	prefix := in.TitlePrefix
	if strings.TrimSpace(prefix) == "" {
		prefix = ""
	}
	if utf8.RuneCountInString(prefix) > MaxIssueTemplatePrefixRunes {
		return IssueTemplateInput{}, fmt.Errorf("%w: title_prefix exceeds %d runes", ErrIssueTemplateInvalid, MaxIssueTemplatePrefixRunes)
	}
	labels, err := NormalizeIssueTemplateLabels(in.DefaultLabels)
	if err != nil {
		return IssueTemplateInput{}, err
	}
	if len(in.BodyTemplate) > MaxIssueTemplateBodyBytes {
		return IssueTemplateInput{}, fmt.Errorf("%w: body_template exceeds %d bytes", ErrIssueTemplateInvalid, MaxIssueTemplateBodyBytes)
	}
	return IssueTemplateInput{
		Slug:          slug,
		Name:          name,
		Description:   desc,
		RepoScope:     scope,
		TitlePrefix:   prefix,
		DefaultLabels: labels,
		BodyTemplate:  in.BodyTemplate,
		Enabled:       in.Enabled,
		SortOrder:     in.SortOrder,
	}, nil
}

func defaultBuiltInIssueTemplates() []IssueTemplateInput {
	return []IssueTemplateInput{
		{
			Slug:          "automation-task",
			Name:          "Automation Task",
			Description:   "Structured specification for an autonomous coding worker issue-to-PR run",
			RepoScope:     "",
			TitlePrefix:   "feat(<area>): ",
			DefaultLabels: []string{"enhancement"},
			BodyTemplate: strings.TrimSpace(`## Goal
<Single-sentence objective>

## Target Files / Packages
- <path/or/package>

## Explicit Requirements
- <requirement>

## Verification Commands
- <command>

## Out-of-Scope Boundaries
- <boundary>`),
			Enabled:   true,
			SortOrder: 10,
		},
		{
			Slug:          "bug-report",
			Name:          "Bug Report",
			Description:   "Report a reproducible defect, crash, regression, or unexpected behavior",
			RepoScope:     "",
			TitlePrefix:   "fix(<area>): ",
			DefaultLabels: []string{"bug"},
			BodyTemplate: strings.TrimSpace(`## Bug Description
<Concise description of what went wrong>

## Steps to Reproduce
1. <step>

## Expected vs Actual Behavior
- Expected: <expected>
- Actual: <actual>

## Environment / Scope
- <component or version>`),
			Enabled:   true,
			SortOrder: 20,
		},
		{
			Slug:          "feature-request",
			Name:          "Feature Request",
			Description:   "Propose a new capability, API improvement, or UX enhancement",
			RepoScope:     "",
			TitlePrefix:   "feat(<area>): ",
			DefaultLabels: []string{"enhancement"},
			BodyTemplate: strings.TrimSpace(`## Problem Statement
<What problem does this solve?>

## Proposed Solution / Behavior
<How it should work>

## Acceptance Criteria & Test Expectations
- <criterion>`),
			Enabled:   true,
			SortOrder: 30,
		},
	}
}

// EnsureDefaultsSeeded seeds the built-in global templates once per owner if not yet seeded.
func (s *IssueTemplateStore) EnsureDefaultsSeeded(ctx context.Context, ownerID string) error {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return fmt.Errorf("%w: owner_id is required", ErrIssueTemplateInvalid)
	}
	now := s.now()
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.memMeta[owner] {
			return nil
		}
		if err := s.seedDefaultsMemoryLocked(owner, now, false); err != nil {
			return err
		}
		s.memMeta[owner] = true
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var seeded bool
	err = tx.QueryRowContext(ctx, `SELECT defaults_seeded FROM github_issue_template_meta WHERE owner_id = $1`, owner).Scan(&seeded)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && seeded {
		return tx.Commit()
	}

	for _, tpl := range defaultBuiltInIssueTemplates() {
		if err := s.insertSeedTx(ctx, tx, owner, tpl, now, false); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO github_issue_template_meta (owner_id, defaults_seeded, updated_at)
		VALUES ($1, TRUE, $2)
		ON CONFLICT (owner_id) DO UPDATE SET
			defaults_seeded = TRUE,
			updated_at = excluded.updated_at`,
		owner, now,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// ResetDefaults upserts the built-in global templates for ownerID while preserving custom templates.
func (s *IssueTemplateStore) ResetDefaults(ctx context.Context, ownerID string) (int, []IssueTemplate, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return 0, nil, fmt.Errorf("%w: owner_id is required", ErrIssueTemplateInvalid)
	}
	now := s.now()
	defaults := defaultBuiltInIssueTemplates()

	if s.db == nil {
		s.mu.Lock()
		if err := s.seedDefaultsMemoryLocked(owner, now, true); err != nil {
			s.mu.Unlock()
			return 0, nil, err
		}
		s.memMeta[owner] = true
		s.mu.Unlock()
		items, _, err := s.List(ctx, owner, IssueTemplateListFilter{})
		return len(defaults), items, err
	}

	s.mu.Lock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.mu.Unlock()
		return 0, nil, err
	}
	defer tx.Rollback()

	for _, tpl := range defaults {
		if err := s.insertSeedTx(ctx, tx, owner, tpl, now, true); err != nil {
			s.mu.Unlock()
			return 0, nil, err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO github_issue_template_meta (owner_id, defaults_seeded, updated_at)
		VALUES ($1, TRUE, $2)
		ON CONFLICT (owner_id) DO UPDATE SET
			defaults_seeded = TRUE,
			updated_at = excluded.updated_at`,
		owner, now,
	); err != nil {
		s.mu.Unlock()
		return 0, nil, err
	}
	if err := tx.Commit(); err != nil {
		s.mu.Unlock()
		return 0, nil, err
	}
	s.mu.Unlock()

	items, _, err := s.List(ctx, owner, IssueTemplateListFilter{})
	return len(defaults), items, err
}

func (s *IssueTemplateStore) seedDefaultsMemoryLocked(owner string, now time.Time, overwrite bool) error {
	for _, tpl := range defaultBuiltInIssueTemplates() {
		norm, err := normalizeIssueTemplateInput(tpl)
		if err != nil {
			return err
		}
		var existingID string
		for id, row := range s.memRows {
			if row.OwnerID == owner && row.RepoScope == norm.RepoScope && row.Slug == norm.Slug {
				existingID = id
				break
			}
		}
		if existingID != "" && !overwrite {
			continue
		}
		id := existingID
		created := now
		if id == "" {
			id, err = newIssueTemplateID()
			if err != nil {
				return err
			}
		} else {
			created = s.memRows[id].CreatedAt
		}
		s.memRows[id] = IssueTemplate{
			ID:            id,
			OwnerID:       owner,
			Slug:          norm.Slug,
			Name:          norm.Name,
			Description:   norm.Description,
			RepoScope:     norm.RepoScope,
			TitlePrefix:   norm.TitlePrefix,
			DefaultLabels: append([]string(nil), norm.DefaultLabels...),
			BodyTemplate:  norm.BodyTemplate,
			Enabled:       norm.Enabled,
			SortOrder:     norm.SortOrder,
			CreatedAt:     created,
			UpdatedAt:     now,
		}
	}
	return nil
}

func (s *IssueTemplateStore) insertSeedTx(ctx context.Context, tx *sql.Tx, owner string, tpl IssueTemplateInput, now time.Time, overwrite bool) error {
	norm, err := normalizeIssueTemplateInput(tpl)
	if err != nil {
		return err
	}
	labelsJSON, err := json.Marshal(nonNilStrings(norm.DefaultLabels))
	if err != nil {
		return err
	}
	id, err := newIssueTemplateID()
	if err != nil {
		return err
	}
	conflictClause := `ON CONFLICT (owner_id, repo_scope, slug) DO NOTHING`
	if overwrite {
		conflictClause = `ON CONFLICT (owner_id, repo_scope, slug) DO UPDATE SET
			name = excluded.name,
			description = excluded.description,
			title_prefix = excluded.title_prefix,
			default_labels = excluded.default_labels,
			body_template = excluded.body_template,
			enabled = excluded.enabled,
			sort_order = excluded.sort_order,
			updated_at = excluded.updated_at`
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO github_issue_templates (
			id, owner_id, slug, name, description, repo_scope, title_prefix,
			default_labels, body_template, enabled, sort_order, created_at, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) `+conflictClause,
		id, owner, norm.Slug, norm.Name, norm.Description, norm.RepoScope, norm.TitlePrefix,
		string(labelsJSON), norm.BodyTemplate, norm.Enabled, norm.SortOrder, now, now,
	)
	return err
}

// List ensures one-time default seeding and returns templates matching filter along with defaults_seeded state.
func (s *IssueTemplateStore) List(ctx context.Context, ownerID string, f IssueTemplateListFilter) ([]IssueTemplate, bool, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return nil, false, fmt.Errorf("%w: owner_id is required", ErrIssueTemplateInvalid)
	}
	if err := s.EnsureDefaultsSeeded(ctx, owner); err != nil {
		return nil, false, err
	}
	wantRepo := strings.ToLower(strings.TrimSpace(f.Repo))

	var all []IssueTemplate
	var seeded bool
	if s.db == nil {
		s.mu.RLock()
		seeded = s.memMeta[owner]
		for _, row := range s.memRows {
			if row.OwnerID == owner {
				all = append(all, cloneIssueTemplate(row))
			}
		}
		s.mu.RUnlock()
	} else {
		_ = s.db.QueryRowContext(ctx, `SELECT defaults_seeded FROM github_issue_template_meta WHERE owner_id = $1`, owner).Scan(&seeded)
		rows, err := s.db.QueryContext(ctx, `
			SELECT id, owner_id, slug, name, description, repo_scope, title_prefix,
			       default_labels, body_template, enabled, sort_order, created_at, updated_at
			FROM github_issue_templates
			WHERE owner_id = $1`,
			owner,
		)
		if err != nil {
			return nil, false, err
		}
		defer rows.Close()
		for rows.Next() {
			tpl, err := scanIssueTemplate(rows)
			if err != nil {
				return nil, false, err
			}
			all = append(all, tpl)
		}
		if err := rows.Err(); err != nil {
			return nil, false, err
		}
	}

	out := make([]IssueTemplate, 0, len(all))
	for _, tpl := range all {
		if wantRepo != "" && tpl.RepoScope != "" && tpl.RepoScope != wantRepo {
			continue
		}
		if f.Enabled != nil && tpl.Enabled != *f.Enabled {
			continue
		}
		out = append(out, tpl)
	}
	sortIssueTemplates(out)
	return out, seeded, nil
}

// ListEffectiveForRepo returns enabled templates for repo where repo-scoped templates shadow global ones with the same slug.
// When repo is empty, only global templates (repo_scope == "") are returned so repo-scoped templates never leak across repos.
func (s *IssueTemplateStore) ListEffectiveForRepo(ctx context.Context, ownerID, repo string) ([]IssueTemplate, error) {
	enabled := true
	items, _, err := s.List(ctx, ownerID, IssueTemplateListFilter{
		Repo:    repo,
		Enabled: &enabled,
	})
	if err != nil {
		return nil, err
	}
	wantRepo := strings.ToLower(strings.TrimSpace(repo))
	bySlug := make(map[string]IssueTemplate, len(items))
	for _, tpl := range items {
		if wantRepo == "" && tpl.RepoScope != "" {
			continue
		}
		existing, ok := bySlug[tpl.Slug]
		if !ok {
			bySlug[tpl.Slug] = tpl
			continue
		}
		if wantRepo != "" && tpl.RepoScope == wantRepo && existing.RepoScope == "" {
			bySlug[tpl.Slug] = tpl
		}
	}
	out := make([]IssueTemplate, 0, len(bySlug))
	for _, tpl := range bySlug {
		out = append(out, tpl)
	}
	sortIssueTemplates(out)
	return out, nil
}

// Get fetches a single template by owner_id and id.
func (s *IssueTemplateStore) Get(ctx context.Context, ownerID, id string) (IssueTemplate, error) {
	owner := strings.TrimSpace(ownerID)
	tid := strings.TrimSpace(id)
	if owner == "" || !safeIssueTemplateIDRe.MatchString(tid) {
		return IssueTemplate{}, ErrIssueTemplateNotFound
	}
	if s.db == nil {
		s.mu.RLock()
		row, ok := s.memRows[tid]
		s.mu.RUnlock()
		if !ok || row.OwnerID != owner {
			return IssueTemplate{}, ErrIssueTemplateNotFound
		}
		return cloneIssueTemplate(row), nil
	}
	row := s.db.QueryRowContext(ctx, `
		SELECT id, owner_id, slug, name, description, repo_scope, title_prefix,
		       default_labels, body_template, enabled, sort_order, created_at, updated_at
		FROM github_issue_templates
		WHERE owner_id = $1 AND id = $2`,
		owner, tid,
	)
	tpl, err := scanIssueTemplate(row)
	if errors.Is(err, sql.ErrNoRows) {
		return IssueTemplate{}, ErrIssueTemplateNotFound
	}
	return tpl, err
}

// Create validates and inserts a new IssueTemplate.
func (s *IssueTemplateStore) Create(ctx context.Context, ownerID string, in IssueTemplateInput) (IssueTemplate, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return IssueTemplate{}, fmt.Errorf("%w: owner_id is required", ErrIssueTemplateInvalid)
	}
	if err := s.EnsureDefaultsSeeded(ctx, owner); err != nil {
		return IssueTemplate{}, err
	}
	norm, err := normalizeIssueTemplateInput(in)
	if err != nil {
		return IssueTemplate{}, err
	}
	id, err := newIssueTemplateID()
	if err != nil {
		return IssueTemplate{}, err
	}
	now := s.now()
	tpl := IssueTemplate{
		ID:            id,
		OwnerID:       owner,
		Slug:          norm.Slug,
		Name:          norm.Name,
		Description:   norm.Description,
		RepoScope:     norm.RepoScope,
		TitlePrefix:   norm.TitlePrefix,
		DefaultLabels: nonNilStrings(norm.DefaultLabels),
		BodyTemplate:  norm.BodyTemplate,
		Enabled:       norm.Enabled,
		SortOrder:     norm.SortOrder,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, row := range s.memRows {
			if row.OwnerID == owner && row.RepoScope == tpl.RepoScope && row.Slug == tpl.Slug {
				return IssueTemplate{}, ErrIssueTemplateConflict
			}
		}
		s.memRows[tpl.ID] = cloneIssueTemplate(tpl)
		return tpl, nil
	}
	labelsJSON, err := json.Marshal(tpl.DefaultLabels)
	if err != nil {
		return IssueTemplate{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO github_issue_templates (
			id, owner_id, slug, name, description, repo_scope, title_prefix,
			default_labels, body_template, enabled, sort_order, created_at, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		tpl.ID, tpl.OwnerID, tpl.Slug, tpl.Name, tpl.Description, tpl.RepoScope, tpl.TitlePrefix,
		string(labelsJSON), tpl.BodyTemplate, tpl.Enabled, tpl.SortOrder, tpl.CreatedAt, tpl.UpdatedAt,
	)
	if err != nil {
		if isIssueTemplateUniqueErr(err) {
			return IssueTemplate{}, ErrIssueTemplateConflict
		}
		return IssueTemplate{}, err
	}
	return tpl, nil
}

// Update replaces editable fields of an existing IssueTemplate.
func (s *IssueTemplateStore) Update(ctx context.Context, ownerID, id string, in IssueTemplateInput) (IssueTemplate, error) {
	owner := strings.TrimSpace(ownerID)
	tid := strings.TrimSpace(id)
	if owner == "" {
		return IssueTemplate{}, fmt.Errorf("%w: owner_id is required", ErrIssueTemplateInvalid)
	}
	if !safeIssueTemplateIDRe.MatchString(tid) {
		return IssueTemplate{}, ErrIssueTemplateNotFound
	}
	norm, err := normalizeIssueTemplateInput(in)
	if err != nil {
		return IssueTemplate{}, err
	}
	now := s.now()
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		existing, ok := s.memRows[tid]
		if !ok || existing.OwnerID != owner {
			return IssueTemplate{}, ErrIssueTemplateNotFound
		}
		for otherID, row := range s.memRows {
			if otherID != tid && row.OwnerID == owner && row.RepoScope == norm.RepoScope && row.Slug == norm.Slug {
				return IssueTemplate{}, ErrIssueTemplateConflict
			}
		}
		updated := IssueTemplate{
			ID:            tid,
			OwnerID:       owner,
			Slug:          norm.Slug,
			Name:          norm.Name,
			Description:   norm.Description,
			RepoScope:     norm.RepoScope,
			TitlePrefix:   norm.TitlePrefix,
			DefaultLabels: nonNilStrings(norm.DefaultLabels),
			BodyTemplate:  norm.BodyTemplate,
			Enabled:       norm.Enabled,
			SortOrder:     norm.SortOrder,
			CreatedAt:     existing.CreatedAt,
			UpdatedAt:     now,
		}
		s.memRows[tid] = cloneIssueTemplate(updated)
		return updated, nil
	}

	labelsJSON, err := json.Marshal(nonNilStrings(norm.DefaultLabels))
	if err != nil {
		return IssueTemplate{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.ExecContext(ctx, `
		UPDATE github_issue_templates
		SET slug = $3, name = $4, description = $5, repo_scope = $6, title_prefix = $7,
		    default_labels = $8, body_template = $9, enabled = $10, sort_order = $11, updated_at = $12
		WHERE owner_id = $1 AND id = $2`,
		owner, tid, norm.Slug, norm.Name, norm.Description, norm.RepoScope, norm.TitlePrefix,
		string(labelsJSON), norm.BodyTemplate, norm.Enabled, norm.SortOrder, now,
	)
	if err != nil {
		if isIssueTemplateUniqueErr(err) {
			return IssueTemplate{}, ErrIssueTemplateConflict
		}
		return IssueTemplate{}, err
	}
	aff, err := res.RowsAffected()
	if err != nil {
		return IssueTemplate{}, err
	}
	if aff == 0 {
		return IssueTemplate{}, ErrIssueTemplateNotFound
	}
	return s.Get(ctx, owner, tid)
}

// Delete removes one template owned by ownerID.
func (s *IssueTemplateStore) Delete(ctx context.Context, ownerID, id string) error {
	owner := strings.TrimSpace(ownerID)
	tid := strings.TrimSpace(id)
	if owner == "" || !safeIssueTemplateIDRe.MatchString(tid) {
		return ErrIssueTemplateNotFound
	}
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		row, ok := s.memRows[tid]
		if !ok || row.OwnerID != owner {
			return ErrIssueTemplateNotFound
		}
		delete(s.memRows, tid)
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.ExecContext(ctx, `DELETE FROM github_issue_templates WHERE owner_id = $1 AND id = $2`, owner, tid)
	if err != nil {
		return err
	}
	aff, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if aff == 0 {
		return ErrIssueTemplateNotFound
	}
	return nil
}

func scanIssueTemplate(scanner interface{ Scan(...any) error }) (IssueTemplate, error) {
	var tpl IssueTemplate
	var labelsJSON string
	if err := scanner.Scan(
		&tpl.ID, &tpl.OwnerID, &tpl.Slug, &tpl.Name, &tpl.Description, &tpl.RepoScope,
		&tpl.TitlePrefix, &labelsJSON, &tpl.BodyTemplate, &tpl.Enabled, &tpl.SortOrder,
		&tpl.CreatedAt, &tpl.UpdatedAt,
	); err != nil {
		return IssueTemplate{}, err
	}
	var labels []string
	if strings.TrimSpace(labelsJSON) != "" {
		_ = json.Unmarshal([]byte(labelsJSON), &labels)
	}
	tpl.DefaultLabels = nonNilStrings(labels)
	tpl.CreatedAt = tpl.CreatedAt.UTC()
	tpl.UpdatedAt = tpl.UpdatedAt.UTC()
	return tpl, nil
}

func cloneIssueTemplate(tpl IssueTemplate) IssueTemplate {
	cp := tpl
	cp.DefaultLabels = nonNilStrings(tpl.DefaultLabels)
	return cp
}

func sortIssueTemplates(items []IssueTemplate) {
	sort.Slice(items, func(i, j int) bool {
		if items[i].SortOrder != items[j].SortOrder {
			return items[i].SortOrder < items[j].SortOrder
		}
		if items[i].Slug != items[j].Slug {
			return items[i].Slug < items[j].Slug
		}
		return items[i].RepoScope > items[j].RepoScope
	})
}

func isIssueTemplateUniqueErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique") || strings.Contains(msg, "duplicate key") || strings.Contains(msg, "23505")
}
