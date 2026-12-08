package assistant

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestIssueTemplateStore_SQLiteSeedDeleteAndReset(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "issue_templates.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store := NewIssueTemplateStore(db)
	const owner = "owner1"

	if err := store.EnsureDefaultsSeeded(ctx, owner); err != nil {
		t.Fatalf("EnsureDefaultsSeeded: %v", err)
	}
	items, seeded, err := store.List(ctx, owner, IssueTemplateListFilter{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if !seeded {
		t.Fatal("expected defaults_seeded=true")
	}
	if len(items) != 3 {
		t.Fatalf("expected 3 seeded templates, got %d", len(items))
	}
	gotSlugs := map[string]bool{}
	for _, it := range items {
		gotSlugs[it.Slug] = true
		if !it.Enabled || it.RepoScope != "" {
			t.Fatalf("unexpected seeded template %+v", it)
		}
	}
	for _, want := range []string{"automation-task", "bug-report", "feature-request"} {
		if !gotSlugs[want] {
			t.Fatalf("missing default template %q", want)
		}
	}

	// Delete all seeded templates; subsequent List/EnsureDefaultsSeeded must NOT re-seed.
	for _, it := range items {
		if err := store.Delete(ctx, owner, it.ID); err != nil {
			t.Fatalf("Delete(%s): %v", it.ID, err)
		}
	}
	if err := store.EnsureDefaultsSeeded(ctx, owner); err != nil {
		t.Fatalf("EnsureDefaultsSeeded after delete: %v", err)
	}
	afterDel, seededAfter, err := store.List(ctx, owner, IssueTemplateListFilter{})
	if err != nil {
		t.Fatalf("List after delete: %v", err)
	}
	if !seededAfter {
		t.Fatal("expected defaults_seeded to stay true after deletion")
	}
	if len(afterDel) != 0 {
		t.Fatalf("expected 0 templates after deleting defaults (no zombie re-seed), got %d", len(afterDel))
	}

	// Create custom template, then ResetDefaults must restore 3 built-ins while preserving custom.
	custom, err := store.Create(ctx, owner, IssueTemplateInput{
		Slug:          "ops-check",
		Name:          "Ops Check",
		Description:   "Operational checklist",
		TitlePrefix:   "chore(ops): ",
		DefaultLabels: []string{"ops", "chore"},
		BodyTemplate:  "## Checks\n- [ ] Verify logs\n",
		Enabled:       true,
		SortOrder:     50,
	})
	if err != nil {
		t.Fatalf("Create custom: %v", err)
	}

	restored, all, err := store.ResetDefaults(ctx, owner)
	if err != nil {
		t.Fatalf("ResetDefaults: %v", err)
	}
	if restored != 3 {
		t.Fatalf("expected restored=3, got %d", restored)
	}
	if len(all) != 4 {
		t.Fatalf("expected 4 templates after ResetDefaults, got %d", len(all))
	}
	gotCustom, err := store.Get(ctx, owner, custom.ID)
	if err != nil || gotCustom.Slug != "ops-check" {
		t.Fatalf("expected custom template preserved, got %+v, err=%v", gotCustom, err)
	}
}

func TestIssueTemplateStore_RepoShadowingAndValidation(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "shadow.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store := NewIssueTemplateStore(db)
	const owner = "owner1"

	if err := store.EnsureDefaultsSeeded(ctx, owner); err != nil {
		t.Fatal(err)
	}

	// Create repo-scoped override for bug-report plus a repo-only template and a disabled template.
	override, err := store.Create(ctx, owner, IssueTemplateInput{
		Slug:          "bug-report",
		Name:          "App Bug Report",
		Description:   "Repo-specific bug report",
		RepoScope:     "Example/App",
		TitlePrefix:   "bug(app): ",
		DefaultLabels: []string{"bug", "app", "Bug"},
		BodyTemplate:  "## App Bug\nDescribe crash\n",
		Enabled:       true,
		SortOrder:     1,
	})
	if err != nil {
		t.Fatalf("Create override: %v", err)
	}
	if override.RepoScope != "example/app" {
		t.Fatalf("expected lowercased repo_scope, got %q", override.RepoScope)
	}
	if len(override.DefaultLabels) != 2 {
		t.Fatalf("expected deduplicated labels [bug app], got %v", override.DefaultLabels)
	}

	_, err = store.Create(ctx, owner, IssueTemplateInput{
		Slug:         "disabled-one",
		Name:         "Disabled",
		RepoScope:    "example/app",
		BodyTemplate: "hidden",
		Enabled:      false,
	})
	if err != nil {
		t.Fatalf("Create disabled: %v", err)
	}

	effective, err := store.ListEffectiveForRepo(ctx, owner, "EXAMPLE/APP")
	if err != nil {
		t.Fatalf("ListEffectiveForRepo: %v", err)
	}
	// Should have automation-task (global), feature-request (global), and shadowed bug-report (example/app).
	if len(effective) != 3 {
		t.Fatalf("expected 3 effective templates, got %d: %+v", len(effective), effective)
	}
	foundShadow := false
	for _, tpl := range effective {
		if tpl.Slug == "disabled-one" {
			t.Fatal("disabled template should not be returned by ListEffectiveForRepo")
		}
		if tpl.Slug == "bug-report" {
			foundShadow = true
			if tpl.ID != override.ID || tpl.RepoScope != "example/app" {
				t.Fatalf("expected repo-scoped bug-report to shadow global, got %+v", tpl)
			}
		}
	}
	if !foundShadow {
		t.Fatal("missing shadowed bug-report")
	}

	// Empty repo must return ONLY global templates (never repo-scoped ones from example/app).
	globalOnly, err := store.ListEffectiveForRepo(ctx, owner, "")
	if err != nil {
		t.Fatalf("ListEffectiveForRepo(''): %v", err)
	}
	for _, tpl := range globalOnly {
		if tpl.RepoScope != "" {
			t.Fatalf("ListEffectiveForRepo('') leaked repo-scoped template %+v", tpl)
		}
	}

	// Duplicate (owner, repo_scope, slug) -> ErrIssueTemplateConflict.
	_, err = store.Create(ctx, owner, IssueTemplateInput{
		Slug:      "bug-report",
		Name:      "Dup",
		RepoScope: "example/app",
		Enabled:   true,
	})
	if !errors.Is(err, ErrIssueTemplateConflict) {
		t.Fatalf("expected ErrIssueTemplateConflict, got %v", err)
	}

	// Validation rejections.
	badInputs := []IssueTemplateInput{
		{Slug: "Bad Slug!", Name: "Bad"},
		{Slug: "ok-slug", Name: ""},
		{Slug: "ok-slug", Name: "Bad Scope", RepoScope: "../evil"},
		{Slug: "ok-slug", Name: "Too Many Labels", DefaultLabels: []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"}},
		{Slug: "ok-slug", Name: "Huge Body", BodyTemplate: strings.Repeat("x", 16385)},
	}
	for i, bad := range badInputs {
		if _, err := store.Create(ctx, owner, bad); !errors.Is(err, ErrIssueTemplateInvalid) {
			t.Fatalf("case %d: expected ErrIssueTemplateInvalid, got %v", i, err)
		}
	}

	// Update + Delete missing -> ErrIssueTemplateNotFound.
	updated, err := store.Update(ctx, owner, override.ID, IssueTemplateInput{
		Slug:          "bug-report",
		Name:          "App Bug Report v2",
		Description:   "Updated",
		RepoScope:     "example/app",
		TitlePrefix:   "fix(app): ",
		DefaultLabels: []string{"bug"},
		BodyTemplate:  "## Updated\n",
		Enabled:       true,
		SortOrder:     2,
	})
	if err != nil || updated.Name != "App Bug Report v2" {
		t.Fatalf("Update failed: %+v, err=%v", updated, err)
	}
	if _, err := store.Update(ctx, owner, "igt_0000000000000000", IssueTemplateInput{Slug: "x", Name: "x"}); !errors.Is(err, ErrIssueTemplateNotFound) {
		t.Fatalf("expected ErrIssueTemplateNotFound on update, got %v", err)
	}
	if err := store.Delete(ctx, owner, "igt_0000000000000000"); !errors.Is(err, ErrIssueTemplateNotFound) {
		t.Fatalf("expected ErrIssueTemplateNotFound on delete, got %v", err)
	}
}

func TestIssueTemplateStore_ConcurrentEnsureDefaultsSeeded(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "concurrent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store := NewIssueTemplateStore(db)
	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := store.EnsureDefaultsSeeded(ctx, "owner-race"); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent EnsureDefaultsSeeded error: %v", err)
	}
	items, seeded, err := store.List(ctx, "owner-race", IssueTemplateListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if !seeded || len(items) != 3 {
		t.Fatalf("expected seeded=true and 3 items, got seeded=%v len=%d", seeded, len(items))
	}
}
