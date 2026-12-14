package assistant

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
)

type schemaStubConfig struct {
	rows [][]driver.Value
	err  error
}

var (
	schemaStubMu      sync.Mutex
	schemaStubConfigs = map[string]schemaStubConfig{}
	schemaStubOnce    sync.Once
)

type schemaStubDriver struct{}

func (schemaStubDriver) Open(dsn string) (driver.Conn, error) {
	schemaStubMu.Lock()
	cfg := schemaStubConfigs[dsn]
	schemaStubMu.Unlock()
	return &schemaStubConn{cfg: cfg}, nil
}

type schemaStubConn struct{ cfg schemaStubConfig }

func (c *schemaStubConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}
func (c *schemaStubConn) Close() error              { return nil }
func (c *schemaStubConn) Begin() (driver.Tx, error) { return nil, errors.New("not implemented") }
func (c *schemaStubConn) QueryContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	if c.cfg.err != nil {
		return nil, c.cfg.err
	}
	return &schemaStubRows{rows: c.cfg.rows}, nil
}

type schemaStubRows struct {
	rows [][]driver.Value
	idx  int
}

func (r *schemaStubRows) Columns() []string { return []string{"table_name", "column_name"} }
func (r *schemaStubRows) Close() error      { return nil }
func (r *schemaStubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func openSchemaStubDB(t *testing.T, name string, cfg schemaStubConfig) *sql.DB {
	t.Helper()
	schemaStubOnce.Do(func() {
		sql.Register("assistant_pg_schema_stub", schemaStubDriver{})
	})
	schemaStubMu.Lock()
	schemaStubConfigs[name] = cfg
	schemaStubMu.Unlock()
	t.Cleanup(func() {
		schemaStubMu.Lock()
		delete(schemaStubConfigs, name)
		schemaStubMu.Unlock()
	})
	db, err := sql.Open("assistant_pg_schema_stub", name)
	if err != nil {
		t.Fatalf("open stub db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func completeSchemaRows() [][]driver.Value {
	var rows [][]driver.Value
	seen := map[string]bool{}
	for _, req := range requiredPostgresSchema {
		col := req.Column
		if col == "" {
			col = "id"
		}
		key := req.Table + "." + col
		if seen[key] {
			continue
		}
		seen[key] = true
		rows = append(rows, []driver.Value{req.Table, col})
	}
	return rows
}

func TestVerifyPostgresSchema_CompletePasses(t *testing.T) {
	db := openSchemaStubDB(t, t.Name(), schemaStubConfig{rows: completeSchemaRows()})
	if err := verifyPostgresSchema(context.Background(), db); err != nil {
		t.Fatalf("expected complete schema to pass, got %v", err)
	}
}

func TestVerifyPostgresSchema_MissingIssueDraftFailsClosed(t *testing.T) {
	var rows [][]driver.Value
	for _, row := range completeSchemaRows() {
		if row[0] == "tasks" && row[1] == "issue_draft" {
			continue
		}
		rows = append(rows, row)
	}
	db := openSchemaStubDB(t, t.Name(), schemaStubConfig{rows: rows})
	err := verifyPostgresSchema(context.Background(), db)
	if err == nil {
		t.Fatal("expected error when tasks.issue_draft is missing")
	}
	want := "database schema missing tasks.issue_draft; apply migrations/019_issue_draft_context.sql"
	if err.Error() != want {
		t.Fatalf("got error %q, want %q", err.Error(), want)
	}
}

func TestVerifyPostgresSchema_MissingTableFailsClosed(t *testing.T) {
	var rows [][]driver.Value
	for _, row := range completeSchemaRows() {
		if row[0] == "runtime_settings" {
			continue
		}
		rows = append(rows, row)
	}
	db := openSchemaStubDB(t, t.Name(), schemaStubConfig{rows: rows})
	err := verifyPostgresSchema(context.Background(), db)
	if err == nil {
		t.Fatal("expected error when runtime_settings table is missing")
	}
	want := "database schema missing table runtime_settings; apply migrations/010_runtime_settings.sql"
	if err.Error() != want {
		t.Fatalf("got error %q, want %q", err.Error(), want)
	}
}

func TestVerifyPostgresSchema_QueryErrorFailsClosed(t *testing.T) {
	db := openSchemaStubDB(t, t.Name(), schemaStubConfig{err: errors.New("connection refused")})
	err := verifyPostgresSchema(context.Background(), db)
	if err == nil || !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("expected query error to propagate, got %v", err)
	}
}

// TestPostgresSchemaRequirementsCoverAllMigrations is a ratchet ensuring every
// table created or column added in migrations/[0-9]*.sql is registered in
// requiredPostgresSchema so assistant-core fails closed at startup if a
// PostgreSQL migration was not applied before deploy.
func TestPostgresSchemaRequirementsCoverAllMigrations(t *testing.T) {
	migDir := filepath.Join("..", "..", "migrations")
	entries, err := os.ReadDir(migDir)
	if err != nil {
		t.Fatalf("read migrations dir: %v", err)
	}

	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)
	if len(files) == 0 {
		t.Fatal("no migration files found")
	}

	registered := make(map[string]string, len(requiredPostgresSchema))
	for _, req := range requiredPostgresSchema {
		key := req.Table + "." + req.Column
		registered[key] = req.Migration
	}

	reCreateTable := regexp.MustCompile(`(?im)^\s*CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+([a-z_][a-z0-9_]*)\b`)
	reAlterStmt := regexp.MustCompile(`(?is)ALTER\s+TABLE\s+([a-z_][a-z0-9_]*)\s+([^;]+);`)
	reAddCol := regexp.MustCompile(`(?i)\bADD\s+COLUMN(?:\s+IF\s+NOT\s+EXISTS)?\s+([a-z_][a-z0-9_]*)\b`)

	for _, name := range files {
		raw, err := os.ReadFile(filepath.Join(migDir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		sqlText := string(raw)
		for _, m := range reCreateTable.FindAllStringSubmatch(sqlText, -1) {
			tbl := strings.ToLower(m[1])
			if gotMig, ok := registered[tbl+"."]; !ok {
				t.Errorf("migration %s creates table %q not listed in requiredPostgresSchema (internal/assistant/db.go)", name, tbl)
			} else if gotMig != name {
				t.Errorf("table %q registered under %q, want %q", tbl, gotMig, name)
			}
		}
		for _, stmt := range reAlterStmt.FindAllStringSubmatch(sqlText, -1) {
			tbl := strings.ToLower(stmt[1])
			body := stmt[2]
			for _, cm := range reAddCol.FindAllStringSubmatch(body, -1) {
				col := strings.ToLower(cm[1])
				if gotMig, ok := registered[tbl+"."+col]; !ok {
					t.Errorf("migration %s adds column %s.%s not listed in requiredPostgresSchema (internal/assistant/db.go)", name, tbl, col)
				} else if gotMig != name {
					t.Errorf("column %s.%s registered under %q, want %q", tbl, col, gotMig, name)
				}
			}
		}
	}
}
