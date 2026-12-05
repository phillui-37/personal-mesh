package assistant

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"modernc.org/sqlite"
)

type DBDialect string

const (
	DialectPostgres DBDialect = "postgres"
	DialectSQLite   DBDialect = "sqlite"
)

func isPostgresDSN(dsn string) bool {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		return true
	}
	return strings.Contains(dsn, "host=") && (strings.Contains(dsn, "dbname=") || strings.Contains(dsn, "user="))
}

func OpenDatabase(ctx context.Context, dsn string) (*sql.DB, DBDialect, error) {
	name, dialect := "pgx", DialectPostgres
	if !isPostgresDSN(dsn) {
		if dsn == "" || strings.HasPrefix(dsn, "postgres") {
			return nil, "", errors.New("invalid database DSN")
		}
		name, dialect = "assistant_sqlite", DialectSQLite
		path, query := dsn, ""
		if strings.HasPrefix(dsn, "sqlite://") || strings.HasPrefix(dsn, "file:") {
			path, query, _ = strings.Cut(strings.TrimPrefix(strings.TrimPrefix(dsn, "sqlite://"), "file:"), "?")
			decoded, err := url.PathUnescape(path)
			if err != nil {
				return nil, "", err
			}
			path = decoded
			if len(path) > 3 && path[0] == '/' && filepath.VolumeName(path[1:]) != "" {
				path = path[1:]
			}
		}
		if path == "" {
			return nil, "", errors.New("empty SQLite database path")
		}
		params, err := url.ParseQuery(query)
		if err != nil {
			return nil, "", err
		}
		if path != ":memory:" && params.Get("mode") != "memory" {
			if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				return nil, "", err
			}
		}
		for _, pragma := range []string{"busy_timeout(5000)", "journal_mode(WAL)", "synchronous(NORMAL)", "foreign_keys(ON)"} {
			params.Add("_pragma", pragma)
		}
		dsn = "file:" + (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath() + "?" + params.Encode()
	}
	db, err := sql.Open(name, dsn)
	if err != nil {
		return nil, "", err
	}
	if dialect == DialectSQLite {
		db.SetMaxOpenConns(1)
	} else {
		db.SetMaxOpenConns(10)
		db.SetMaxIdleConns(2)
	}
	if err = db.PingContext(ctx); err == nil {
		if dialect == DialectSQLite {
			err = EnsureSQLiteSchema(ctx, db)
		} else {
			var hasTable, hasTags bool
			if qerr := db.QueryRowContext(ctx, `SELECT to_regclass('public.memory_claims') IS NOT NULL,
				EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'memory_claims' AND column_name = 'tags')`).Scan(&hasTable, &hasTags); qerr == nil && hasTable && !hasTags {
				err = errors.New("database schema missing memory_claims.tags; apply migrations/006_memory_tags.sql")
			}
		}
	}
	if err != nil {
		db.Close()
		return nil, "", err
	}
	return db, dialect, nil
}

type sqliteDriver struct{ base sqlite.Driver }

func init() { sql.Register("assistant_sqlite", &sqliteDriver{}) }
func (d *sqliteDriver) Open(dsn string) (driver.Conn, error) {
	c, err := d.base.Open(dsn)
	if err != nil {
		return nil, err
	}
	return sqliteConn{c}, nil
}

type sqliteConn struct{ driver.Conn }

var sqliteTokens = regexp.MustCompile(`(?i)'(?:''|[^'])*'|\bFOR\s+UPDATE(?:\s+SKIP\s+LOCKED)?\b|::(?:text|jsonb)\b|\bNOW\(\)|\bleft\(id, -16\)|\bILIKE\b|\bGREATEST\b|fts @@ plainto_tsquery\('english', \$5\)|\$[0-9]+`)

func rewriteSQLite(q string) string {
	return sqliteTokens.ReplaceAllStringFunc(q, func(token string) string {
		switch strings.ToLower(token) {
		case "now()":
			return "strftime('%Y-%m-%d %H:%M:%f000000','now')"
		case "left(id, -16)":
			return "substr(id,1,length(id)-16)"
		case "ilike":
			return "LIKE"
		case "greatest":
			return "max"
		case "fts @@ plainto_tsquery('english', $5)":
			return "fts LIKE '%' || ?5 || '%'"
		}
		if token[0] == '\'' {
			return token
		}
		if token[0] == '$' {
			return "?" + token[1:]
		}
		return ""
	})
}
func (c sqliteConn) Prepare(q string) (driver.Stmt, error) { return c.Conn.Prepare(rewriteSQLite(q)) }
func (c sqliteConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	if pc, ok := c.Conn.(driver.ConnPrepareContext); ok {
		return pc.PrepareContext(ctx, rewriteSQLite(q))
	}
	return c.Conn.Prepare(rewriteSQLite(q))
}
func (c sqliteConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}
func (c sqliteConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, rewriteSQLite(q), args)
}
func (c sqliteConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, rewriteSQLite(q), args)
}
func (c sqliteConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, driver.TxOptions{ReadOnly: opts.ReadOnly})
}
func (c sqliteConn) CheckNamedValue(v *driver.NamedValue) error {
	value, err := driver.DefaultParameterConverter.ConvertValue(v.Value)
	if err != nil {
		return err
	}
	v.Value = value
	if t, ok := value.(time.Time); ok {
		v.Value = t.UTC().Format("2006-01-02 15:04:05.000000000")
		return nil
	}
	return nil
}
