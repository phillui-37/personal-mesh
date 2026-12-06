package assistant_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestMigration004HandoffAndRoutineSchemaCompleteness(t *testing.T) {
	path := filepath.Join("..", "..", "migrations", "004_handoff_and_routines.sql")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sqlText := string(raw)
	for _, required := range []string{
		"BEGIN;", "COMMIT;",
		"CREATE TABLE handoffs", "CREATE TABLE routine_versions", "CREATE TABLE routine_heads", "CREATE TABLE routine_occurrences",
		"handoff_id text PRIMARY KEY", "PRIMARY KEY(owner_id,routine_id,version)",
		"PRIMARY KEY(owner_id,routine_id,scheduled_for)", "UNIQUE(owner_id,device_id,client_request_id)",
		"UNIQUE(owner_id,handoff_id)", "UNIQUE(dagu_dag,dagu_run_id)", "handoff_id text UNIQUE",
		"CHECK (dagu_run_id=handoff_id)", "CHECK (generation>=0)", "selected_worker_id text NOT NULL DEFAULT ''",
		"FOREIGN KEY(owner_id,routine_id,active_version)", "FOREIGN KEY(owner_id,routine_id,version)",
		"FOREIGN KEY(owner_id,handoff_id)", "CHECK(state NOT IN ('dispatched','uncertain','succeeded') OR handoff_id IS NOT NULL)",
	} {
		if !strings.Contains(strings.Join(strings.Fields(sqlText), " "), strings.Join(strings.Fields(required), " ")) {
			t.Errorf("004_handoff_and_routines.sql missing %q", required)
		}
	}
}

type routineSQLState struct {
	mu sync.Mutex

	handoffID, requestHash, offer, state, route, dag, runID, selectedWorker string
	deadline time.Time
	claim, verification, claimDevice, verifierDevice string
	generation int64
	occurrences []contracts.Occurrence
	routineID string
	activeVersion int64
	cursor time.Time
	versions []routineSQLVersion
	existingSlots map[string]bool
	missIdempotencyReadOnce bool
	conflictInsertOnce bool
	commits, rollbacks int
	failOutbox bool
	events []string
	queries []string
}

type routineSQLVersion struct {
	version int64
	effective time.Time
	definition string
}

type routineSQLDriver struct{ state *routineSQLState }
type routineSQLConn struct{ state *routineSQLState }
type routineSQLTx struct{ state *routineSQLState }
type routineSQLRows struct {
	columns []string
	values [][]driver.Value
	index int
}
type routineSQLResult int64

var routineSQLDriverID atomic.Uint64

func (d routineSQLDriver) Open(string) (driver.Conn, error) { return routineSQLConn{d.state}, nil }
func (c routineSQLConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c routineSQLConn) Close() error { return nil }
func (c routineSQLConn) Begin() (driver.Tx, error) { return routineSQLTx{c.state}, nil }
func (c routineSQLConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return routineSQLTx{c.state}, nil
}
func (t routineSQLTx) Commit() error {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	t.state.commits++
	return nil
}
func (t routineSQLTx) Rollback() error {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	t.state.rollbacks++
	return nil
}
func (r routineSQLResult) LastInsertId() (int64, error) { return 0, nil }
func (r routineSQLResult) RowsAffected() (int64, error) { return int64(r), nil }
func (r *routineSQLRows) Columns() []string { return r.columns }
func (r *routineSQLRows) Close() error { return nil }
func (r *routineSQLRows) Next(dest []driver.Value) error {
	if r.index >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.index])
	r.index++
	return nil
}

func newRoutineSQLStore(t *testing.T, state *routineSQLState) *assistant.SQLLedger {
	t.Helper()
	name := fmt.Sprintf("routine_sql_fake_%d", routineSQLDriverID.Add(1))
	sql.Register(name, routineSQLDriver{state})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	store, err := assistant.NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	store.SetRouteResolver(assistant.RouteEnvelopeResolver{Routes: map[string]assistant.RoutePolicy{
			"dag": {DAG: "dag", PrimaryWorker: "worker", PrimaryRoute: "route", FallbackWorkers: map[string]string{"fallback": "fallback"}, AllowedTools: []string{"tool"}, AllowedDestinations: []string{"destination"}},
	}})
	return store
}

func (c routineSQLConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q := strings.Join(strings.Fields(query), " ")
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, q)
	rows := func(columns []string, values ...[]driver.Value) driver.Rows {
		return &routineSQLRows{columns: columns, values: values}
	}
	empty := func(columns ...string) driver.Rows { return rows(columns) }
	handoffRow := func() []driver.Value {
		var claim, verification, verifier any
		if c.state.claim != "" { claim = c.state.claim }
		if c.state.verification != "" { verification = c.state.verification }
		if c.state.verifierDevice != "" { verifier = c.state.verifierDevice }
		return []driver.Value{c.state.offer, "owner", "device", c.state.handoffID, c.state.dag,
			c.state.runID, c.state.route, c.state.state, c.state.generation, claim, verification, verifier}
	}
	occurrenceValues := func(occ contracts.Occurrence) []driver.Value {
		var handoff any
		if occ.HandoffID != nil { handoff = *occ.HandoffID }
		return []driver.Value{occ.OwnerID, occ.RoutineID, occ.Version, occ.ScheduledFor, occ.Deadline, occ.State, occ.Reason, handoff}
	}
	switch {
	case strings.HasPrefix(q, "INSERT INTO handoffs") && strings.Contains(q, "RETURNING handoff_id"):
		if c.state.conflictInsertOnce {
			c.state.conflictInsertOnce = false
			return empty("handoff_id"), nil
		}
		if c.state.handoffID != "" {
			return empty("handoff_id"), nil
		}
		c.state.handoffID = args[0].Value.(string)
		c.state.requestHash = args[4].Value.(string)
		c.state.offer = args[5].Value.(string)
		c.state.deadline = args[6].Value.(time.Time)
		c.state.dag = args[7].Value.(string)
		c.state.route = args[8].Value.(string)
		c.state.selectedWorker = args[9].Value.(string)
		c.state.runID = c.state.handoffID
		c.state.state = "accepted"
		return rows([]string{"handoff_id"}, []driver.Value{c.state.handoffID}), nil
	case strings.HasPrefix(q, "SELECT handoff_id,request_hash,offer::text,state FROM handoffs"):
		if c.state.missIdempotencyReadOnce {
			c.state.missIdempotencyReadOnce = false
			return empty("handoff_id", "request_hash", "offer", "state"), nil
		}
		if c.state.handoffID == "" || strings.Contains(q, "device_id='@routine'") {
			return empty("handoff_id", "request_hash", "offer", "state"), nil
		}
		return rows([]string{"handoff_id", "request_hash", "offer", "state"},
			[]driver.Value{c.state.handoffID, c.state.requestHash, c.state.offer, c.state.state}), nil
	case strings.HasPrefix(q, "SELECT offer::text,owner_id,device_id,handoff_id,dagu_dag,dagu_run_id,worker_route,state,generation,claim,verification,verifier_device_id FROM handoffs"):
		if c.state.handoffID == "" {
			return empty("offer", "owner_id", "device_id", "handoff_id", "dagu_dag", "dagu_run_id", "worker_route", "state", "generation", "claim", "verification", "verifier_device_id"), nil
		}
		return rows([]string{"offer", "owner_id", "device_id", "handoff_id", "dagu_dag", "dagu_run_id", "worker_route", "state", "generation", "claim", "verification", "verifier_device_id"}, handoffRow()), nil
	case strings.HasPrefix(q, "SELECT claim_device_id FROM handoffs"):
		if c.state.handoffID == "" {
			return empty("claim_device_id"), nil
		}
		if c.state.claimDevice == "" {
			return rows([]string{"claim_device_id"}, []driver.Value{nil}), nil
		}
		return rows([]string{"claim_device_id"}, []driver.Value{c.state.claimDevice}), nil
	case strings.HasPrefix(q, "SELECT selected_worker_id FROM handoffs"):
		return rows([]string{"selected_worker_id"}, []driver.Value{c.state.selectedWorker}), nil
	case strings.HasPrefix(q, "SELECT worker_route,generation FROM handoffs"):
		return rows([]string{"worker_route", "generation"}, []driver.Value{c.state.route, c.state.generation}), nil
	case strings.HasPrefix(q, "SELECT generation,dagu_dag,dagu_run_id FROM handoffs"):
		return rows([]string{"generation", "dagu_dag", "dagu_run_id"}, []driver.Value{c.state.generation, c.state.dag, c.state.runID}), nil
	case strings.HasPrefix(q, "SELECT routine_id,scheduled_for FROM routine_occurrences"):
		for _, occ := range c.state.occurrences {
			if occ.HandoffID != nil && *occ.HandoffID == args[1].Value.(string) {
				return rows([]string{"routine_id", "scheduled_for"}, []driver.Value{occ.RoutineID, occ.ScheduledFor}), nil
			}
		}
		return empty("routine_id", "scheduled_for"), nil
	case strings.HasPrefix(q, "SELECT scheduled_for FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND handoff_id=$3"):
		for _, occ := range c.state.occurrences {
			if occ.OwnerID == args[0].Value.(string) && occ.RoutineID == args[1].Value.(string) &&
				occ.HandoffID != nil && *occ.HandoffID == args[2].Value.(string) {
				return rows([]string{"scheduled_for"}, []driver.Value{occ.ScheduledFor}), nil
			}
		}
		return empty("scheduled_for"), nil
	case strings.HasPrefix(q, "SELECT scheduled_for FROM routine_occurrences"):
		return empty("scheduled_for"), nil
	case strings.HasPrefix(q, "SELECT owner_id,routine_id,version,scheduled_for,deadline,state,reason,handoff_id FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3 AND"):
		for _, occ := range c.state.occurrences {
			if len(args) > 2 {
				if occ.RoutineID == args[1].Value.(string) && occ.ScheduledFor.Equal(args[2].Value.(time.Time)) {
					if strings.Contains(q, "AND state NOT IN") && (occ.State == "succeeded" || occ.State == "failed" || occ.State == "expired" || occ.State == "skipped") {
						return rows([]string{"owner_id", "routine_id", "version", "scheduled_for", "deadline", "state", "reason", "handoff_id"}), nil
					}
					return rows([]string{"owner_id", "routine_id", "version", "scheduled_for", "deadline", "state", "reason", "handoff_id"}, occurrenceValues(occ)), nil
				}
			}
		}
		return empty("owner_id", "routine_id", "version", "scheduled_for", "deadline", "state", "reason", "handoff_id"), nil
	case strings.HasPrefix(q, "SELECT owner_id,routine_id,version,scheduled_for,deadline,state,reason,handoff_id FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for=$3"):
		for _, occ := range c.state.occurrences {
			if len(args) > 2 && occ.OwnerID == args[0].Value.(string) &&
				occ.RoutineID == args[1].Value.(string) && occ.ScheduledFor.Equal(args[2].Value.(time.Time)) {
				return rows([]string{"owner_id", "routine_id", "version", "scheduled_for", "deadline", "state", "reason", "handoff_id"}, occurrenceValues(occ)), nil
			}
		}
		return empty("owner_id", "routine_id", "version", "scheduled_for", "deadline", "state", "reason", "handoff_id"), nil
	case strings.HasPrefix(q, "SELECT owner_id,routine_id,version,scheduled_for,deadline,state,reason,handoff_id FROM routine_occurrences WHERE owner_id=$1 AND routine_id=$2 AND scheduled_for<$3"):
		values := make([][]driver.Value, 0)
		for _, occ := range c.state.occurrences {
			if occ.OwnerID == args[0].Value.(string) && occ.RoutineID == args[1].Value.(string) &&
				occ.ScheduledFor.Before(args[2].Value.(time.Time)) &&
				(occ.State == "scheduled" || occ.State == "deferred" || occ.State == "uncertain" || occ.State == "dispatched" || occ.State == "worker_claimed") {
				values = append(values, occurrenceValues(occ))
			}
		}
		return rows([]string{"owner_id", "routine_id", "version", "scheduled_for", "deadline", "state", "reason", "handoff_id"}, values...), nil
	case strings.HasPrefix(q, "SELECT active_version FROM routine_heads"):
		if c.state.routineID == "" {
			return empty("active_version"), nil
		}
		return rows([]string{"active_version"}, []driver.Value{c.state.activeVersion}), nil
	case strings.HasPrefix(q, "SELECT cursor_at FROM routine_heads"):
		return rows([]string{"cursor_at"}, []driver.Value{c.state.cursor}), nil
	case strings.HasPrefix(q, "SELECT count(*) FROM routine_versions"):
		return rows([]string{"count"}, []driver.Value{int64(0)}), nil
	case strings.HasPrefix(q, "SELECT count(*) FROM routine_occurrences"):
		count := int64(0)
		for _, occ := range c.state.occurrences {
			if occ.RoutineID == args[1].Value.(string) && occ.ScheduledFor.Before(args[2].Value.(time.Time)) &&
				(occ.State == "scheduled" || occ.State == "deferred" || occ.State == "uncertain" || occ.State == "dispatched" || occ.State == "worker_claimed") {
				count++
			}
		}
		return rows([]string{"count"}, []driver.Value{count}), nil
	case strings.HasPrefix(q, "SELECT EXISTS(SELECT 1 FROM routine_occurrences"):
		return rows([]string{"exists"}, []driver.Value{false}), nil
	case strings.HasPrefix(q, "SELECT version,effective_at,definition FROM routine_versions"):
		values := make([][]driver.Value, 0, len(c.state.versions))
		for _, version := range c.state.versions {
			values = append(values, []driver.Value{version.version, version.effective, version.definition})
		}
		return rows([]string{"version", "effective_at", "definition"}, values...), nil
	case strings.HasPrefix(q, "SELECT definition::text FROM routine_versions"):
		if len(c.state.versions) == 0 {
			return empty("definition"), nil
		}
		for _, version := range c.state.versions {
			if version.version == args[2].Value.(int64) {
				return rows([]string{"definition"}, []driver.Value{version.definition}), nil
			}
		}
		return empty("definition"), nil
	case strings.HasPrefix(q, "SELECT definition::text,effective_at FROM routine_versions"):
		if len(args) > 2 {
			for _, version := range c.state.versions {
				if version.version == args[2].Value.(int64) {
					return rows([]string{"definition", "effective_at"}, []driver.Value{version.definition, version.effective}), nil
				}
			}
		}
		return empty("definition", "effective_at"), nil
	case strings.HasPrefix(q, "SELECT handoff_id FROM handoffs WHERE owner_id=$1 AND device_id='@routine'"):
		return empty("handoff_id"), nil
	case strings.HasPrefix(q, "SELECT handoff_id FROM handoffs WHERE owner_id=$1 AND deadline<=$2"):
		if c.state.handoffID != "" && len(args) == 2 && !c.state.deadline.After(args[1].Value.(time.Time)) &&
			(c.state.state == "accepted" || c.state.state == "dispatched" || c.state.state == "uncertain" || c.state.state == "worker_claimed") {
			return rows([]string{"handoff_id"}, []driver.Value{c.state.handoffID}), nil
		}
		return rows([]string{"handoff_id"}), nil
	case strings.HasPrefix(q, "SELECT owner_id,routine_id,version,scheduled_for,deadline,state,reason,handoff_id FROM routine_occurrences WHERE owner_id=$1 AND handoff_id IS NULL"):
		values := make([][]driver.Value, 0)
		for _, occ := range c.state.occurrences {
			if occ.HandoffID == nil && (occ.State == "scheduled" || occ.State == "deferred") {
				values = append(values, occurrenceValues(occ))
			}
		}
		return rows([]string{"owner_id", "routine_id", "version", "scheduled_for", "deadline", "state", "reason", "handoff_id"}, values...), nil
	case strings.HasPrefix(q, "SELECT state,dagu_dag,dagu_run_id FROM handoffs"):
		if c.state.handoffID != args[1].Value.(string) {
			return empty("state", "dagu_dag", "dagu_run_id"), nil
		}
		return rows([]string{"state", "dagu_dag", "dagu_run_id"}, []driver.Value{c.state.state, c.state.dag, c.state.runID}), nil
	default:
		return nil, fmt.Errorf("unexpected query %s", q)
	}
}

func (c routineSQLConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	q := strings.Join(strings.Fields(query), " ")
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, q)
	switch {
	case strings.HasPrefix(q, "INSERT INTO handoffs"):
		c.state.handoffID = args[0].Value.(string)
		if strings.Contains(q, "'@routine'") {
			c.state.requestHash = args[3].Value.(string)
			c.state.offer = args[4].Value.(string)
			c.state.deadline = args[5].Value.(time.Time)
			c.state.dag = args[6].Value.(string)
			c.state.route = args[7].Value.(string)
			c.state.selectedWorker = args[8].Value.(string)
		} else {
			c.state.requestHash = args[4].Value.(string)
			c.state.offer = args[5].Value.(string)
			c.state.deadline = args[6].Value.(time.Time)
			c.state.dag = args[7].Value.(string)
			c.state.route = args[8].Value.(string)
			if len(args) > 9 { c.state.selectedWorker = args[9].Value.(string) }
		}
		c.state.state = "accepted"
		c.state.runID = c.state.handoffID
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "UPDATE handoffs SET state='uncertain'"):
		c.state.state = "uncertain"
		c.state.generation = args[2].Value.(int64)
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "UPDATE handoffs SET state='worker_claimed'"):
		c.state.state = "worker_claimed"
		c.state.claim = args[2].Value.(string)
		c.state.claimDevice = args[3].Value.(string)
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "UPDATE handoffs SET state=$3"):
		c.state.state = args[2].Value.(string)
		c.state.verification = args[3].Value.(string)
		c.state.verifierDevice = args[4].Value.(string)
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "UPDATE handoffs SET state="):
		switch {
		case strings.Contains(q, "state='cancelled'"):
			c.state.state = "cancelled"
		case strings.Contains(q, "state='dispatched'"):
			c.state.state = "dispatched"
		case strings.Contains(q, "state='expired'"):
			if strings.Contains(q, "AND state NOT IN") {
				switch c.state.state { case "verified", "verification_failed", "cancelled", "expired": return routineSQLResult(0), nil }
			}
			c.state.state = "expired"
		}
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "UPDATE routine_occurrences"):
		affected := int64(0)
		for i := range c.state.occurrences {
			occ := &c.state.occurrences[i]
			if strings.Contains(q, "AND handoff_id=$2") && (occ.HandoffID == nil || *occ.HandoffID != args[1].Value.(string)) {
				continue
			}
			if strings.Contains(q, "AND routine_id=$2") && occ.RoutineID != args[1].Value.(string) {
				continue
			}
			if strings.Contains(q, "AND scheduled_for=$3") &&
				(!occ.ScheduledFor.Equal(args[2].Value.(time.Time)) || occ.RoutineID != args[1].Value.(string)) {
				continue
			}
			if strings.Contains(q, "SET state='dispatched'") {
				if occ.State != "uncertain" { continue }; occ.State = "dispatched"
			} else if strings.Contains(q, "state='uncertain'") {
				occ.State = "uncertain"
			} else if strings.Contains(q, "state='skipped'") {
				occ.State, occ.Reason = "skipped", "cancelled_previous"
			} else if strings.Contains(q, "state='expired'") {
				occ.State, occ.Reason = "expired", "deadline"
			} else if strings.Contains(q, "SET state=$4,reason=$5") {
				occ.State, occ.Reason = args[3].Value.(string), args[4].Value.(string)
			} else if strings.Contains(q, "SET state=$5,reason=$4") {
				occ.State, occ.Reason = args[4].Value.(string), args[3].Value.(string)
			} else if len(args) >= 4 && strings.Contains(q, "handoff_id=$4") {
				id := args[3].Value.(string)
				occ.HandoffID = &id
				occ.State, occ.Reason = "scheduled", ""
			} else if strings.Contains(q, "reason=$4") {
				occ.State, occ.Reason = "deferred", args[3].Value.(string)
			}
			affected++
		}
		return routineSQLResult(affected), nil
	case strings.HasPrefix(q, "INSERT INTO device_outbox_events"):
		if c.state.failOutbox {
			return nil, errors.New("injected outbox failure")
		}
		c.state.events = append(c.state.events, args[0].Value.(string))
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "INSERT INTO routine_heads"):
		c.state.routineID = args[0].Value.(string)
		c.state.activeVersion = 1
		c.state.cursor = args[2].Value.(time.Time)
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "INSERT INTO routine_versions"):
		version, effective, definition := int64(1), args[3].Value.(time.Time), args[4].Value.(string)
		if len(args) == 5 {
			version, effective, definition = args[2].Value.(int64), args[3].Value.(time.Time), args[4].Value.(string)
		}
		c.state.versions = append(c.state.versions, routineSQLVersion{version: version, effective: effective, definition: definition})
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "UPDATE routine_heads SET active_version=$3"):
		c.state.activeVersion = args[2].Value.(int64)
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "UPDATE routine_heads SET cursor_at=$3"):
		c.state.cursor = args[2].Value.(time.Time)
		return routineSQLResult(1), nil
	case strings.HasPrefix(q, "INSERT INTO routine_occurrences"):
		occ := contracts.Occurrence{OwnerID: args[0].Value.(string), RoutineID: args[1].Value.(string),
			ScheduledFor: args[2].Value.(time.Time), Version: args[3].Value.(int64), Deadline: args[4].Value.(time.Time),
			State: args[5].Value.(string), Reason: args[6].Value.(string)}
		c.state.occurrences = append(c.state.occurrences, occ)
		return routineSQLResult(1), nil
	default:
		return nil, fmt.Errorf("unexpected exec %s", q)
	}
}

func TestSQLHandoffSubmitReplayMismatchAndTransactions(t *testing.T) {
	state := &routineSQLState{}
	store := newRoutineSQLStore(t, state)
	now := time.Now().UTC().Truncate(time.Second)
	offer := testSQLHandoffOffer(now.Add(time.Hour).Truncate(time.Second))
	identity := assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	_, fresh, err := store.Submit(context.Background(), identity, offer, now)
	if err != nil || !fresh {
		t.Fatalf("submit fresh=%v err=%v", fresh, err)
	}
	if _, err := store.BeginDispatch(context.Background(), identity, state.handoffID, now, func(string) bool { return true }); err != assistant.ErrWorkerUnavailable {
		t.Fatalf("detached dispatch: %v", err)
	}
	ticket, err := store.BeginDispatch(context.Background(), identity, state.handoffID, now, nil)
	if err != nil || !ticket.MayPost || ticket.Generation != 1 || ticket.Handoff.State != "uncertain" {
		t.Fatalf("ticket=%+v err=%v", ticket, err)
	}
	ticket, err = store.BeginDispatch(context.Background(), identity, state.handoffID, now, nil)
	if err != nil || ticket.MayPost || ticket.Generation != 1 {
		t.Fatalf("lookup ticket=%+v err=%v", ticket, err)
	}
	_, fresh, err = store.Submit(context.Background(), identity, offer, now)
	if err != nil || fresh {
		t.Fatalf("replay fresh=%v err=%v", fresh, err)
	}
	offer.TaskID = "other"
	if _, _, err = store.Submit(context.Background(), identity, offer, now); !errors.Is(err, assistant.ErrIdempotencyMismatch) {
		t.Fatalf("mismatch err=%v", err)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.commits != 4 || state.rollbacks < 1 {
		t.Fatalf("commits=%d rollbacks=%d", state.commits, state.rollbacks)
	}
	joined := strings.Join(state.queries, " ")
	if !strings.Contains(joined, "UPDATE handoffs SET state='uncertain',generation=$3") ||
		!strings.Contains(joined, "UPDATE routine_occurrences SET state='uncertain'") {
		t.Fatal("dispatch transition was not transactional")
	}
}

func TestSQLHandoffSubmitConcurrentConflictReturnsWinningReplay(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	offer := testSQLHandoffOffer(now.Add(time.Hour))
	raw, err := json.Marshal(offer)
	if err != nil { t.Fatal(err) }
	hash, err := assistant.CanonicalOfferHash(offer)
	if err != nil { t.Fatal(err) }
	state := &routineSQLState{handoffID: "h_winner", requestHash: hash, offer: string(raw), state: "accepted",
		deadline: offer.Deadline, dag: offer.DaguDAG, runID: "h_winner", route: "route", selectedWorker: "worker",
		missIdempotencyReadOnce: true, conflictInsertOnce: true}
	store := newRoutineSQLStore(t, state)
	got, fresh, err := store.Submit(context.Background(), assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "device"}, offer, now)
	if err != nil || fresh || got.HandoffID != "h_winner" {
		t.Fatalf("concurrent replay = (%+v, %v, %v)", got, fresh, err)
	}
}

func TestSQLVerifyEmitsBothResultsInOneCommitAndRollsBackOnOutboxError(t *testing.T) {
	for _, failOutbox := range []bool{false, true} {
		t.Run(fmt.Sprintf("fail_outbox_%v", failOutbox), func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			scheduled := now.Add(-time.Minute).Truncate(time.Second)
			handoffID := "h_test"
			state := handoffTestState(t, "worker_claimed", scheduled, &handoffID)
			state.claim = `{"worker_id":"worker","dagu_dag":"dag","dagu_run_id":"h_test"}`
			state.claimDevice = "worker-device"
			state.failOutbox = failOutbox
			store := newRoutineSQLStore(t, state)
			ref := contracts.ArtifactHashRef{URI: "artifact:result", SHA256: strings.Repeat("a", 64)}
			verification := contracts.Verification{Verdict: "verified", Checks: []contracts.CheckEvidence{
				{Check: "check", Passed: true, Evidence: []contracts.ArtifactHashRef{ref}},
			}}
			_, err := store.Verify(context.Background(), assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "verifier", Role: "verifier"}, handoffID, verification, now)
			if failOutbox {
				if err == nil {
					t.Fatal("expected injected outbox error")
				}
				if state.commits != 0 || state.rollbacks < 1 {
					t.Fatalf("commits=%d rollbacks=%d", state.commits, state.rollbacks)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if state.commits != 1 {
				t.Fatalf("commits=%d", state.commits)
			}
			assertEvents(t, state, "handoff_result:"+handoffID, "routine_result:routine:"+scheduled.Format(time.RFC3339))
		})
	}
}

func TestSQLClaimCommitsHandoffAndRoutineResultsTogether(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	scheduled := now.Add(-time.Minute).Truncate(time.Second)
	handoffID := "h_claim"
	state := handoffTestState(t, "uncertain", scheduled, &handoffID)
	state.deadline = now
	state.offer = mustTestOfferJSON(now)
	state.occurrences[0].Deadline = now
	store := newRoutineSQLStore(t, state)
	claim := contracts.WorkerClaim{DaguDAG: "dag", DaguRunID: handoffID, WorkerID: "worker", OutputRefs: []contracts.ArtifactHashRef{}}
	_, err := store.Claim(context.Background(), assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "worker-device", Role: "worker"},
		handoffID, claim, assistant.RunObservation{Found: true, WorkerID: "worker", Status: "succeeded"}, now)
	if !errors.Is(err, assistant.ErrDeadlineExpired) {
		t.Fatalf("claim at deadline err = %v, want ErrDeadlineExpired", err)
	}
	if state.commits != 1 {
		t.Fatalf("commits=%d", state.commits)
	}
	assertEvents(t, state, "handoff_result:"+handoffID, "routine_result:routine:"+scheduled.Format(time.RFC3339))
}

func TestSQLCancelPreDispatchAndIssuedTicketConflict(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	scheduled := now.Add(-time.Minute).Truncate(time.Second)
	handoffID := "h_cancel"
	state := handoffTestState(t, "accepted", scheduled, &handoffID)
	store := newRoutineSQLStore(t, state)
	got, err := store.Cancel(context.Background(), assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "device"}, handoffID, now)
	if err != nil || got.State != "cancelled" {
		t.Fatalf("handoff=%+v err=%v", got, err)
	}
	if len(state.events) != 1 || state.events[0] != "routine_result:routine:"+scheduled.Format(time.RFC3339) {
		t.Fatalf("events=%v", state.events)
	}
	if state.occurrences[0].State != "skipped" {
		t.Fatalf("occurrence=%+v", state.occurrences[0])
	}

	issued := handoffTestState(t, "uncertain", scheduled, &handoffID)
	store = newRoutineSQLStore(t, issued)
	if _, err := store.Cancel(context.Background(), assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "device"}, handoffID, now); !errors.Is(err, assistant.ErrInvalidTransition) {
		t.Fatalf("issued cancellation err=%v", err)
	}
	if issued.commits != 0 || issued.rollbacks < 1 {
		t.Fatalf("commits=%d rollbacks=%d", issued.commits, issued.rollbacks)
	}
}

func TestSQLCreateAndUpdateRoutineVersionConflict(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC).Truncate(time.Second)
	definition := testRoutineDefinition()
	state := &routineSQLState{}
	store := newRoutineSQLStore(t, state)
	created, err := store.CreateRoutine(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, definition, now)
	if err != nil || created.Version != 1 {
		t.Fatalf("created=%+v err=%v", created, err)
	}
	updated, err := store.UpdateRoutine(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, created.RoutineID, 1, definition, now.Add(24*time.Hour))
	if err != nil || updated.Version != 2 {
		t.Fatalf("updated=%+v err=%v", updated, err)
	}
	if _, err := store.UpdateRoutine(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, created.RoutineID, 1, definition, now.Add(48*time.Hour)); !errors.Is(err, assistant.ErrVersionConflict) {
		t.Fatalf("version conflict err=%v", err)
	}
}

func TestSQLMaterializeAndPrepareOccurrencePolicies(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	definition := testRoutineDefinition()
	rawDefinition, err := json.Marshal(definition)
	if err != nil { t.Fatal(err) }
	scheduled := now.Add(-2 * time.Minute).Truncate(time.Second)
	state := &routineSQLState{
		routineID: "routine", activeVersion: 1, cursor: time.Date(2026, 12, 2, 8, 59, 0, 0, time.UTC),
		versions: []routineSQLVersion{{version: 1, effective: time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC), definition: string(rawDefinition)}},
	}
	store := newRoutineSQLStore(t, state)
	created, err := store.Materialize(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, "routine", now)
	if err != nil || len(created) == 0 {
		t.Fatalf("materialized=%v err=%v", created, err)
	}

	for _, test := range []struct {
		name string
		policy string
		primaryAvailable bool
		wantState, wantReason string
	}{
		{name: "worker_fail", policy: "fail", wantState: "failed", wantReason: "worker_unavailable"},
		{name: "worker_defer", policy: "defer", wantState: "deferred", wantReason: "worker_unavailable"},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := definition
			d.OverlapPolicy = "queue"
			d.WorkerUnavailablePolicy = test.policy
			jsonDefinition, _ := json.Marshal(d)
			occState := &routineSQLState{routineID: "routine", activeVersion: 1,
				versions: []routineSQLVersion{{version: 1, definition: string(jsonDefinition)}},
				occurrences: []contracts.Occurrence{{OwnerID: "owner", RoutineID: "routine", Version: 1, ScheduledFor: scheduled, Deadline: now.Add(time.Hour), State: "scheduled"}}}
			occStore := newRoutineSQLStore(t, occState)
			occ, err := occStore.PrepareOccurrence(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, "routine", scheduled, test.primaryAvailable, false, now)
			if err != nil || occ.State != test.wantState || occ.Reason != test.wantReason {
				t.Fatalf("occurrence=%+v err=%v", occ, err)
			}
		})
	}
	t.Run("deferred occurrence recovers", func(t *testing.T) {
		deferredDefinition := definition
		deferredDefinition.WorkerUnavailablePolicy = "defer"
		deferredJSON, _ := json.Marshal(deferredDefinition)
		deferredState := &routineSQLState{routineID: "routine", activeVersion: 1,
			versions: []routineSQLVersion{{version: 1, definition: string(deferredJSON)}},
			occurrences: []contracts.Occurrence{{OwnerID: "owner", RoutineID: "routine", Version: 1, ScheduledFor: scheduled, Deadline: now.Add(time.Hour), State: "scheduled"}}}
		deferredStore := newRoutineSQLStore(t, deferredState)
		first, err := deferredStore.PrepareOccurrence(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, "routine", scheduled, false, false, now)
		if err != nil || first.State != "deferred" { t.Fatalf("first prepare = %+v, %v", first, err) }
		second, err := deferredStore.PrepareOccurrence(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, "routine", scheduled, true, false, now.Add(time.Minute))
		if err != nil || second.HandoffID == nil || second.State != "scheduled" {
			t.Fatalf("recovered prepare = %+v, %v", second, err)
		}
	})
	fallback := "fallback"
	fallbackDefinition := definition
	fallbackDefinition.WorkerUnavailablePolicy = "fallback"
	fallbackDefinition.PermittedFallback = &fallback
	fallbackJSON, _ := json.Marshal(fallbackDefinition)
	fallbackState := &routineSQLState{routineID: "routine", activeVersion: 1,
		versions: []routineSQLVersion{{version: 1, definition: string(fallbackJSON)}},
		occurrences: []contracts.Occurrence{{OwnerID: "owner", RoutineID: "routine", Version: 1, ScheduledFor: scheduled, Deadline: now.Add(time.Hour), State: "scheduled"}}}
	fallbackStore := newRoutineSQLStore(t, fallbackState)
	fallbackOccurrence, err := fallbackStore.PrepareOccurrence(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, "routine", scheduled, false, true, now)
	if err != nil || fallbackOccurrence.HandoffID == nil {
		t.Fatalf("fallback occurrence=%+v err=%v", fallbackOccurrence, err)
	}
}

func TestSQLMaterializeRunOnceIsNewestDuePerVersion(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	v1 := testRoutineDefinition()
	v1.Schedule = "daily 09:00"
	v1.MissedRunPolicy = "run_once"
	v1.DeadlineSeconds = 86400
	v2 := testRoutineDefinition()
	v2.Schedule = "daily 10:00"
	v2.MissedRunPolicy = "skip"
	v1JSON, err := json.Marshal(v1)
	if err != nil {
		t.Fatal(err)
	}
	v2JSON, err := json.Marshal(v2)
	if err != nil {
		t.Fatal(err)
	}
	state := &routineSQLState{
		routineID: "routine",
		activeVersion: 2,
		cursor: time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC),
		versions: []routineSQLVersion{
			{version: 1, effective: time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC), definition: string(v1JSON)},
			{version: 2, effective: time.Date(2026, 12, 2, 9, 30, 0, 0, time.UTC), definition: string(v2JSON)},
		},
	}
	store := newRoutineSQLStore(t, state)
	created, err := store.Materialize(ctx, assistant.DeviceIdentity{OwnerID: "owner"}, "routine", now)
	if err != nil {
		t.Fatal(err)
	}
	states := make(map[int64]contracts.Occurrence)
	for _, occurrence := range created {
		states[occurrence.Version] = occurrence
	}
	if got := states[1]; got.State != "scheduled" {
		t.Fatalf("v1 run_once slot = %+v, want scheduled", got)
	}
	if got := states[2]; got.State != "skipped" {
		t.Fatalf("v2 skip slot = %+v, want skipped", got)
	}
}

func TestSQLFallbackWorkerCanClaimSelectedHandoff(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	definition := testRoutineDefinition()
	fallback := "fallback"
	definition.WorkerUnavailablePolicy, definition.PermittedFallback = "fallback", &fallback
	raw, _ := json.Marshal(definition)
	scheduled := now
	state := &routineSQLState{routineID: "routine", activeVersion: 1,
		versions: []routineSQLVersion{{version: 1, definition: string(raw)}},
		occurrences: []contracts.Occurrence{{OwnerID: "owner", RoutineID: "routine", Version: 1, ScheduledFor: scheduled, Deadline: now.Add(time.Hour), State: "scheduled"}}}
	store := newRoutineSQLStore(t, state)
	identity := assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "device", Role: "user"}
	occurrence, err := store.PrepareOccurrence(context.Background(), identity, "routine", scheduled, false, true, now)
	if err != nil || occurrence.HandoffID == nil { t.Fatalf("prepare = %+v, %v", occurrence, err) }
	ticket, err := store.BeginDispatch(context.Background(), identity, *occurrence.HandoffID, now, nil)
	if err != nil { t.Fatal(err) }
	handoff, err := store.Observe(context.Background(), identity, ticket, assistant.RunObservation{Found: true, WorkerID: "fallback", Status: "running"}, now)
	if err != nil { t.Fatal(err) }
	worker := assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "worker-device", Role: "worker"}
	claim := contracts.WorkerClaim{DaguDAG: handoff.DaguDAG, DaguRunID: handoff.DaguRunID, WorkerID: "worker", OutputRefs: []contracts.ArtifactHashRef{}}
	if _, err := store.Claim(context.Background(), worker, handoff.HandoffID, claim, assistant.RunObservation{Found: true, WorkerID: "worker", Status: "succeeded"}, now); !errors.Is(err, assistant.ErrRunMismatch) {
		t.Fatalf("primary worker claim error = %v", err)
	}
	claim.WorkerID = "fallback"
	if _, err := store.Claim(context.Background(), worker, handoff.HandoffID, claim, assistant.RunObservation{Found: true, WorkerID: "fallback", Status: "succeeded"}, now); err != nil {
		t.Fatalf("fallback worker claim error = %v", err)
	}
}

func TestSQLPrepareOccurrenceCancelPreviousExternalRunFence(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	scheduled := now.Add(-time.Minute).Truncate(time.Second)
	definition := testRoutineDefinition()
	definition.OverlapPolicy = "cancel_previous"
	raw, _ := json.Marshal(definition)
	priorHandoff := "h_prior"
	state := &routineSQLState{handoffID: priorHandoff, state: "uncertain", dag: "dag", runID: priorHandoff,
		routineID: "routine", activeVersion: 1,
		versions: []routineSQLVersion{{version: 1, definition: string(raw)}},
		occurrences: []contracts.Occurrence{
			{OwnerID: "owner", RoutineID: "routine", Version: 1, ScheduledFor: scheduled.Add(-time.Hour), Deadline: now.Add(time.Hour), State: "uncertain", HandoffID: &priorHandoff},
			{OwnerID: "owner", RoutineID: "routine", Version: 1, ScheduledFor: scheduled, Deadline: now.Add(time.Hour), State: "scheduled"},
		}}
	store := newRoutineSQLStore(t, state)
	store.SetDaguReconciler(testSQLReconciler{observation: assistant.RunObservation{Found: false}})
	occ, err := store.PrepareOccurrence(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, "routine", scheduled, true, false, now)
	if err != nil || occ.State != "deferred" || occ.Reason != "external_run_pending" {
		t.Fatalf("occurrence=%+v err=%v", occ, err)
	}
	if len(state.events) != 0 {
		t.Fatalf("events=%v", state.events)
	}
}

func TestSQLSweepCompletesExpiredRows(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	state := &routineSQLState{handoffID: "h_sweep", offer: mustTestOfferJSON(now.Add(-time.Hour).Truncate(time.Second)),
		state: "accepted", dag: "dag", runID: "h_sweep", route: "route", deadline: now.Add(-time.Hour).Truncate(time.Second),
		occurrences: []contracts.Occurrence{}}
	store := newRoutineSQLStore(t, state)
	if err := store.Sweep(context.Background(), assistant.DeviceIdentity{OwnerID: "owner"}, now); err != nil {
		t.Fatal(err)
	}
	if state.commits != 1 {
		t.Fatalf("commits=%d", state.commits)
	}
}

type testSQLReconciler struct{ observation assistant.RunObservation }
func (r testSQLReconciler) Lookup(context.Context, assistant.RunKey) (assistant.RunObservation, error) {
	return r.observation, nil
}
func (r testSQLReconciler) Available(context.Context, string) (bool, error) { return true, nil }
func (r testSQLReconciler) Enqueue(context.Context, assistant.RunKey, string, contracts.HandoffOffer) (assistant.RunObservation, error) {
	return r.observation, nil
}

func testSQLHandoffOffer(deadline time.Time) contracts.HandoffOffer {
	return contracts.HandoffOffer{HandoffTemplate: contracts.HandoffTemplate{ContractVersion: "1", DaguDAG: "dag", AllowedTools: []string{"tool"}, AllowedDestinations: []string{"destination"}, AcceptanceChecks: []string{"check"}},
		ClientRequestID: "request", TaskID: "task", Deadline: deadline.UTC().Truncate(time.Second)}
}

func testRoutineDefinition() contracts.RoutineDefinition {
	return contracts.RoutineDefinition{
		Timezone: "UTC", Schedule: "daily 09:00", DeadlineSeconds: 600,
		MissedRunPolicy: "run_once", OverlapPolicy: "queue", WorkerUnavailablePolicy: "defer",
		HandoffTemplate: contracts.HandoffTemplate{ContractVersion: "1", DaguDAG: "dag", AllowedTools: []string{"tool"}, AllowedDestinations: []string{"destination"}, AcceptanceChecks: []string{"check"}},
	}
}

func handoffTestState(t *testing.T, stateName string, scheduled time.Time, handoffID *string) *routineSQLState {
	t.Helper()
	offer := testSQLHandoffOffer(time.Now().UTC().Add(time.Hour).Truncate(time.Second))
	raw, err := json.Marshal(offer)
	if err != nil { t.Fatal(err) }
	state := &routineSQLState{handoffID: *handoffID, requestHash: "hash", offer: string(raw), state: stateName, deadline: offer.Deadline,
		dag: "dag", runID: *handoffID, route: "route", selectedWorker: "worker"}
	state.occurrences = []contracts.Occurrence{{OwnerID: "owner", RoutineID: "routine", Version: 1, ScheduledFor: scheduled,
		Deadline: time.Now().UTC().Add(time.Hour).Truncate(time.Second), State: "scheduled", HandoffID: handoffID}}
	return state
}

func mustTestOfferJSON(deadline time.Time) string {
	raw, _ := json.Marshal(testSQLHandoffOffer(deadline))
	return string(raw)
}

func assertEvents(t *testing.T, state *routineSQLState, expected ...string) {
	t.Helper()
	if len(state.events) != len(expected) {
		t.Fatalf("events=%v, want %v", state.events, expected)
	}
	for index := range expected {
		if state.events[index] != expected[index] {
			t.Fatalf("events=%v, want %v", state.events, expected)
		}
	}
}

func TestSQLHandoffDeadlineTransitions(t *testing.T) {
	expired, invalid := assistant.ErrDeadlineExpired, assistant.ErrInvalidTransition
	for _, tc := range []struct {
		op, initial, want string
		err error
	}{
		{"dispatch","accepted","expired",expired}, {"dispatch","uncertain","expired",expired}, {"dispatch","dispatched","expired",expired},
		{"dispatch","verified","verified",nil}, {"dispatch","verification_failed","verification_failed",nil},
		{"dispatch","cancelled","cancelled",nil}, {"dispatch","expired","expired",nil},
		{"cancel","accepted","expired",expired}, {"cancel","cancelled","cancelled",invalid},
		{"claim","dispatched","expired",expired}, {"claim","uncertain","expired",expired},
		{"claim","cancelled","cancelled",invalid}, {"claim","verified","verified",invalid}, {"claim","accepted","accepted",invalid},
		{"claim replay","worker_claimed","worker_claimed",nil},
		{"verify","worker_claimed","expired",expired}, {"non-verifier","worker_claimed","worker_claimed",assistant.ErrForbidden},
		{"self-verify","worker_claimed","worker_claimed",invalid}, {"verify","cancelled","cancelled",invalid},
		{"verify","accepted","accepted",invalid}, {"verify","dispatched","dispatched",invalid}, {"verify replay","verified","verified",nil},
		{"observe found","uncertain","dispatched",nil}, {"observe missing","uncertain","uncertain",nil},
		{"observe empty status","uncertain","uncertain",assistant.ErrRunMismatch},
	} {
		t.Run(tc.op+"/"+tc.initial, func(t *testing.T) {
			ctx := context.Background()
			id := "h_late"
			scheduled := time.Now().UTC().Truncate(time.Second)
			state := handoffTestState(t, tc.initial, scheduled, &id)
			store := newRoutineSQLStore(t, state)
			late := state.deadline.Add(time.Second)
			identity := assistant.DeviceIdentity{OwnerID:"owner", DeviceID:"device", Role:"worker"}
			claim := contracts.WorkerClaim{DaguDAG:"dag", DaguRunID:id, WorkerID:"worker"}
			verification := contracts.Verification{Verdict:"verified"}
			if tc.initial == "worker_claimed" || tc.op == "verify replay" {
				raw, err := json.Marshal(claim); if err != nil { t.Fatal(err) }
				state.claim, state.claimDevice = string(raw), identity.DeviceID
			}
			var err error
			switch tc.op {
			case "dispatch":
				var ticket assistant.DispatchTicket
				ticket, err = store.BeginDispatch(ctx, identity, id, late, nil)
				if ticket.MayPost { t.Fatal("late ticket permits posting") }
			case "cancel":
				_, err = store.Cancel(ctx, identity, id, late)
			case "claim", "claim replay":
				_, err = store.Claim(ctx, identity, id, claim, assistant.RunObservation{Found:true, WorkerID:"worker", Status:"succeeded"}, late)
			case "observe found", "observe missing", "observe empty status":
				state.occurrences[0].State = "uncertain"
				h, readErr := store.GetHandoff(ctx, identity, id); if readErr != nil { t.Fatal(readErr) }
				observation := assistant.RunObservation{Found:tc.op != "observe missing"}
				if tc.op == "observe found" { observation.Status = "running" }
				_, err = store.Observe(ctx, identity, assistant.DispatchTicket{Handoff:h}, observation, late)
			default:
				if tc.op != "non-verifier" { identity.Role = "verifier" }
				if tc.op != "self-verify" { identity.DeviceID = "reviewer" }
				if tc.op == "verify replay" {
					raw, err := json.Marshal(verification); if err != nil { t.Fatal(err) }
					state.verification, state.verifierDevice = string(raw), identity.DeviceID
				}
				_, err = store.Verify(ctx, identity, id, verification, late)
			}
			if !errors.Is(err, tc.err) || state.state != tc.want { t.Fatalf("state=%s err=%v, want %s %v", state.state, err, tc.want, tc.err) }
			wantOccurrence := "scheduled"
			if tc.err == expired {
				if state.commits != 1 { t.Fatalf("commits=%d", state.commits) }
				assertEvents(t, state, "handoff_result:"+id, "routine_result:routine:"+scheduled.Format(time.RFC3339))
				wantOccurrence = "expired"
			} else {
				assertEvents(t, state)
				if strings.HasPrefix(tc.op, "observe") { wantOccurrence = tc.want }
			}
			if got := state.occurrences[0].State; got != wantOccurrence { t.Fatalf("occurrence=%s, want %s", got, wantOccurrence) }
		})
	}
}
