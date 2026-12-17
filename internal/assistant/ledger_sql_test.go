package assistant_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type fakeLedgerState struct {
	mu                  sync.Mutex
	nextRev             int64
	nextOutbox          int64
	ledgerEpoch         string
	claims              map[string]*fakeClaimRow
	revisions           []fakeRevisionRow
	tombstones          map[string]fakeTombstoneRow
	conflicts           map[string]*fakeConflictRow
	receipts            map[string]fakeReceiptRow
	cursors             map[string]int64
	audits              []fakeAuditRow
	outbox              []fakeDeviceOutboxRow
	outboxAcks          map[string]bool
	sequenceLast        int64
	sequenceCalled      bool
	revisionInsertError error
	syncLimit           int64
}

type fakeClaimRow struct {
	memoryID, ownerID, schemaVersion, recordType, scope, subject string
	currentRevision                                              int64
	claimStatus, verificationState, dataClass                    string
	allowedPurposes, permittedRoutes, tags                       string
	pinned                                                       bool
	contentType                                                  string
	contentBody, contentJSON                                     any
	artifactRefs                                                 string
	actor, sourceDeviceID, sourceType, sourceID                  string
	imported                                                     bool
	sourceSentAt                                                 any
	sourceTimezone                                               string
	eventAt, validFrom, validTo, dueAt, completedAt              any
	recordedAt                                                   time.Time
	supersedesID, correctionReason                               string
	searchTokens                                                 string
	forgottenAt                                                  any
}

type fakeRevisionRow struct {
	serverRevision                                             int64
	memoryID, ownerID, schemaVersion, operation                string
	baseRevision                                               int64
	priorRevision                                              any
	deviceID, clientMutationID, payloadSHA256                  string
	recordType, scope, subject, claimStatus, verificationState string
	dataClass, allowedPurposes, permittedRoutes, tags          string
	pinned                                                     bool
	contentType                                                string
	contentBody, contentJSON                                   any
	artifactRefs                                               string
	actor, sourceDeviceID, sourceType, sourceID                string
	imported                                                   bool
	sourceSentAt                                               any
	sourceTimezone                                             string
	eventAt, validFrom, validTo, dueAt, completedAt            any
	recordedAt                                                 time.Time
	supersedesID, correctionReason                             string
}

type fakeTombstoneRow struct {
	memoryID, ownerID, deviceID, clientMutationID string
	forgetRevision                                int64
	deletedAt                                     time.Time
}

type fakeConflictRow struct {
	conflictID, memoryID, ownerID, deviceID, clientMutationID, payloadSHA256, proposedPayload, status, resolutionNote string
	baseRevision, currentRevision                                                                                     int64
	resolvedRevision, resolvedAt                                                                                      any
	createdAt                                                                                                         time.Time
}

type fakeReceiptRow struct {
	deviceID, clientMutationID, payloadSHA256, outcome, memoryID, conflictID string
	serverRevision                                                           int64
	recordedAt                                                               time.Time
}

type fakeAuditRow struct {
	auditID, requestID, ownerID, actor, deviceID, purpose, modelRoute, queryParams, suppliedRevisions string
	excludedCount                                                                                     int64
	recordedAt                                                                                        time.Time
}

type fakeDeviceOutboxRow struct {
	eventSeq                                                                             int64
	eventID, ownerID, targetDeviceID, originKind, sourceLabel, relatedMemID, relatedTask string
	relatedRev                                                                           int64
	payload                                                                              string
	createdAt                                                                            time.Time
}

type fakeLedgerDriver struct{ state *fakeLedgerState }
type fakeLedgerConn struct {
	state       *fakeLedgerState
	openCursor  bool
	epochLocked bool
}

type ledgerCursor struct {
	driver.Rows
	conn *fakeLedgerConn
}

func (r *ledgerCursor) Close() error {
	r.conn.openCursor = false
	return r.Rows.Close()
}

type fakeLedgerTx struct{ conn *fakeLedgerConn }

func (d *fakeLedgerDriver) Open(_ string) (driver.Conn, error) {
	return &fakeLedgerConn{state: d.state}, nil
}

func (c *fakeLedgerConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}
func (c *fakeLedgerConn) Close() error              { return nil }
func (c *fakeLedgerConn) Begin() (driver.Tx, error) { return &fakeLedgerTx{conn: c}, nil }
func (c *fakeLedgerConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &fakeLedgerTx{conn: c}, nil
}
func (t *fakeLedgerTx) Commit() error   { t.conn.epochLocked = false; return nil }
func (t *fakeLedgerTx) Rollback() error { t.conn.epochLocked = false; return nil }

func (c *fakeLedgerConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.openCursor {
		return nil, errors.New("query while cursor open")
	}
	rows, err := c.query(query, args)
	if err != nil {
		return nil, err
	}
	c.openCursor = true
	return &ledgerCursor{Rows: rows, conn: c}, nil
}

func (c *fakeLedgerConn) query(query string, args []driver.NamedValue) (driver.Rows, error) {
	q := strings.Join(strings.Fields(query), " ")
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	if q == "SELECT ledger_epoch FROM memory_ledger_meta WHERE singleton_id = 1 FOR UPDATE" {
		c.epochLocked = true
	}
	if strings.HasPrefix(q, "INSERT INTO memory_revisions") {
		if !c.epochLocked {
			return nil, errors.New("revision insert before epoch lock")
		}
		if c.state.revisionInsertError != nil {
			return nil, c.state.revisionInsertError
		}
	}
	switch {
	case strings.HasPrefix(q, "SELECT memory_id, owner_id, scope, subject, COALESCE(content_body, ''), tags, data_class, permitted_routes"):
		return &fakeRows{cols: []string{"memory_id", "owner_id", "scope", "subject", "content_body", "tags", "data_class", "permitted_routes"}}, nil
	case strings.Contains(q, "FROM memory_tags"):
		if strings.Contains(q, "SELECT tag_id, visibility, archived_at") {
			return &fakeRows{cols: []string{"tag_id", "visibility", "archived_at"}}, nil
		}
		if strings.Contains(q, "SELECT slug FROM memory_tags") {
			return &fakeRows{cols: []string{"slug"}}, nil
		}
		return &fakeRows{cols: []string{"tag_id"}}, nil
	case strings.Contains(q, "FROM memory_claim_tags"):
		return &fakeRows{cols: []string{"count"}, data: [][]driver.Value{{int64(0)}}}, nil
	case strings.HasPrefix(q, "SELECT status FROM memory_conflicts"):
		rows := &fakeRows{cols: []string{"status"}}
		if cf := c.state.conflicts[args[0].Value.(string)]; cf != nil && cf.memoryID == args[1].Value && cf.ownerID == args[2].Value {
			rows.data = [][]driver.Value{{cf.status}}
		}
		return rows, nil
	case strings.Contains(q, "SELECT last_value, is_called FROM memory_revisions_server_revision_seq"):
		return &fakeRows{cols: []string{"last_value", "is_called"}, data: [][]driver.Value{{c.state.sequenceLast, c.state.sequenceCalled}}}, nil

	case strings.Contains(q, "SELECT e.event_seq, e.event_id"):
		rows := make([][]driver.Value, 0, len(c.state.outbox))
		for _, ev := range c.state.outbox {
			rows = append(rows, []driver.Value{ev.eventSeq, ev.eventID, ev.ownerID, ev.targetDeviceID, ev.originKind, ev.sourceLabel, ev.relatedMemID, ev.relatedRev, ev.relatedTask, ev.payload, ev.createdAt, false})
		}
		return &fakeRows{cols: []string{"event_seq", "event_id", "owner_id", "target_device_id", "origin_kind", "source_label", "related_memory_id", "related_revision", "related_task_id", "payload", "created_at", "acked"}, data: rows}, nil

	case strings.Contains(q, "SELECT forgotten_at IS NOT NULL, claim_status, current_revision FROM memory_claims"):
		id := args[1].Value.(string)
		cl, ok := c.state.claims[id]
		if !ok {
			return &fakeRows{cols: []string{"forgotten", "claim_status", "current_revision"}}, nil
		}
		return &fakeRows{cols: []string{"forgotten", "claim_status", "current_revision"}, data: [][]driver.Value{{cl.forgottenAt != nil, cl.claimStatus, cl.currentRevision}}}, nil

	case strings.Contains(q, "FROM memory_claims WHERE owner_id=$1 ORDER BY memory_id"):
		rows := make([][]driver.Value, 0)
		for _, cl := range c.state.claims {
			if args[0].Value == cl.ownerID {
				rows = append(rows, claimToRowValues(*cl))
			}
		}
		return &fakeRows{cols: claimColumns(), data: rows}, nil
	case strings.Contains(q, "FROM memory_revisions WHERE owner_id=$1 ORDER BY server_revision"):
		return &fakeRows{cols: revisionColumns()}, nil
	case strings.Contains(q, "FROM memory_tombstones WHERE owner_id=$1 ORDER BY memory_id"):
		return &fakeRows{cols: []string{"memory_id", "owner_id", "forget_revision", "device_id", "client_mutation_id", "deleted_at"}}, nil
	case strings.Contains(q, "FROM memory_conflicts WHERE owner_id=$1 ORDER BY conflict_id"):
		return &fakeRows{cols: []string{"conflict_id", "memory_id", "owner_id", "base_revision", "current_revision", "device_id", "client_mutation_id", "payload_sha256", "proposed_payload", "status", "resolved_revision", "resolution_note", "created_at", "resolved_at"}}, nil
	case strings.Contains(q, "SELECT ledger_epoch FROM memory_ledger_meta"):
		if c.state.ledgerEpoch == "" {
			return &fakeRows{cols: []string{"ledger_epoch"}}, nil
		}
		return &fakeRows{cols: []string{"ledger_epoch"}, data: [][]driver.Value{{c.state.ledgerEpoch}}}, nil

	case strings.Contains(q, "COALESCE(MAX(server_revision), 0)"):
		ownerID := args[0].Value.(string)
		latest := int64(0)
		for _, revision := range c.state.revisions {
			if revision.ownerID == ownerID && revision.serverRevision > latest {
				latest = revision.serverRevision
			}
		}
		return &fakeRows{cols: []string{"coalesce"}, data: [][]driver.Value{{latest}}}, nil

	case strings.Contains(q, "FROM memory_mutation_receipts"):
		key := args[0].Value.(string) + "|" + args[1].Value.(string)
		rec, ok := c.state.receipts[key]
		if !ok {
			return &fakeRows{cols: []string{"payload_sha256", "outcome", "memory_id", "server_revision", "conflict_id", "recorded_at"}}, nil
		}
		return &fakeRows{
			cols: []string{"payload_sha256", "outcome", "memory_id", "server_revision", "conflict_id", "recorded_at"},
			data: [][]driver.Value{{rec.payloadSHA256, rec.outcome, rec.memoryID, rec.serverRevision, rec.conflictID, rec.recordedAt}},
		}, nil

	case strings.Contains(q, "SELECT memory_id FROM memory_tombstones"):
		id := args[0].Value.(string)
		if _, ok := c.state.tombstones[id]; !ok {
			return &fakeRows{cols: []string{"memory_id"}}, nil
		}
		return &fakeRows{cols: []string{"memory_id"}, data: [][]driver.Value{{id}}}, nil

	case strings.Contains(q, "SELECT owner_id FROM memory_claims WHERE memory_id ="):
		id := args[0].Value.(string)
		cl, ok := c.state.claims[id]
		if !ok {
			return &fakeRows{cols: []string{"owner_id"}}, nil
		}
		return &fakeRows{cols: []string{"owner_id"}, data: [][]driver.Value{{cl.ownerID}}}, nil

	case strings.Contains(q, "SELECT owner_id, current_revision, forgotten_at FROM memory_claims"):
		id := args[0].Value.(string)
		cl, ok := c.state.claims[id]
		if !ok {
			return &fakeRows{cols: []string{"owner_id", "current_revision", "forgotten_at"}}, nil
		}
		return &fakeRows{
			cols: []string{"owner_id", "current_revision", "forgotten_at"},
			data: [][]driver.Value{{cl.ownerID, cl.currentRevision, cl.forgottenAt}},
		}, nil

	case strings.Contains(q, "SELECT forgotten_at IS NOT NULL, claim_status, current_revision FROM memory_claims"):
		if len(args) != 2 {
			return nil, fmt.Errorf("claim status args=%d", len(args))
		}
		cl, ok := c.state.claims[args[1].Value.(string)]
		if !ok {
			return &fakeRows{cols: []string{"forgotten", "claim_status", "current_revision"}}, nil
		}
		return &fakeRows{
			cols: []string{"forgotten", "claim_status", "current_revision"},
			data: [][]driver.Value{{cl.forgottenAt != nil, cl.claimStatus, cl.currentRevision}},
		}, nil

	case strings.Contains(q, "SELECT owner_id, current_revision, record_type, scope, verification_state, data_class, forgotten_at"):
		id := args[0].Value.(string)
		cl, ok := c.state.claims[id]
		if !ok {
			return &fakeRows{cols: []string{"owner_id", "current_revision", "record_type", "scope", "verification_state", "data_class", "forgotten_at"}}, nil
		}
		return &fakeRows{
			cols: []string{"owner_id", "current_revision", "record_type", "scope", "verification_state", "data_class", "forgotten_at"},
			data: [][]driver.Value{{cl.ownerID, cl.currentRevision, cl.recordType, cl.scope, cl.verificationState, cl.dataClass, cl.forgottenAt}},
		}, nil

	case strings.HasPrefix(q, "INSERT INTO memory_revisions") && strings.Contains(q, "'forget'"):
		c.state.nextRev++
		rev := fakeRevisionRow{
			serverRevision:    c.state.nextRev,
			memoryID:          args[0].Value.(string),
			ownerID:           args[1].Value.(string),
			schemaVersion:     args[2].Value.(string),
			operation:         "forget",
			baseRevision:      args[3].Value.(int64),
			priorRevision:     args[4].Value,
			deviceID:          args[5].Value.(string),
			clientMutationID:  args[6].Value.(string),
			payloadSHA256:     args[7].Value.(string),
			recordType:        args[8].Value.(string),
			scope:             args[9].Value.(string),
			claimStatus:       "forgotten",
			verificationState: args[10].Value.(string),
			dataClass:         args[11].Value.(string),
			contentType:       "application/x-tombstone",
			allowedPurposes:   "[]",
			permittedRoutes:   "[]",
			tags:              "[]",
			artifactRefs:      "[]",
			actor:             args[12].Value.(string),
			sourceDeviceID:    args[13].Value.(string),
			sourceType:        "forget_request",
			recordedAt:        args[14].Value.(time.Time),
		}
		c.state.revisions = append(c.state.revisions, rev)
		return &fakeRows{cols: []string{"server_revision"}, data: [][]driver.Value{{rev.serverRevision}}}, nil

	case strings.HasPrefix(q, "INSERT INTO memory_revisions"):
		c.state.nextRev++
		rev := fakeRevisionRow{
			serverRevision:    c.state.nextRev,
			memoryID:          args[0].Value.(string),
			ownerID:           args[1].Value.(string),
			schemaVersion:     args[2].Value.(string),
			operation:         args[3].Value.(string),
			baseRevision:      args[4].Value.(int64),
			priorRevision:     args[5].Value,
			deviceID:          args[6].Value.(string),
			clientMutationID:  args[7].Value.(string),
			payloadSHA256:     args[8].Value.(string),
			recordType:        args[9].Value.(string),
			scope:             args[10].Value.(string),
			subject:           args[11].Value.(string),
			claimStatus:       args[12].Value.(string),
			verificationState: args[13].Value.(string),
			dataClass:         args[14].Value.(string),
			allowedPurposes:   args[15].Value.(string),
			permittedRoutes:   args[16].Value.(string),
			tags:              args[17].Value.(string),
			pinned:            args[18].Value.(bool),
			contentType:       args[19].Value.(string),
			contentBody:       args[20].Value,
			contentJSON:       args[21].Value,
			artifactRefs:      args[22].Value.(string),
			actor:             args[23].Value.(string),
			sourceDeviceID:    args[24].Value.(string),
			sourceType:        args[25].Value.(string),
			sourceID:          args[26].Value.(string),
			imported:          args[27].Value.(bool),
			sourceSentAt:      args[28].Value,
			sourceTimezone:    args[29].Value.(string),
			eventAt:           args[30].Value,
			validFrom:         args[31].Value,
			validTo:           args[32].Value,
			dueAt:             args[33].Value,
			completedAt:       args[34].Value,
			recordedAt:        args[35].Value.(time.Time),
			supersedesID:      args[36].Value.(string),
			correctionReason:  args[37].Value.(string),
		}
		c.state.revisions = append(c.state.revisions, rev)
		return &fakeRows{cols: []string{"server_revision"}, data: [][]driver.Value{{rev.serverRevision}}}, nil

	case strings.Contains(q, "FROM memory_revisions") && strings.Contains(q, "server_revision >"):
		ownerID := args[0].Value.(string)
		since := args[1].Value.(int64)
		c.state.syncLimit = args[2].Value.(int64)
		if c.state.syncLimit > 1001 {
			return nil, fmt.Errorf("unbounded revision LIMIT %d", c.state.syncLimit)
		}
		lim := int(c.state.syncLimit)
		rows := make([][]driver.Value, 0)
		for _, r := range c.state.revisions {
			if r.ownerID == ownerID && r.serverRevision > since {
				rows = append(rows, revisionToRowValues(r))
				if len(rows) >= lim {
					break
				}
			}
		}
		return &fakeRows{cols: revisionColumns(), data: rows}, nil

	case strings.Contains(q, "FROM memory_tombstones") && strings.Contains(q, "forget_revision >"):
		ownerID := args[0].Value.(string)
		since := args[1].Value.(int64)
		upto := args[2].Value.(int64)
		rows := make([][]driver.Value, 0)
		for _, tb := range c.state.tombstones {
			if tb.ownerID == ownerID && tb.forgetRevision > since && tb.forgetRevision <= upto {
				rows = append(rows, []driver.Value{tb.memoryID, tb.ownerID, tb.forgetRevision, tb.deviceID, tb.clientMutationID, tb.deletedAt})
			}
		}
		return &fakeRows{cols: []string{"memory_id", "owner_id", "forget_revision", "device_id", "client_mutation_id", "deleted_at"}, data: rows}, nil

	case strings.Contains(q, "FROM memory_claims") && strings.Contains(q, "WHERE memory_id = $1 AND owner_id = $2"):
		id := args[0].Value.(string)
		ownerID := args[1].Value.(string)
		cl, ok := c.state.claims[id]
		if !ok || cl.ownerID != ownerID {
			return &fakeRows{cols: claimColumns()}, nil
		}
		return &fakeRows{cols: claimColumns(), data: [][]driver.Value{claimToRowValues(*cl)}}, nil

	case strings.Contains(q, "FROM memory_claims") && strings.Contains(q, "forgotten_at IS NULL"):
		ownerID := args[0].Value.(string)
		scope := args[1].Value.(string)
		pinnedOnly := args[2].Value.(bool)
		kw := ""
		if !strings.Contains(q, " AND ($5 = TRUE") && len(args) > 4 {
			kw = strings.ToLower(args[4].Value.(string))
		}
		if strings.Contains(q, " AND ($5 = TRUE") && len(args) > 5 {
			if rawKw, ok := args[5].Value.(string); ok {
				kw = strings.Trim(strings.ToLower(rawKw), "%")
			}
		}
		rows := make([][]driver.Value, 0)
		for _, cl := range c.state.claims {
			if cl.ownerID != ownerID || cl.forgottenAt != nil || cl.claimStatus == "superseded" || cl.claimStatus == "forgotten" {
				continue
			}
			if scope != "" && cl.scope != scope {
				continue
			}
			if pinnedOnly && !cl.pinned {
				continue
			}
			if kw != "" {
				body, _ := cl.contentBody.(string)
				matched := strings.Contains(strings.ToLower(cl.scope+" "+cl.subject+" "+body), kw)
				for _, token := range assistant.TokenizeBilingual(kw) {
					if strings.Contains(" "+cl.searchTokens+" ", " "+token+" ") {
						matched = true
					}
				}
				if !matched {
					continue
				}
			}
			rows = append(rows, claimToRowValues(*cl))
		}
		return &fakeRows{cols: claimColumns(), data: rows}, nil

	case strings.Contains(q, "SELECT last_revision FROM device_sync_cursors"):
		k := args[0].Value.(string) + "|" + args[1].Value.(string)
		v, ok := c.state.cursors[k]
		if !ok {
			return &fakeRows{cols: []string{"last_revision"}}, nil
		}
		return &fakeRows{cols: []string{"last_revision"}, data: [][]driver.Value{{v}}}, nil

	case strings.Contains(q, "FROM memory_retrieval_audit"):
		ownerID := args[0].Value.(string)
		rows := make([][]driver.Value, 0)
		for i := len(c.state.audits) - 1; i >= 0; i-- {
			a := c.state.audits[i]
			if ownerID != "" && a.ownerID != ownerID {
				continue
			}
			rows = append(rows, []driver.Value{a.auditID, a.requestID, a.ownerID, a.actor, a.deviceID, a.purpose, a.modelRoute, a.queryParams, a.suppliedRevisions, a.excludedCount, a.recordedAt})
		}
		return &fakeRows{
			cols: []string{"audit_id", "request_id", "owner_id", "actor", "device_id", "purpose", "model_route", "query_params", "supplied_revisions", "excluded_count", "recorded_at"},
			data: rows,
		}, nil
	}

	return nil, errors.New("unexpected query in fakeLedgerConn: " + q)
}

func (c *fakeLedgerConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.openCursor {
		return nil, errors.New("exec while cursor open")
	}
	q := strings.TrimSpace(query)
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	switch {
	case strings.Contains(q, "UPDATE user_snapshot_slots"):
		return driver.RowsAffected(1), nil
	case strings.HasPrefix(q, "INSERT INTO memory_tags"),
		strings.HasPrefix(q, "DELETE FROM memory_claim_tags"),
		strings.HasPrefix(q, "INSERT INTO memory_claim_tags"):
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO memory_claims"):
		id := args[0].Value.(string)
		c.state.claims[id] = &fakeClaimRow{
			memoryID:          id,
			ownerID:           args[1].Value.(string),
			schemaVersion:     args[2].Value.(string),
			recordType:        args[3].Value.(string),
			scope:             args[4].Value.(string),
			subject:           args[5].Value.(string),
			currentRevision:   0,
			claimStatus:       args[6].Value.(string),
			verificationState: args[7].Value.(string),
			dataClass:         args[8].Value.(string),
			allowedPurposes:   args[9].Value.(string),
			permittedRoutes:   args[10].Value.(string),
			tags:              args[11].Value.(string),
			pinned:            args[12].Value.(bool),
			contentType:       args[13].Value.(string),
			contentBody:       args[14].Value,
			contentJSON:       args[15].Value,
			artifactRefs:      args[16].Value.(string),
			actor:             args[17].Value.(string),
			sourceDeviceID:    args[18].Value.(string),
			sourceType:        args[19].Value.(string),
			sourceID:          args[20].Value.(string),
			imported:          args[21].Value.(bool),
			sourceSentAt:      args[22].Value,
			sourceTimezone:    args[23].Value.(string),
			eventAt:           args[24].Value,
			validFrom:         args[25].Value,
			validTo:           args[26].Value,
			dueAt:             args[27].Value,
			completedAt:       args[28].Value,
			recordedAt:        args[29].Value.(time.Time),
			supersedesID:      args[30].Value.(string),
			correctionReason:  args[31].Value.(string),
			searchTokens:      args[32].Value.(string),
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "UPDATE memory_claims SET current_revision ="):
		rev := args[0].Value.(int64)
		idIdx := 1
		if len(args) >= 4 {
			idIdx = 3
		}
		id := args[idIdx].Value.(string)
		cl := c.state.claims[id]
		cl.currentRevision = rev
		if len(args) >= 4 {
			cl.tags = args[1].Value.(string)
			cl.searchTokens = args[2].Value.(string)
		}
		return driver.RowsAffected(1), nil
	case strings.HasPrefix(q, "UPDATE memory_claims SET") && strings.Contains(q, "search_tokens = $32"):
		cl := c.state.claims[args[32].Value.(string)]
		cl.searchTokens = args[31].Value.(string)
		cl.scope = args[2].Value.(string)
		cl.subject = args[3].Value.(string)
		cl.contentBody = args[13].Value
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "UPDATE memory_claims") && strings.Contains(q, "claim_status = 'forgotten'"):
		rev := args[0].Value.(int64)
		now := args[1].Value.(time.Time)
		id := args[2].Value.(string)
		cl := c.state.claims[id]
		cl.currentRevision = rev
		cl.claimStatus = "forgotten"
		cl.subject = ""
		cl.contentBody = nil
		cl.contentJSON = nil
		cl.artifactRefs = "[]"
		cl.tags = "[]"
		cl.correctionReason = ""
		cl.pinned = false
		cl.forgottenAt = now
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "UPDATE memory_revisions"):
		id := args[0].Value.(string)
		for i := range c.state.revisions {
			if c.state.revisions[i].memoryID == id {
				c.state.revisions[i].subject = ""
				c.state.revisions[i].contentBody = nil
				c.state.revisions[i].contentJSON = nil
				c.state.revisions[i].artifactRefs = "[]"
				c.state.revisions[i].tags = "[]"
				c.state.revisions[i].correctionReason = ""
			}
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO memory_conflicts"):
		id := args[0].Value.(string)
		c.state.conflicts[id] = &fakeConflictRow{
			conflictID:       id,
			memoryID:         args[1].Value.(string),
			ownerID:          args[2].Value.(string),
			baseRevision:     args[3].Value.(int64),
			currentRevision:  args[4].Value.(int64),
			deviceID:         args[5].Value.(string),
			clientMutationID: args[6].Value.(string),
			payloadSHA256:    args[7].Value.(string),
			proposedPayload:  args[8].Value.(string),
			status:           "open",
			createdAt:        args[9].Value.(time.Time),
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "UPDATE memory_conflicts"):
		now := args[0].Value.(time.Time)
		id := args[1].Value.(string)
		for _, cf := range c.state.conflicts {
			if cf.memoryID == id {
				cf.proposedPayload = "{}"
				if cf.status == "open" {
					cf.status = "dismissed"
					cf.resolutionNote = "forgotten"
					cf.resolvedAt = now
				}
			}
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO memory_tombstones"):
		id := args[0].Value.(string)
		c.state.tombstones[id] = fakeTombstoneRow{
			memoryID:         id,
			ownerID:          args[1].Value.(string),
			forgetRevision:   args[2].Value.(int64),
			deviceID:         args[3].Value.(string),
			clientMutationID: args[4].Value.(string),
			deletedAt:        args[5].Value.(time.Time),
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO memory_mutation_receipts"):
		key := args[0].Value.(string) + "|" + args[1].Value.(string)
		c.state.receipts[key] = fakeReceiptRow{
			deviceID:         args[0].Value.(string),
			clientMutationID: args[1].Value.(string),
			payloadSHA256:    args[2].Value.(string),
			outcome:          args[3].Value.(string),
			memoryID:         args[4].Value.(string),
			serverRevision:   args[5].Value.(int64),
			conflictID:       args[6].Value.(string),
			recordedAt:       args[7].Value.(time.Time),
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO device_outbox_events"):
		c.state.nextOutbox++
		c.state.outbox = append(c.state.outbox, fakeDeviceOutboxRow{
			eventSeq:       c.state.nextOutbox,
			eventID:        args[0].Value.(string),
			ownerID:        args[1].Value.(string),
			targetDeviceID: args[2].Value.(string),
			originKind:     args[3].Value.(string),
			sourceLabel:    args[4].Value.(string),
			relatedMemID:   args[5].Value.(string),
			relatedRev:     args[6].Value.(int64),
			relatedTask:    args[7].Value.(string),
			payload:        args[8].Value.(string),
			createdAt:      args[9].Value.(time.Time),
		})
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO device_sync_cursors"):
		k := args[0].Value.(string) + "|" + args[1].Value.(string)
		rev := args[2].Value.(int64)
		if rev > c.state.cursors[k] {
			c.state.cursors[k] = rev
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "INSERT INTO memory_retrieval_audit"):
		c.state.audits = append(c.state.audits, fakeAuditRow{
			auditID:           args[0].Value.(string),
			requestID:         args[1].Value.(string),
			ownerID:           args[2].Value.(string),
			actor:             args[3].Value.(string),
			deviceID:          args[4].Value.(string),
			purpose:           args[5].Value.(string),
			modelRoute:        args[6].Value.(string),
			queryParams:       args[7].Value.(string),
			suppliedRevisions: args[8].Value.(string),
			excludedCount:     args[9].Value.(int64),
			recordedAt:        args[10].Value.(time.Time),
		})
		return driver.RowsAffected(1), nil
	}

	return nil, errors.New("unexpected exec in fakeLedgerConn: " + q)
}

func claimColumns() []string {
	return []string{
		"memory_id", "owner_id", "schema_version", "record_type", "scope", "subject", "current_revision",
		"claim_status", "verification_state", "data_class", "allowed_purposes", "permitted_routes", "tags", "pinned",
		"content_type", "content_body", "content_json", "artifact_refs",
		"actor", "source_device_id", "source_type", "source_id", "imported",
		"source_sent_at", "source_timezone", "event_at", "valid_from", "valid_to", "due_at", "completed_at",
		"recorded_at", "supersedes_id", "correction_reason", "forgotten_at", "search_tokens",
	}
}

func claimToRowValues(cl fakeClaimRow) []driver.Value {
	return []driver.Value{
		cl.memoryID, cl.ownerID, cl.schemaVersion, cl.recordType, cl.scope, cl.subject, cl.currentRevision,
		cl.claimStatus, cl.verificationState, cl.dataClass, cl.allowedPurposes, cl.permittedRoutes, cl.tags, cl.pinned,
		cl.contentType, cl.contentBody, cl.contentJSON, cl.artifactRefs,
		cl.actor, cl.sourceDeviceID, cl.sourceType, cl.sourceID, cl.imported,
		cl.sourceSentAt, cl.sourceTimezone, cl.eventAt, cl.validFrom, cl.validTo, cl.dueAt, cl.completedAt,
		cl.recordedAt, cl.supersedesID, cl.correctionReason, cl.forgottenAt, cl.searchTokens,
	}
}

func revisionColumns() []string {
	return []string{
		"server_revision", "memory_id", "owner_id", "schema_version", "operation", "base_revision", "prior_revision",
		"device_id", "client_mutation_id", "payload_sha256",
		"record_type", "scope", "subject", "claim_status", "verification_state", "data_class",
		"allowed_purposes", "permitted_routes", "tags", "pinned", "content_type", "content_body", "content_json", "artifact_refs",
		"actor", "source_device_id", "source_type", "source_id", "imported",
		"source_sent_at", "source_timezone", "event_at", "valid_from", "valid_to", "due_at", "completed_at",
		"recorded_at", "supersedes_id", "correction_reason",
	}
}

func revisionToRowValues(r fakeRevisionRow) []driver.Value {
	return []driver.Value{
		r.serverRevision, r.memoryID, r.ownerID, r.schemaVersion, r.operation, r.baseRevision, r.priorRevision,
		r.deviceID, r.clientMutationID, r.payloadSHA256,
		r.recordType, r.scope, r.subject, r.claimStatus, r.verificationState, r.dataClass,
		r.allowedPurposes, r.permittedRoutes, r.tags, r.pinned, r.contentType, r.contentBody, r.contentJSON, r.artifactRefs,
		r.actor, r.sourceDeviceID, r.sourceType, r.sourceID, r.imported,
		r.sourceSentAt, r.sourceTimezone, r.eventAt, r.validFrom, r.validTo, r.dueAt, r.completedAt,
		r.recordedAt, r.supersedesID, r.correctionReason,
	}
}

func TestMigration002SharedMemorySchemaCompleteness(t *testing.T) {
	path := filepath.Join("..", "..", "migrations", "002_shared_memory_ledger.sql")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}
	sqlText := string(raw)
	requiredSnippets := []string{
		"CREATE TABLE IF NOT EXISTS memory_claims",
		"CREATE TABLE IF NOT EXISTS memory_ledger_meta",
		"WHEN forgotten_at IS NOT NULL THEN ''::tsvector",
		"CREATE INDEX IF NOT EXISTS idx_memory_claims_fts",
		"CREATE TABLE IF NOT EXISTS memory_revisions",
		"CONSTRAINT uq_memory_revisions_device_mutation UNIQUE (device_id, client_mutation_id)",
		"CREATE TABLE IF NOT EXISTS memory_tombstones",
		"CREATE TABLE IF NOT EXISTS memory_conflicts",
		"CREATE TABLE IF NOT EXISTS memory_mutation_receipts",
		"CREATE TABLE IF NOT EXISTS device_sync_cursors",
		"CREATE TABLE IF NOT EXISTS memory_retrieval_audit",
		"CREATE TABLE IF NOT EXISTS device_outbox_events",
		"CREATE TABLE IF NOT EXISTS device_outbox_acks",
	}
	for _, snippet := range requiredSnippets {
		if !strings.Contains(sqlText, snippet) {
			t.Errorf("002_shared_memory_ledger.sql missing required element: %q", snippet)
		}
	}
	// Ensure sort order helper keeps deterministic package compile cleanly.
	_ = sort.StringsAreSorted([]string{"a", "b"})
}

func TestSQLLedgerTransactionalFlow(t *testing.T) {
	state := &fakeLedgerState{
		ledgerEpoch: "epoch-sql-test",
		claims:      make(map[string]*fakeClaimRow),
		tombstones:  make(map[string]fakeTombstoneRow),
		conflicts:   make(map[string]*fakeConflictRow),
		receipts:    make(map[string]fakeReceiptRow),
		cursors:     make(map[string]int64),
		outboxAcks:  make(map[string]bool),
	}
	driverName := "fakepg_shared_memory_test"
	sql.Register(driverName, &fakeLedgerDriver{state: state})

	db, err := sql.Open(driverName, "dsn://local-ledger-test")
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer db.Close()

	ledger, err := assistant.NewSQLLedger(db)
	if err != nil {
		t.Fatalf("NewSQLLedger failed: %v", err)
	}
	ctx := context.Background()

	db.SetMaxOpenConns(1)
	empty, err := ledger.SyncSince(ctx, "owner-1", "device", 0, 1_000_000_000, false)
	if err != nil || len(empty.Revisions) != 0 || state.syncLimit != 1001 {
		t.Fatalf("oversized sync: revisions=%d SQL LIMIT=%d err=%v", len(empty.Revisions), state.syncLimit, err)
	}

	req := baseCreateReq("device-pc", "sql-mut-1", "Keep PostgreSQL local behind thin private API.")
	req.DataClass = contracts.DataClassSensitive
	req.PermittedRoutes = []string{"pool/local-*"}

	r1, err := ledger.ApplyMutation(ctx, req)
	if err != nil || r1.ServerRevision != 1 {
		t.Fatalf("SQL create failed: %+v err=%v", r1, err)
	}

	// Idempotent replay.
	r1Replay, err := ledger.ApplyMutation(ctx, req)
	if err != nil || !r1Replay.Replayed || r1Replay.ServerRevision != 1 {
		t.Fatalf("SQL replay failed: %+v err=%v", r1Replay, err)
	}

	// Same key, different content -> ErrIdempotencyMismatch.
	bad := req
	bad.ContentBody = "Tampered"
	if _, err := ledger.ApplyMutation(ctx, bad); !errors.Is(err, assistant.ErrIdempotencyMismatch) {
		t.Fatalf("expected ErrIdempotencyMismatch, got %v", err)
	}

	// Stale edit -> conflict.
	stale := baseCreateReq("device-mac", "sql-mut-conf", "Conflicting text")
	stale.Operation = contracts.MutationCorrect
	stale.MemoryID = r1.MemoryID
	stale.BaseRevision = 99
	conflict, err := ledger.ApplyMutation(ctx, stale)
	if !errors.Is(err, assistant.ErrEditConflict) {
		t.Fatalf("expected ErrEditConflict, got %v", err)
	}

	// Stop at the insert to verify conflict resolution takes its own epoch lock.
	resolve := baseCreateReq("device-pc", "sql-resolve", "Merged content")
	resolve.Operation = contracts.MutationConflictResolve
	resolve.MemoryID = r1.MemoryID
	resolve.BaseRevision = r1.ServerRevision
	resolve.TargetConflictID = conflict.ConflictID
	resolve.ResolutionNote = "Merged edits"
	state.revisionInsertError = errors.New("reached locked revision insert")
	if _, err := ledger.ApplyMutation(ctx, resolve); !errors.Is(err, state.revisionInsertError) {
		t.Fatalf("conflict resolution did not reach a locked revision insert: %v", err)
	}
	state.revisionInsertError = nil

	// Sync on device-mac advances cursor.
	syncResp, err := ledger.SyncSince(ctx, "owner-1", "device-mac", 0, 50, true)
	if err != nil || len(syncResp.Revisions) != 1 || syncResp.CursorRevision != 1 {
		t.Fatalf("SQL SyncSince failed: %+v err=%v", syncResp, err)
	}
	if syncResp.LedgerEpoch != "epoch-sql-test" || syncResp.LatestRevision != 1 {
		t.Fatalf("SQL SyncSince epoch/latest mismatch: %+v", syncResp)
	}
	if cur, err := ledger.GetDeviceCursor(ctx, "owner-1", "device-mac"); err != nil || cur != 1 {
		t.Fatalf("expected cursor=1, got %d err=%v", cur, err)
	}
	ahead, err := ledger.SyncSince(ctx, "owner-1", "device-mac", 50, 50, true)
	if err != nil || ahead.SinceRevision != 50 || ahead.CursorRevision != 1 || ahead.LatestRevision != 1 || len(ahead.Revisions) != 0 {
		t.Fatalf("SQL sync beyond latest revision was not clamped: %+v err=%v", ahead, err)
	}
	if cur, err := ledger.GetDeviceCursor(ctx, "owner-1", "device-mac"); err != nil || cur != 1 {
		t.Fatalf("ahead sync advanced cursor beyond latest: cursor=%d err=%v", cur, err)
	}

	// Retrieve records audit and enforces route sensitivity.
	cloudRet, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "sql-ret-cloud",
		OwnerID:    "owner-1",
		Purpose:    "triage",
		ModelRoute: "pool/cloud-default",
	})
	if err != nil || len(cloudRet.Items) != 0 || cloudRet.ExcludedCount != 1 {
		t.Fatalf("expected sensitive claim excluded on cloud route, got %+v err=%v", cloudRet, err)
	}
	localRet, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:  "sql-ret-local",
		OwnerID:    "owner-1",
		Purpose:    "triage",
		ModelRoute: "pool/local-fast",
	})
	if err != nil || len(localRet.Items) != 1 {
		t.Fatalf("expected 1 claim on local route, got %+v err=%v", localRet, err)
	}
	audits, err := ledger.ListRetrievalAudits(ctx, "owner-1", 10)
	if err != nil || len(audits) != 2 {
		t.Fatalf("expected 2 retrieval audits, got %d err=%v", len(audits), err)
	}

	// Explicit forget scrubs claim, revisions, conflicts and emits tombstone.
	fRec, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:          "owner-1",
		DeviceID:         "device-pc",
		ClientMutationID: "sql-mut-forget",
		Operation:        contracts.MutationForget,
		MemoryID:         r1.MemoryID,
		Actor:            "user",
	})
	if err != nil || fRec.Status != "forgotten" {
		t.Fatalf("SQL forget failed: %+v err=%v", fRec, err)
	}
	claimAfter, err := ledger.GetClaim(ctx, "owner-1", r1.MemoryID)
	if err != nil || claimAfter.ClaimStatus != contracts.ClaimForgotten || claimAfter.ContentBody != "" {
		t.Fatalf("expected scrubbed claim after forget, got %+v err=%v", claimAfter, err)
	}
	syncAfter, err := ledger.SyncSince(ctx, "owner-1", "device-mac", 1, 50, true)
	if err != nil || len(syncAfter.Tombstones) != 1 {
		t.Fatalf("expected tombstone in sync after forget, got %+v err=%v", syncAfter, err)
	}
	pageCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	page, err := ledger.SyncSince(pageCtx, "owner-1", "page-device", 0, 1, true)
	if err != nil || !page.HasMore || len(page.Revisions) != 1 || page.CursorRevision != 1 {
		t.Fatalf("single-connection sync page: %+v err=%v", page, err)
	}
	if cursor, err := ledger.GetDeviceCursor(pageCtx, "owner-1", "page-device"); err != nil || cursor != 1 {
		t.Fatalf("page cursor=%d err=%v", cursor, err)
	}
}

func TestSQLVerifyRestoreSequenceCalledAtHeadIsAhead(t *testing.T) {
	state := &fakeLedgerState{ledgerEpoch: "epoch-restore", claims: map[string]*fakeClaimRow{
		"memory": {memoryID: "memory", ownerID: "owner-1", schemaVersion: "v1", recordType: "fact", scope: "private",
			currentRevision: 7, claimStatus: "active", verificationState: "supported", dataClass: "public",
			allowedPurposes: "[]", permittedRoutes: "[]", artifactRefs: "[]", recordedAt: time.Now()},
	}, tombstones: map[string]fakeTombstoneRow{}, conflicts: map[string]*fakeConflictRow{},
		receipts: map[string]fakeReceiptRow{}, cursors: map[string]int64{}, sequenceLast: 7, sequenceCalled: true}
	driverName := "fakepg_restore_sequence_called"
	sql.Register(driverName, &fakeLedgerDriver{state: state})
	db, err := sql.Open(driverName, "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ledger, err := assistant.NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := ledger.ExportLedger(context.Background(), "owner-1")
	if err != nil {
		t.Fatal(err)
	}
	if bundle.HeadRevision != 7 {
		t.Fatalf("head=%d", bundle.HeadRevision)
	}
	if err := ledger.VerifyRestore(context.Background(), bundle, nil); err != nil {
		t.Fatalf("called sequence at head should advance next allocation: %v", err)
	}
	state.sequenceCalled = false
	if err := ledger.VerifyRestore(context.Background(), bundle, nil); err == nil {
		t.Fatal("uncalled sequence at head must be rejected")
	}
}

func TestSQLPullDeviceOutboxRedactsForgottenSnapshotDiff(t *testing.T) {
	digest := contracts.SnapshotDigest{LedgerEpoch: "epoch", FromVersion: 1, ToVersion: 2, Changes: []contracts.SnapshotChange{
		{SlotID: "forgotten-slot", Change: "modified", SourceMemoryIDs: []string{"forgotten-memory"}},
		{SlotID: "public-slot", Change: "promoted", SourceMemoryIDs: []string{}},
	}}
	raw, err := json.Marshal(digest)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	state := &fakeLedgerState{ledgerEpoch: "epoch", claims: map[string]*fakeClaimRow{
		"forgotten-memory": {memoryID: "forgotten-memory", ownerID: "owner-1", claimStatus: "forgotten", currentRevision: 2, forgottenAt: now},
	}, outbox: []fakeDeviceOutboxRow{{eventSeq: 1, eventID: "digest", ownerID: "owner-1", originKind: "snapshot_diff", payload: string(raw), createdAt: now}}}
	driverName := "fakepg_snapshot_diff_redaction"
	sql.Register(driverName, &fakeLedgerDriver{state: state})
	db, err := sql.Open(driverName, "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ledger, err := assistant.NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := ledger.PullDeviceOutbox(ctx, "owner-1", "device", 0, 10, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("events=%d", len(got))
	}
	var redacted contracts.SnapshotDigest
	if err := json.Unmarshal(got[0].Payload, &redacted); err != nil {
		t.Fatal(err)
	}
	if len(redacted.Changes) != 1 || redacted.Changes[0].SlotID != "public-slot" {
		t.Fatalf("changes=%+v", redacted.Changes)
	}
}
