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
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	DefaultA2AAskBudget           = 4
	MaxA2AAskBudget               = 16
	DefaultA2AStaleTimeoutSeconds = 300
	MinA2AStaleTimeoutSeconds     = 30
	MaxA2AStaleTimeoutSeconds     = 86400

	MaxA2ATitleRunes       = 120
	MaxA2ATopicRunes       = 240
	MaxA2ATaskContextBytes = 8192
	MaxA2ABodyBytes        = 8192
	MaxA2AMentions         = 16
	MaxA2AScopes           = 16
	MaxA2ACapabilities     = 16
	DefaultA2AReadLimit    = 100
	MaxA2AReadLimit        = 250
	DefaultA2AMemMaxItems  = 8
	MaxA2AMemMaxItems      = 20
	DefaultA2AMemMaxChars  = 4000
	MaxA2AMemMaxChars      = 8000
)

var (
	ErrA2ARoomNotFound      = errors.New("assistant: a2a room not found")
	ErrA2ARoomClosed        = errors.New("assistant: a2a room is closed")
	ErrA2ARoomExists        = errors.New("assistant: a2a room already exists")
	ErrA2AInvalid           = errors.New("assistant: invalid a2a room request")
	ErrA2ASecretProhibited  = errors.New("assistant: prohibited secret material in a2a room payload")
	ErrA2ASenderSeqConflict = errors.New("assistant: single-writer sender_seq conflict")
	ErrA2ADeadlockCycle     = errors.New("assistant: a2a ask rejected to prevent deadlock cycle")
	ErrA2ABudgetExhausted   = errors.New("assistant: a2a cross-hop ask budget exhausted")
	ErrA2AParentAskNotFound = errors.New("assistant: parent ask not found in room")
	ErrA2AParentAskNotOpen  = errors.New("assistant: parent ask is no longer open")
	ErrA2AScopeForbidden    = errors.New("assistant: private or disallowed memory scope forbidden in a2a room")

	safeA2ARoomIDRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	safeA2AAgentIDRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	safeA2AScopeRe   = regexp.MustCompile(`^[a-z0-9][a-z0-9:._-]{0,63}$`)
	a2aMentionRe     = regexp.MustCompile(`(?i)(?:^|[\s(\[,:;])@([a-z0-9][a-z0-9._-]{0,63})`)

	forbiddenA2AMemoryScopes = map[string]struct{}{
		"core":     {},
		"private":  {},
		"personal": {},
		"persona":  {},
		"diary":    {},
		"self":     {},
		"secret":   {},
		"secrets":  {},
		"owner":    {},
		"identity": {},
		"affect":   {},
		"user":     {},
		"profile":  {},
	}
	forbiddenA2AScopePrefixes = []string{
		"private:", "personal:", "core:", "secret:", "persona:", "diary:", "owner:", "self:",
	}
)

// IsForbiddenA2AMemoryScope returns true when scope belongs to private/personal/owner layers
// that are hard-isolated from A2A rooms in code.
func IsForbiddenA2AMemoryScope(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return true
	}
	if _, bad := forbiddenA2AMemoryScopes[s]; bad {
		return true
	}
	for _, prefix := range forbiddenA2AScopePrefixes {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

// A2AWakeupHook is invoked ONLY when a room message explicitly @mentions or asks target agents.
// Unmentioned agents are never woken.
type A2AWakeupHook func(ctx context.Context, room contracts.A2ARoom, msg contracts.A2ARoomMessage, targets []contracts.A2ARoomMember)

// A2ARoomStore manages cross-device A2A rooms, single-writer message streams,
// anti-deadlock ask chains, and deterministic watchdog sweeps with PG/SQLite parity.
type A2ARoomStore struct {
	db         *sql.DB
	nowFn      func() time.Time
	wakeupHook A2AWakeupHook

	mu         sync.RWMutex
	memRooms   map[string]contracts.A2ARoom
	memMembers map[string]map[string]contracts.A2ARoomMember
	memMsgs    map[string][]contracts.A2ARoomMessage
	memSeq     int64
}

// NewA2ARoomStore creates an A2ARoomStore backed by db (or an in-memory store when db == nil).
func NewA2ARoomStore(db *sql.DB) *A2ARoomStore {
	return &A2ARoomStore{
		db:         db,
		nowFn:      func() time.Time { return time.Now().UTC() },
		memRooms:   make(map[string]contracts.A2ARoom),
		memMembers: make(map[string]map[string]contracts.A2ARoomMember),
		memMsgs:    make(map[string][]contracts.A2ARoomMessage),
	}
}

// SetClock overrides the wall clock used for timestamps and watchdog staleness checks (for tests).
func (s *A2ARoomStore) SetClock(fn func() time.Time) {
	s.mu.Lock()
	if fn != nil {
		s.nowFn = fn
	}
	s.mu.Unlock()
}

// SetWakeupHook registers a callback invoked strictly for explicit @mention / ask wake targets.
func (s *A2ARoomStore) SetWakeupHook(hook A2AWakeupHook) {
	s.mu.Lock()
	s.wakeupHook = hook
	s.mu.Unlock()
}

func (s *A2ARoomStore) now() time.Time {
	s.mu.RLock()
	fn := s.nowFn
	s.mu.RUnlock()
	if fn == nil {
		return time.Now().UTC()
	}
	return fn().UTC()
}

func (s *A2ARoomStore) getWakeupHook() A2AWakeupHook {
	s.mu.RLock()
	h := s.wakeupHook
	s.mu.RUnlock()
	return h
}

func newA2AID(prefix string) (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return prefix + "_" + hex.EncodeToString(b[:]), nil
}

func normalizeA2ARoomID(raw string) (string, error) {
	id := strings.ToLower(strings.TrimSpace(raw))
	if !safeA2ARoomIDRe.MatchString(id) {
		return "", fmt.Errorf("%w: room_id must match ^[a-z0-9][a-z0-9_-]{0,63}$", ErrA2AInvalid)
	}
	return id, nil
}

func normalizeA2AAgentID(raw string) (string, error) {
	id := strings.ToLower(strings.TrimSpace(raw))
	if !safeA2AAgentIDRe.MatchString(id) {
		return "", fmt.Errorf("%w: agent_id must match ^[a-z0-9][a-z0-9._-]{0,63}$", ErrA2AInvalid)
	}
	return id, nil
}

func normalizeA2AScopes(raw []string) ([]string, error) {
	if len(raw) > MaxA2AScopes {
		return nil, fmt.Errorf("%w: allowed_memory_scopes exceeds limit of %d", ErrA2AInvalid, MaxA2AScopes)
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		sc := strings.ToLower(strings.TrimSpace(item))
		if sc == "" {
			continue
		}
		if !safeA2AScopeRe.MatchString(sc) {
			return nil, fmt.Errorf("%w: invalid memory scope %q", ErrA2AInvalid, item)
		}
		if IsForbiddenA2AMemoryScope(sc) {
			return nil, fmt.Errorf("%w: %q is private/reserved and cannot be exposed to A2A rooms", ErrA2AScopeForbidden, sc)
		}
		if _, ok := seen[sc]; !ok {
			seen[sc] = struct{}{}
			out = append(out, sc)
		}
	}
	sort.Strings(out)
	return out, nil
}

func normalizeA2ACapabilities(raw []string) ([]string, error) {
	if len(raw) > MaxA2ACapabilities {
		return nil, fmt.Errorf("%w: capabilities exceeds limit of %d", ErrA2AInvalid, MaxA2ACapabilities)
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		c := strings.ToLower(strings.TrimSpace(item))
		if c == "" {
			continue
		}
		if len(c) > 48 {
			return nil, fmt.Errorf("%w: capability %q exceeds 48 chars", ErrA2AInvalid, c)
		}
		if _, ok := seen[c]; !ok {
			seen[c] = struct{}{}
			out = append(out, c)
		}
	}
	sort.Strings(out)
	return out, nil
}

func extractA2AMentions(explicit []string, body string) ([]string, error) {
	seen := make(map[string]struct{})
	out := make([]string, 0, len(explicit)+4)
	add := func(raw string) error {
		id := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(raw), "@"))
		if id == "" {
			return nil
		}
		if !safeA2AAgentIDRe.MatchString(id) {
			return fmt.Errorf("%w: invalid mention handle %q", ErrA2AInvalid, raw)
		}
		if _, ok := seen[id]; !ok {
			if len(out) >= MaxA2AMentions {
				return fmt.Errorf("%w: mentions exceed limit of %d", ErrA2AInvalid, MaxA2AMentions)
			}
			seen[id] = struct{}{}
			out = append(out, id)
		}
		return nil
	}
	for _, m := range explicit {
		if err := add(m); err != nil {
			return nil, err
		}
	}
	for _, match := range a2aMentionRe.FindAllStringSubmatch(body, -1) {
		if len(match) >= 2 {
			id := strings.ToLower(match[1])
			if _, ok := seen[id]; !ok && len(out) < MaxA2AMentions {
				seen[id] = struct{}{}
				out = append(out, id)
			}
		}
	}
	sort.Strings(out)
	return out, nil
}

func computeWakeTargets(sender string, mentions []string, askTarget string) []string {
	seen := make(map[string]struct{})
	out := make([]string, 0, len(mentions)+1)
	add := func(agent string) {
		agent = strings.ToLower(strings.TrimSpace(agent))
		if agent == "" || agent == sender || agent == "watchdog" {
			return
		}
		if _, ok := seen[agent]; !ok {
			seen[agent] = struct{}{}
			out = append(out, agent)
		}
	}
	for _, m := range mentions {
		add(m)
	}
	add(askTarget)
	sort.Strings(out)
	return out
}

func marshalStringSlice(items []string) string {
	if len(items) == 0 {
		return "[]"
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return "[]"
	}
	return string(raw)
}

func unmarshalStringSlice(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return []string{}
	}
	var out []string
	if err := json.Unmarshal([]byte(raw), &out); err != nil || out == nil {
		return []string{}
	}
	return out
}

func isA2AUniqueErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique") || strings.Contains(msg, "duplicate key") || strings.Contains(msg, "23505")
}

func sortA2AMessagesDeterministic(msgs []contracts.A2ARoomMessage) {
	sort.Slice(msgs, func(i, j int) bool {
		if msgs[i].LamportClock != msgs[j].LamportClock {
			return msgs[i].LamportClock < msgs[j].LamportClock
		}
		if msgs[i].SenderNode != msgs[j].SenderNode {
			return msgs[i].SenderNode < msgs[j].SenderNode
		}
		return msgs[i].Seq < msgs[j].Seq
	})
}

func cloneA2ARoom(r contracts.A2ARoom) contracts.A2ARoom {
	cp := r
	cp.AllowedMemoryScopes = append([]string{}, r.AllowedMemoryScopes...)
	if cp.AllowedMemoryScopes == nil {
		cp.AllowedMemoryScopes = []string{}
	}
	if r.ClosedAt != nil {
		t := *r.ClosedAt
		cp.ClosedAt = &t
	}
	return cp
}

func cloneA2AMember(m contracts.A2ARoomMember) contracts.A2ARoomMember {
	cp := m
	cp.Capabilities = append([]string{}, m.Capabilities...)
	if cp.Capabilities == nil {
		cp.Capabilities = []string{}
	}
	return cp
}

func cloneA2AMessage(m contracts.A2ARoomMessage) contracts.A2ARoomMessage {
	cp := m
	cp.Mentions = append([]string{}, m.Mentions...)
	if cp.Mentions == nil {
		cp.Mentions = []string{}
	}
	if len(m.AskChain) > 0 {
		cp.AskChain = append([]string{}, m.AskChain...)
	}
	return cp
}

// CreateRoom creates a new task-scoped A2A room with validated budgets and private-memory isolation.
func (s *A2ARoomStore) CreateRoom(ctx context.Context, ownerID string, req contracts.A2ACreateRoomRequest) (contracts.A2ARoom, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return contracts.A2ARoom{}, fmt.Errorf("%w: owner_id is required", ErrA2AInvalid)
	}
	roomID := strings.TrimSpace(req.RoomID)
	var err error
	if roomID == "" {
		roomID, err = newA2AID("rm")
		if err != nil {
			return contracts.A2ARoom{}, err
		}
	} else {
		roomID, err = normalizeA2ARoomID(roomID)
		if err != nil {
			return contracts.A2ARoom{}, err
		}
	}
	title := strings.TrimSpace(req.Title)
	if title == "" || utf8.RuneCountInString(title) > MaxA2ATitleRunes {
		return contracts.A2ARoom{}, fmt.Errorf("%w: title is required (1..%d chars)", ErrA2AInvalid, MaxA2ATitleRunes)
	}
	topic := strings.TrimSpace(req.Topic)
	if utf8.RuneCountInString(topic) > MaxA2ATopicRunes {
		return contracts.A2ARoom{}, fmt.Errorf("%w: topic exceeds %d chars", ErrA2AInvalid, MaxA2ATopicRunes)
	}
	taskContext := strings.TrimSpace(req.TaskContext)
	if len(taskContext) > MaxA2ATaskContextBytes {
		return contracts.A2ARoom{}, fmt.Errorf("%w: task_context exceeds %d bytes", ErrA2AInvalid, MaxA2ATaskContextBytes)
	}
	if contracts.ContainsProhibitedSecret(title) || contracts.ContainsProhibitedSecret(topic) || contracts.ContainsProhibitedSecret(taskContext) {
		return contracts.A2ARoom{}, ErrA2ASecretProhibited
	}
	scopes, err := normalizeA2AScopes(req.AllowedMemoryScopes)
	if err != nil {
		return contracts.A2ARoom{}, err
	}
	budget := req.DefaultAskBudget
	if budget == 0 {
		budget = DefaultA2AAskBudget
	}
	if budget < 1 || budget > MaxA2AAskBudget {
		return contracts.A2ARoom{}, fmt.Errorf("%w: default_ask_budget must be in 1..%d", ErrA2AInvalid, MaxA2AAskBudget)
	}
	staleSec := req.StaleTimeoutSeconds
	if staleSec == 0 {
		staleSec = DefaultA2AStaleTimeoutSeconds
	}
	if staleSec < MinA2AStaleTimeoutSeconds || staleSec > MaxA2AStaleTimeoutSeconds {
		return contracts.A2ARoom{}, fmt.Errorf("%w: stale_timeout_seconds must be in %d..%d", ErrA2AInvalid, MinA2AStaleTimeoutSeconds, MaxA2AStaleTimeoutSeconds)
	}
	createdBy := strings.TrimSpace(req.CreatedBy)
	if len(createdBy) > 64 {
		createdBy = createdBy[:64]
	}

	now := s.now()
	room := contracts.A2ARoom{
		RoomID:              roomID,
		OwnerID:             owner,
		Title:               title,
		Topic:               topic,
		TaskContext:         taskContext,
		AllowedMemoryScopes: scopes,
		Status:              contracts.A2ARoomOpen,
		DefaultAskBudget:    budget,
		StaleTimeoutSeconds: staleSec,
		CreatedBy:           createdBy,
		CreatedAt:           now,
		UpdatedAt:           now,
	}

	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, exists := s.memRooms[roomID]; exists {
			return contracts.A2ARoom{}, ErrA2ARoomExists
		}
		s.memRooms[roomID] = cloneA2ARoom(room)
		s.memMembers[roomID] = make(map[string]contracts.A2ARoomMember)
		s.memMsgs[roomID] = nil
		return cloneA2ARoom(room), nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO a2a_rooms (
			room_id, owner_id, title, topic, task_context, allowed_memory_scopes,
			status, default_ask_budget, stale_timeout_seconds, created_by, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
		room.RoomID, room.OwnerID, room.Title, room.Topic, room.TaskContext,
		marshalStringSlice(room.AllowedMemoryScopes), string(room.Status),
		room.DefaultAskBudget, room.StaleTimeoutSeconds, room.CreatedBy, now, now,
	)
	if err != nil {
		if isA2AUniqueErr(err) {
			return contracts.A2ARoom{}, ErrA2ARoomExists
		}
		return contracts.A2ARoom{}, err
	}
	return cloneA2ARoom(room), nil
}

// ListRooms returns A2A rooms owned by ownerID, optionally filtered by status ("open", "closed", or "").
func (s *A2ARoomStore) ListRooms(ctx context.Context, ownerID, statusFilter string) ([]contracts.A2ARoom, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return nil, fmt.Errorf("%w: owner_id is required", ErrA2AInvalid)
	}
	status := strings.ToLower(strings.TrimSpace(statusFilter))
	if status != "" && status != string(contracts.A2ARoomOpen) && status != string(contracts.A2ARoomClosed) {
		return nil, fmt.Errorf("%w: invalid status filter %q", ErrA2AInvalid, statusFilter)
	}

	if s.db == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		out := make([]contracts.A2ARoom, 0, len(s.memRooms))
		for _, r := range s.memRooms {
			if r.OwnerID != owner {
				continue
			}
			if status != "" && string(r.Status) != status {
				continue
			}
			out = append(out, s.enrichMemRoomLocked(r))
		}
		sort.Slice(out, func(i, j int) bool {
			if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
				return out[i].UpdatedAt.After(out[j].UpdatedAt)
			}
			return out[i].RoomID < out[j].RoomID
		})
		return out, nil
	}

	query := `
		SELECT
			r.room_id, r.owner_id, r.title, r.topic, r.task_context, r.allowed_memory_scopes,
			r.status, r.default_ask_budget, r.stale_timeout_seconds, r.created_by,
			r.created_at, r.updated_at, r.closed_at,
			COALESCE((SELECT MAX(m.lamport_clock) FROM a2a_room_messages m WHERE m.room_id = r.room_id), 0),
			COALESCE((SELECT MAX(m.seq) FROM a2a_room_messages m WHERE m.room_id = r.room_id), 0),
			(SELECT COUNT(*) FROM a2a_room_members mb WHERE mb.room_id = r.room_id),
			(SELECT COUNT(*) FROM a2a_room_messages m WHERE m.room_id = r.room_id AND m.ask_status = 'open')
		FROM a2a_rooms r
		WHERE r.owner_id = $1`
	args := []any{owner}
	if status != "" {
		query += ` AND r.status = $2`
		args = append(args, status)
	}
	query += ` ORDER BY r.updated_at DESC, r.room_id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]contracts.A2ARoom, 0)
	for rows.Next() {
		r, err := scanA2ARoom(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// GetRoomDetail fetches room metadata, members, open asks, and up to msgLimit recent messages.
func (s *A2ARoomStore) GetRoomDetail(ctx context.Context, ownerID, roomID string, msgLimit int) (contracts.A2ARoomDetail, error) {
	owner := strings.TrimSpace(ownerID)
	rid, err := normalizeA2ARoomID(roomID)
	if err != nil {
		return contracts.A2ARoomDetail{}, err
	}
	if msgLimit <= 0 {
		msgLimit = DefaultA2AReadLimit
	}
	if msgLimit > MaxA2AReadLimit {
		msgLimit = MaxA2AReadLimit
	}

	if s.db == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		r, ok := s.memRooms[rid]
		if !ok || r.OwnerID != owner {
			return contracts.A2ARoomDetail{}, ErrA2ARoomNotFound
		}
		members := make([]contracts.A2ARoomMember, 0, len(s.memMembers[rid]))
		for _, m := range s.memMembers[rid] {
			members = append(members, cloneA2AMember(m))
		}
		sort.Slice(members, func(i, j int) bool { return members[i].AgentID < members[j].AgentID })

		all := make([]contracts.A2ARoomMessage, 0, len(s.memMsgs[rid]))
		openAsks := make([]contracts.A2ARoomMessage, 0)
		for _, msg := range s.memMsgs[rid] {
			cp := cloneA2AMessage(msg)
			all = append(all, cp)
			if cp.Kind == contracts.A2AMsgAsk && cp.AskStatus == contracts.A2AAskOpen {
				openAsks = append(openAsks, cp)
			}
		}
		sortA2AMessagesDeterministic(all)
		if len(all) > msgLimit {
			all = all[len(all)-msgLimit:]
		}
		sortA2AMessagesDeterministic(openAsks)
		return contracts.A2ARoomDetail{
			Room:     s.enrichMemRoomLocked(r),
			Members:  members,
			Messages: all,
			OpenAsks: openAsks,
		}, nil
	}

	room, err := s.getRoomSQL(ctx, owner, rid)
	if err != nil {
		return contracts.A2ARoomDetail{}, err
	}
	members, err := s.listMembersSQL(ctx, rid)
	if err != nil {
		return contracts.A2ARoomDetail{}, err
	}
	msgs, err := s.listRecentMessagesSQL(ctx, rid, msgLimit)
	if err != nil {
		return contracts.A2ARoomDetail{}, err
	}
	openAsks, err := s.listOpenAsksSQL(ctx, rid)
	if err != nil {
		return contracts.A2ARoomDetail{}, err
	}
	return contracts.A2ARoomDetail{
		Room:     room,
		Members:  members,
		Messages: msgs,
		OpenAsks: openAsks,
	}, nil
}

// CloseRoom transitions an open room to closed and cancels any still-open asks.
func (s *A2ARoomStore) CloseRoom(ctx context.Context, ownerID, roomID string) (contracts.A2ARoom, error) {
	owner := strings.TrimSpace(ownerID)
	rid, err := normalizeA2ARoomID(roomID)
	if err != nil {
		return contracts.A2ARoom{}, err
	}
	now := s.now()

	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		r, ok := s.memRooms[rid]
		if !ok || r.OwnerID != owner {
			return contracts.A2ARoom{}, ErrA2ARoomNotFound
		}
		r.Status = contracts.A2ARoomClosed
		r.UpdatedAt = now
		r.ClosedAt = &now
		s.memRooms[rid] = r
		for i := range s.memMsgs[rid] {
			if s.memMsgs[rid][i].AskStatus == contracts.A2AAskOpen {
				s.memMsgs[rid][i].AskStatus = contracts.A2AAskCancelled
			}
		}
		return s.enrichMemRoomLocked(r), nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.A2ARoom{}, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `
		UPDATE a2a_rooms
		SET status = 'closed', updated_at = $1, closed_at = COALESCE(closed_at, $1)
		WHERE owner_id = $2 AND room_id = $3`, now, owner, rid)
	if err != nil {
		return contracts.A2ARoom{}, err
	}
	aff, err := res.RowsAffected()
	if err != nil {
		return contracts.A2ARoom{}, err
	}
	if aff == 0 {
		return contracts.A2ARoom{}, ErrA2ARoomNotFound
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE a2a_room_messages SET ask_status = 'cancelled'
		WHERE room_id = $1 AND ask_status = 'open'`, rid); err != nil {
		return contracts.A2ARoom{}, err
	}
	if err := tx.Commit(); err != nil {
		return contracts.A2ARoom{}, err
	}
	return s.getRoomSQL(ctx, owner, rid)
}

// JoinRoom upserts an agent's membership in an open A2A room.
func (s *A2ARoomStore) JoinRoom(ctx context.Context, ownerID, roomID string, req contracts.A2AJoinRoomRequest) (contracts.A2ARoomMember, error) {
	owner := strings.TrimSpace(ownerID)
	rid, err := normalizeA2ARoomID(roomID)
	if err != nil {
		return contracts.A2ARoomMember{}, err
	}
	agentID, err := normalizeA2AAgentID(req.AgentID)
	if err != nil {
		return contracts.A2ARoomMember{}, err
	}
	role := req.Role
	if role == "" {
		role = contracts.A2ARoleWorker
	}
	if !contracts.ValidA2AMemberRole(role) {
		return contracts.A2ARoomMember{}, fmt.Errorf("%w: invalid member role %q", ErrA2AInvalid, role)
	}
	caps, err := normalizeA2ACapabilities(req.Capabilities)
	if err != nil {
		return contracts.A2ARoomMember{}, err
	}
	deviceID := strings.TrimSpace(req.DeviceID)
	if len(deviceID) > 64 {
		deviceID = deviceID[:64]
	}
	now := s.now()

	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		r, ok := s.memRooms[rid]
		if !ok || r.OwnerID != owner {
			return contracts.A2ARoomMember{}, ErrA2ARoomNotFound
		}
		if r.Status != contracts.A2ARoomOpen {
			return contracts.A2ARoomMember{}, ErrA2ARoomClosed
		}
		existing, had := s.memMembers[rid][agentID]
		member := contracts.A2ARoomMember{
			RoomID:       rid,
			AgentID:      agentID,
			DeviceID:     deviceID,
			Role:         role,
			Capabilities: caps,
			LastReadSeq:  existing.LastReadSeq,
			LastSeenAt:   now,
			JoinedAt:     now,
		}
		if had {
			member.JoinedAt = existing.JoinedAt
		}
		s.memMembers[rid][agentID] = member
		return cloneA2AMember(member), nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	room, err := s.getRoomSQL(ctx, owner, rid)
	if err != nil {
		return contracts.A2ARoomMember{}, err
	}
	if room.Status != contracts.A2ARoomOpen {
		return contracts.A2ARoomMember{}, ErrA2ARoomClosed
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO a2a_room_members (room_id, agent_id, device_id, role, capabilities, last_read_seq, last_seen_at, joined_at)
		VALUES ($1, $2, $3, $4, $5, 0, $6, $6)
		ON CONFLICT (room_id, agent_id) DO UPDATE SET
			device_id = CASE WHEN excluded.device_id <> '' THEN excluded.device_id ELSE a2a_room_members.device_id END,
			role = excluded.role,
			capabilities = excluded.capabilities,
			last_seen_at = excluded.last_seen_at`,
		rid, agentID, deviceID, string(role), marshalStringSlice(caps), now,
	)
	if err != nil {
		return contracts.A2ARoomMember{}, err
	}
	var out contracts.A2ARoomMember
	var roleStr, capsJSON string
	if err := s.db.QueryRowContext(ctx, `
		SELECT room_id, agent_id, device_id, role, capabilities, last_read_seq, last_seen_at, joined_at
		FROM a2a_room_members WHERE room_id = $1 AND agent_id = $2`, rid, agentID).Scan(
		&out.RoomID, &out.AgentID, &out.DeviceID, &roleStr, &capsJSON,
		&out.LastReadSeq, &out.LastSeenAt, &out.JoinedAt,
	); err != nil {
		return contracts.A2ARoomMember{}, err
	}
	out.Role = contracts.A2AMemberRole(roleStr)
	out.Capabilities = unmarshalStringSlice(capsJSON)
	out.LastSeenAt = out.LastSeenAt.UTC()
	out.JoinedAt = out.JoinedAt.UTC()
	return out, nil
}

// ReadSince returns resumable cursor-ordered messages with seq > sinceSeq and sets wake_required
// strictly when agentID is explicitly @mentioned or targeted by an ask.
func (s *A2ARoomStore) ReadSince(ctx context.Context, ownerID, roomID, agentID string, sinceSeq int64, limit int, onlyMentions bool) (contracts.A2AReadResponse, error) {
	owner := strings.TrimSpace(ownerID)
	rid, err := normalizeA2ARoomID(roomID)
	if err != nil {
		return contracts.A2AReadResponse{}, err
	}
	normAgent := ""
	if strings.TrimSpace(agentID) != "" {
		normAgent, err = normalizeA2AAgentID(agentID)
		if err != nil {
			return contracts.A2AReadResponse{}, err
		}
	}
	if sinceSeq < 0 {
		sinceSeq = 0
	}
	if limit <= 0 {
		limit = DefaultA2AReadLimit
	}
	if limit > MaxA2AReadLimit {
		limit = MaxA2AReadLimit
	}
	now := s.now()

	isMentioned := func(m contracts.A2ARoomMessage, target string) bool {
		if target == "" || m.SenderAgent == target {
			return false
		}
		if m.AskTarget == target {
			return true
		}
		return slices.Contains(m.Mentions, target)
	}

	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		r, ok := s.memRooms[rid]
		if !ok || r.OwnerID != owner {
			return contracts.A2AReadResponse{}, ErrA2ARoomNotFound
		}
		var roomClock int64
		openAsks := make([]contracts.A2ARoomMessage, 0)
		msgs := make([]contracts.A2ARoomMessage, 0)
		nextSeq := sinceSeq
		wakeRequired := false

		for _, m := range s.memMsgs[rid] {
			if m.LamportClock > roomClock {
				roomClock = m.LamportClock
			}
			if m.Kind == contracts.A2AMsgAsk && m.AskStatus == contracts.A2AAskOpen {
				openAsks = append(openAsks, cloneA2AMessage(m))
			}
			if m.Seq <= sinceSeq {
				continue
			}
			if m.Seq > nextSeq {
				nextSeq = m.Seq
			}
			mentioned := isMentioned(m, normAgent)
			if mentioned {
				wakeRequired = true
			}
			if onlyMentions && !mentioned {
				continue
			}
			msgs = append(msgs, cloneA2AMessage(m))
			if len(msgs) >= limit {
				break
			}
		}
		sortA2AMessagesDeterministic(msgs)
		sortA2AMessagesDeterministic(openAsks)
		if normAgent != "" {
			if mb, ok := s.memMembers[rid][normAgent]; ok {
				if nextSeq > mb.LastReadSeq {
					mb.LastReadSeq = nextSeq
				}
				mb.LastSeenAt = now
				s.memMembers[rid][normAgent] = mb
			}
		}
		return contracts.A2AReadResponse{
			RoomID:       rid,
			Messages:     msgs,
			NextSeq:      nextSeq,
			RoomClock:    roomClock,
			WakeRequired: wakeRequired,
			OpenAsks:     openAsks,
		}, nil
	}

	room, err := s.getRoomSQL(ctx, owner, rid)
	if err != nil {
		return contracts.A2AReadResponse{}, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, message_id, room_id, sender_agent, sender_node, sender_seq, lamport_clock,
		       kind, body, mentions, reply_to, ask_id, parent_ask_id, ask_target, ask_chain, ask_budget, ask_status, created_at
		FROM a2a_room_messages
		WHERE room_id = $1 AND seq > $2
		ORDER BY seq ASC
		LIMIT $3`, rid, sinceSeq, limit)
	if err != nil {
		return contracts.A2AReadResponse{}, err
	}
	defer rows.Close()

	msgs := make([]contracts.A2ARoomMessage, 0)
	nextSeq := sinceSeq
	wakeRequired := false
	for rows.Next() {
		m, err := scanA2AMessage(rows)
		if err != nil {
			return contracts.A2AReadResponse{}, err
		}
		if m.Seq > nextSeq {
			nextSeq = m.Seq
		}
		mentioned := isMentioned(m, normAgent)
		if mentioned {
			wakeRequired = true
		}
		if onlyMentions && !mentioned {
			continue
		}
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		return contracts.A2AReadResponse{}, err
	}
	sortA2AMessagesDeterministic(msgs)
	openAsks, err := s.listOpenAsksSQL(ctx, rid)
	if err != nil {
		return contracts.A2AReadResponse{}, err
	}
	if normAgent != "" {
		_, _ = s.db.ExecContext(ctx, `
			UPDATE a2a_room_members
			SET last_read_seq = GREATEST(last_read_seq, $1), last_seen_at = $2
			WHERE room_id = $3 AND agent_id = $4`, nextSeq, now, rid, normAgent)
	}
	return contracts.A2AReadResponse{
		RoomID:       rid,
		Messages:     msgs,
		NextSeq:      nextSeq,
		RoomClock:    room.RoomClock,
		WakeRequired: wakeRequired,
		OpenAsks:     openAsks,
	}, nil
}

// PostMessage appends a single-writer ordered message to an open room.
// If reply_to or ask_id references an open ask, that ask transitions to answered automatically.
// Returns wake_targets (empty when no @mention -> zero agent wakeup).
func (s *A2ARoomStore) PostMessage(ctx context.Context, ownerID, roomID string, req contracts.A2APostMessageRequest) (contracts.A2APostResult, error) {
	owner := strings.TrimSpace(ownerID)
	rid, err := normalizeA2ARoomID(roomID)
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	sender, err := normalizeA2AAgentID(req.SenderAgent)
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	node := strings.TrimSpace(req.SenderNode)
	if node == "" {
		node = sender
	}
	if len(node) > 64 {
		node = node[:64]
	}
	body := strings.TrimSpace(req.Body)
	if body == "" || len(body) > MaxA2ABodyBytes {
		return contracts.A2APostResult{}, fmt.Errorf("%w: body is required (1..%d bytes)", ErrA2AInvalid, MaxA2ABodyBytes)
	}
	if contracts.ContainsProhibitedSecret(body) {
		return contracts.A2APostResult{}, ErrA2ASecretProhibited
	}
	kind := req.Kind
	if kind == "" {
		kind = contracts.A2AMsgPost
	}
	switch kind {
	case contracts.A2AMsgPost, contracts.A2AMsgAnswer, contracts.A2AMsgStatus:
	default:
		return contracts.A2APostResult{}, fmt.Errorf("%w: use AskAgent for kind=ask; got %q", ErrA2AInvalid, kind)
	}
	mentions, err := extractA2AMentions(req.Mentions, body)
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	replyTo := strings.TrimSpace(req.ReplyTo)
	askID := strings.TrimSpace(req.AskID)
	if askID == "" && replyTo != "" {
		askID = replyTo
	}
	if req.SenderSeq < 0 || req.LamportClock < 0 {
		return contracts.A2APostResult{}, fmt.Errorf("%w: sender_seq and lamport_clock must be non-negative", ErrA2AInvalid)
	}

	msgID, err := newA2AID("msg")
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	now := s.now()

	res, room, wakeMembers, err := s.appendMessage(ctx, owner, rid, appendParams{
		msgID:        msgID,
		sender:       sender,
		node:         node,
		reqSenderSeq: req.SenderSeq,
		reqClock:     req.LamportClock,
		kind:         kind,
		body:         body,
		mentions:     mentions,
		replyTo:      replyTo,
		answerAskID:  askID,
		now:          now,
	})
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	if len(res.WakeTargets) > 0 {
		if hook := s.getWakeupHook(); hook != nil {
			hook(ctx, room, res.Message, wakeMembers)
		}
	}
	return res, nil
}

// AskAgent posts a structured agent-to-agent question with code-enforced cycle detection
// and cross-hop budget halving (child_budget = floor(parent_budget / 2)).
func (s *A2ARoomStore) AskAgent(ctx context.Context, ownerID, roomID string, req contracts.A2AAskRequest) (contracts.A2APostResult, error) {
	owner := strings.TrimSpace(ownerID)
	rid, err := normalizeA2ARoomID(roomID)
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	sender, err := normalizeA2AAgentID(req.SenderAgent)
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	target, err := normalizeA2AAgentID(req.TargetAgent)
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	if sender == target {
		return contracts.A2APostResult{}, fmt.Errorf("%w: agent %q cannot ask itself", ErrA2ADeadlockCycle, sender)
	}
	node := strings.TrimSpace(req.SenderNode)
	if node == "" {
		node = sender
	}
	if len(node) > 64 {
		node = node[:64]
	}
	body := strings.TrimSpace(req.Body)
	if body == "" || len(body) > MaxA2ABodyBytes {
		return contracts.A2APostResult{}, fmt.Errorf("%w: ask body is required (1..%d bytes)", ErrA2AInvalid, MaxA2ABodyBytes)
	}
	if contracts.ContainsProhibitedSecret(body) {
		return contracts.A2APostResult{}, ErrA2ASecretProhibited
	}
	if req.SenderSeq < 0 || req.LamportClock < 0 || req.Budget < 0 {
		return contracts.A2APostResult{}, fmt.Errorf("%w: sender_seq, lamport_clock, and budget must be non-negative", ErrA2AInvalid)
	}
	mentions, err := extractA2AMentions([]string{target}, body)
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	msgID, err := newA2AID("ask")
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	now := s.now()

	res, room, wakeMembers, err := s.appendMessage(ctx, owner, rid, appendParams{
		msgID:        msgID,
		sender:       sender,
		node:         node,
		reqSenderSeq: req.SenderSeq,
		reqClock:     req.LamportClock,
		kind:         contracts.A2AMsgAsk,
		body:         body,
		mentions:     mentions,
		parentAskID:  strings.TrimSpace(req.ParentAskID),
		askTarget:    target,
		reqBudget:    req.Budget,
		now:          now,
	})
	if err != nil {
		return contracts.A2APostResult{}, err
	}
	if len(res.WakeTargets) > 0 {
		if hook := s.getWakeupHook(); hook != nil {
			hook(ctx, room, res.Message, wakeMembers)
		}
	}
	return res, nil
}

type appendParams struct {
	msgID        string
	sender       string
	node         string
	reqSenderSeq int64
	reqClock     int64
	kind         contracts.A2AMessageKind
	body         string
	mentions     []string
	replyTo      string
	answerAskID  string
	parentAskID  string
	askTarget    string
	reqBudget    int
	now          time.Time
}

func (s *A2ARoomStore) appendMessage(ctx context.Context, owner, rid string, p appendParams) (contracts.A2APostResult, contracts.A2ARoom, []contracts.A2ARoomMember, error) {
	if s.db == nil {
		return s.appendMessageMemory(owner, rid, p)
	}
	return s.appendMessageSQL(ctx, owner, rid, p)
}

func resolveAskLineage(room contracts.A2ARoom, sender, target string, reqBudget int, parent *contracts.A2ARoomMessage) (askChain []string, budget int, err error) {
	if parent == nil {
		budget = reqBudget
		if budget <= 0 || budget > room.DefaultAskBudget {
			budget = room.DefaultAskBudget
		}
		return []string{sender}, budget, nil
	}
	if parent.Kind != contracts.A2AMsgAsk {
		return nil, 0, ErrA2AParentAskNotFound
	}
	if parent.AskStatus != contracts.A2AAskOpen {
		return nil, 0, ErrA2AParentAskNotOpen
	}
	if slices.Contains(parent.AskChain, target) {
		return nil, 0, fmt.Errorf("%w: target %q already in ask chain %v", ErrA2ADeadlockCycle, target, parent.AskChain)
	}
	halved := parent.AskBudget / 2
	if halved <= 0 {
		return nil, 0, fmt.Errorf("%w: parent budget %d halves to 0", ErrA2ABudgetExhausted, parent.AskBudget)
	}
	budget = halved
	if reqBudget > 0 && reqBudget < halved {
		budget = reqBudget
	}
	chain := append([]string{}, parent.AskChain...)
	if !slices.Contains(chain, sender) {
		chain = append(chain, sender)
	}
	return chain, budget, nil
}

func (s *A2ARoomStore) appendMessageMemory(owner, rid string, p appendParams) (contracts.A2APostResult, contracts.A2ARoom, []contracts.A2ARoomMember, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	room, ok := s.memRooms[rid]
	if !ok || room.OwnerID != owner {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, ErrA2ARoomNotFound
	}
	if room.Status != contracts.A2ARoomOpen {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, ErrA2ARoomClosed
	}

	var maxClock, lastSenderSeq int64
	var parentAsk *contracts.A2ARoomMessage
	answerIdx := -1
	msgs := s.memMsgs[rid]
	for i := range msgs {
		m := &msgs[i]
		if m.LamportClock > maxClock {
			maxClock = m.LamportClock
		}
		if m.SenderAgent == p.sender && m.SenderSeq > lastSenderSeq {
			lastSenderSeq = m.SenderSeq
		}
		if p.parentAskID != "" && m.Kind == contracts.A2AMsgAsk && (m.AskID == p.parentAskID || m.MessageID == p.parentAskID) {
			cp := cloneA2AMessage(*m)
			parentAsk = &cp
		}
		if p.answerAskID != "" && m.Kind == contracts.A2AMsgAsk && m.AskStatus == contracts.A2AAskOpen &&
			(m.AskID == p.answerAskID || m.MessageID == p.answerAskID) {
			answerIdx = i
		}
	}

	senderSeq := lastSenderSeq + 1
	if p.reqSenderSeq > 0 && p.reqSenderSeq != senderSeq {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, fmt.Errorf("%w: expected sender_seq %d for %q, got %d", ErrA2ASenderSeqConflict, senderSeq, p.sender, p.reqSenderSeq)
	}
	nextClock := max(p.reqClock, maxClock) + 1

	msg := contracts.A2ARoomMessage{
		MessageID:    p.msgID,
		RoomID:       rid,
		SenderAgent:  p.sender,
		SenderNode:   p.node,
		SenderSeq:    senderSeq,
		LamportClock: nextClock,
		Kind:         p.kind,
		Body:         p.body,
		Mentions:     p.mentions,
		ReplyTo:      p.replyTo,
		CreatedAt:    p.now,
	}

	if p.kind == contracts.A2AMsgAsk {
		if p.parentAskID != "" && parentAsk == nil {
			return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, ErrA2AParentAskNotFound
		}
		chain, budget, err := resolveAskLineage(room, p.sender, p.askTarget, p.reqBudget, parentAsk)
		if err != nil {
			return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
		}
		msg.AskID = p.msgID
		msg.ParentAskID = p.parentAskID
		msg.AskTarget = p.askTarget
		msg.AskChain = chain
		msg.AskBudget = budget
		msg.AskStatus = contracts.A2AAskOpen
	} else if answerIdx >= 0 {
		msgs[answerIdx].AskStatus = contracts.A2AAskAnswered
		msg.AskID = msgs[answerIdx].AskID
		if msg.ReplyTo == "" {
			msg.ReplyTo = msgs[answerIdx].MessageID
		}
		if msg.Kind == contracts.A2AMsgPost {
			msg.Kind = contracts.A2AMsgAnswer
		}
		// Ensure original asker is mentioned on answer so they wake up if needed.
		if !slices.Contains(msg.Mentions, msgs[answerIdx].SenderAgent) && msgs[answerIdx].SenderAgent != p.sender {
			msg.Mentions = append(msg.Mentions, msgs[answerIdx].SenderAgent)
			sort.Strings(msg.Mentions)
		}
	}

	s.memSeq++
	msg.Seq = s.memSeq
	s.memMsgs[rid] = append(msgs, msg)
	room.UpdatedAt = p.now
	s.memRooms[rid] = room

	// Auto-touch member heartbeat if joined.
	if mb, ok := s.memMembers[rid][p.sender]; ok {
		mb.LastSeenAt = p.now
		s.memMembers[rid][p.sender] = mb
	}

	wakeTargets := computeWakeTargets(p.sender, msg.Mentions, msg.AskTarget)
	wakeMembers := make([]contracts.A2ARoomMember, 0, len(wakeTargets))
	for _, target := range wakeTargets {
		if mb, ok := s.memMembers[rid][target]; ok {
			wakeMembers = append(wakeMembers, cloneA2AMember(mb))
		} else {
			wakeMembers = append(wakeMembers, contracts.A2ARoomMember{RoomID: rid, AgentID: target})
		}
	}

	return contracts.A2APostResult{
		Message:     cloneA2AMessage(msg),
		WakeTargets: wakeTargets,
		RoomClock:   nextClock,
	}, s.enrichMemRoomLocked(room), wakeMembers, nil
}

func (s *A2ARoomStore) appendMessageSQL(ctx context.Context, owner, rid string, p appendParams) (contracts.A2APostResult, contracts.A2ARoom, []contracts.A2ARoomMember, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
	}
	defer tx.Rollback()

	var room contracts.A2ARoom
	var scopesJSON, statusStr string
	var closedAt sql.NullTime
	err = tx.QueryRowContext(ctx, `
		SELECT room_id, owner_id, title, topic, task_context, allowed_memory_scopes,
		       status, default_ask_budget, stale_timeout_seconds, created_by, created_at, updated_at, closed_at
		FROM a2a_rooms
		WHERE owner_id = $1 AND room_id = $2`, owner, rid).Scan(
		&room.RoomID, &room.OwnerID, &room.Title, &room.Topic, &room.TaskContext, &scopesJSON,
		&statusStr, &room.DefaultAskBudget, &room.StaleTimeoutSeconds, &room.CreatedBy,
		&room.CreatedAt, &room.UpdatedAt, &closedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, ErrA2ARoomNotFound
	}
	if err != nil {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
	}
	room.AllowedMemoryScopes = unmarshalStringSlice(scopesJSON)
	room.Status = contracts.A2ARoomStatus(statusStr)
	if closedAt.Valid {
		t := closedAt.Time.UTC()
		room.ClosedAt = &t
	}
	if room.Status != contracts.A2ARoomOpen {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, ErrA2ARoomClosed
	}

	var maxClock, lastSenderSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(lamport_clock), 0) FROM a2a_room_messages WHERE room_id = $1`, rid).Scan(&maxClock); err != nil {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(sender_seq), 0) FROM a2a_room_messages WHERE room_id = $1 AND sender_agent = $2`, rid, p.sender).Scan(&lastSenderSeq); err != nil {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
	}

	senderSeq := lastSenderSeq + 1
	if p.reqSenderSeq > 0 && p.reqSenderSeq != senderSeq {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, fmt.Errorf("%w: expected sender_seq %d for %q, got %d", ErrA2ASenderSeqConflict, senderSeq, p.sender, p.reqSenderSeq)
	}
	nextClock := max(p.reqClock, maxClock) + 1

	msg := contracts.A2ARoomMessage{
		MessageID:    p.msgID,
		RoomID:       rid,
		SenderAgent:  p.sender,
		SenderNode:   p.node,
		SenderSeq:    senderSeq,
		LamportClock: nextClock,
		Kind:         p.kind,
		Body:         p.body,
		Mentions:     p.mentions,
		ReplyTo:      p.replyTo,
		CreatedAt:    p.now,
	}

	if p.kind == contracts.A2AMsgAsk {
		var parent *contracts.A2ARoomMessage
		if p.parentAskID != "" {
			row := tx.QueryRowContext(ctx, `
				SELECT seq, message_id, room_id, sender_agent, sender_node, sender_seq, lamport_clock,
				       kind, body, mentions, reply_to, ask_id, parent_ask_id, ask_target, ask_chain, ask_budget, ask_status, created_at
				FROM a2a_room_messages
				WHERE room_id = $1 AND kind = 'ask' AND (ask_id = $2 OR message_id = $2)
				LIMIT 1`, rid, p.parentAskID)
			pm, perr := scanA2AMessage(row)
			if errors.Is(perr, sql.ErrNoRows) {
				return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, ErrA2AParentAskNotFound
			}
			if perr != nil {
				return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, perr
			}
			parent = &pm
		}
		chain, budget, err := resolveAskLineage(room, p.sender, p.askTarget, p.reqBudget, parent)
		if err != nil {
			return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
		}
		msg.AskID = p.msgID
		msg.ParentAskID = p.parentAskID
		msg.AskTarget = p.askTarget
		msg.AskChain = chain
		msg.AskBudget = budget
		msg.AskStatus = contracts.A2AAskOpen
	} else if p.answerAskID != "" {
		var askMsgID, askID, asker string
		err := tx.QueryRowContext(ctx, `
			SELECT message_id, ask_id, sender_agent
			FROM a2a_room_messages
			WHERE room_id = $1 AND kind = 'ask' AND ask_status = 'open' AND (ask_id = $2 OR message_id = $2)
			LIMIT 1`, rid, p.answerAskID).Scan(&askMsgID, &askID, &asker)
		if err == nil {
			if _, err := tx.ExecContext(ctx, `UPDATE a2a_room_messages SET ask_status = 'answered' WHERE room_id = $1 AND message_id = $2`, rid, askMsgID); err != nil {
				return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
			}
			msg.AskID = askID
			if msg.ReplyTo == "" {
				msg.ReplyTo = askMsgID
			}
			if msg.Kind == contracts.A2AMsgPost {
				msg.Kind = contracts.A2AMsgAnswer
			}
			if !slices.Contains(msg.Mentions, asker) && asker != p.sender {
				msg.Mentions = append(msg.Mentions, asker)
				sort.Strings(msg.Mentions)
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
		}
	}

	var seq int64
	err = tx.QueryRowContext(ctx, `
		INSERT INTO a2a_room_messages (
			message_id, room_id, sender_agent, sender_node, sender_seq, lamport_clock,
			kind, body, mentions, reply_to, ask_id, parent_ask_id, ask_target, ask_chain, ask_budget, ask_status, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
		RETURNING seq`,
		msg.MessageID, msg.RoomID, msg.SenderAgent, msg.SenderNode, msg.SenderSeq, msg.LamportClock,
		string(msg.Kind), msg.Body, marshalStringSlice(msg.Mentions), msg.ReplyTo, msg.AskID,
		msg.ParentAskID, msg.AskTarget, marshalStringSlice(msg.AskChain), msg.AskBudget, string(msg.AskStatus), p.now,
	).Scan(&seq)
	if err != nil {
		if isA2AUniqueErr(err) {
			return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, ErrA2ASenderSeqConflict
		}
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
	}
	msg.Seq = seq

	if _, err := tx.ExecContext(ctx, `UPDATE a2a_rooms SET updated_at = $1 WHERE room_id = $2`, p.now, rid); err != nil {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
	}
	_, _ = tx.ExecContext(ctx, `UPDATE a2a_room_members SET last_seen_at = $1 WHERE room_id = $2 AND agent_id = $3`, p.now, rid, p.sender)

	if err := tx.Commit(); err != nil {
		return contracts.A2APostResult{}, contracts.A2ARoom{}, nil, err
	}

	wakeTargets := computeWakeTargets(p.sender, msg.Mentions, msg.AskTarget)
	wakeMembers := make([]contracts.A2ARoomMember, 0, len(wakeTargets))
	if len(wakeTargets) > 0 {
		members, _ := s.listMembersSQL(ctx, rid)
		byAgent := make(map[string]contracts.A2ARoomMember, len(members))
		for _, mb := range members {
			byAgent[mb.AgentID] = mb
		}
		for _, target := range wakeTargets {
			if mb, ok := byAgent[target]; ok {
				wakeMembers = append(wakeMembers, mb)
			} else {
				wakeMembers = append(wakeMembers, contracts.A2ARoomMember{RoomID: rid, AgentID: target})
			}
		}
	}
	room.RoomClock = nextClock
	room.LatestSeq = seq
	room.UpdatedAt = p.now
	return contracts.A2APostResult{
		Message:     cloneA2AMessage(msg),
		WakeTargets: wakeTargets,
		RoomClock:   nextClock,
	}, room, wakeMembers, nil
}

// SweepStaleAsks is the deterministic zero-LLM Go watchdog: it marks stale open asks as timed_out
// and appends a watchdog notification mentioning the original asker so blocked rooms recover cleanly.
func (s *A2ARoomStore) SweepStaleAsks(ctx context.Context, ownerID, roomID string) (contracts.A2ASweepResult, error) {
	owner := strings.TrimSpace(ownerID)
	rid := strings.TrimSpace(roomID)
	if rid != "" {
		var err error
		rid, err = normalizeA2ARoomID(rid)
		if err != nil {
			return contracts.A2ASweepResult{}, err
		}
	}
	now := s.now()
	result := contracts.A2ASweepResult{WatchdogMsgs: []contracts.A2ARoomMessage{}}

	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		for id, room := range s.memRooms {
			if owner != "" && room.OwnerID != owner {
				continue
			}
			if rid != "" && id != rid {
				continue
			}
			if room.Status != contracts.A2ARoomOpen {
				continue
			}
			timeout := time.Duration(room.StaleTimeoutSeconds) * time.Second
			msgs := s.memMsgs[id]
			var maxClock, watchdogSeq int64
			for _, m := range msgs {
				if m.LamportClock > maxClock {
					maxClock = m.LamportClock
				}
				if m.SenderAgent == "watchdog" && m.SenderSeq > watchdogSeq {
					watchdogSeq = m.SenderSeq
				}
			}
			for i := range msgs {
				m := &msgs[i]
				if m.Kind != contracts.A2AMsgAsk || m.AskStatus != contracts.A2AAskOpen {
					continue
				}
				if now.Sub(m.CreatedAt) < timeout {
					continue
				}
				m.AskStatus = contracts.A2AAskTimedOut
				watchdogSeq++
				maxClock++
				s.memSeq++
				wid, err := newA2AID("wdg")
				if err != nil {
					return contracts.A2ASweepResult{}, err
				}
				wmsg := contracts.A2ARoomMessage{
					Seq:          s.memSeq,
					MessageID:    wid,
					RoomID:       id,
					SenderAgent:  "watchdog",
					SenderNode:   "assistant-core",
					SenderSeq:    watchdogSeq,
					LamportClock: maxClock,
					Kind:         contracts.A2AMsgWatchdog,
					Body:         fmt.Sprintf("Watchdog timeout: ask %s to @%s exceeded %ds without reply. @%s notified.", m.AskID, m.AskTarget, room.StaleTimeoutSeconds, m.SenderAgent),
					Mentions:     []string{m.SenderAgent},
					ReplyTo:      m.MessageID,
					AskID:        m.AskID,
					CreatedAt:    now,
				}
				msgs = append(msgs, wmsg)
				result.TimedOutCount++
				result.WatchdogMsgs = append(result.WatchdogMsgs, cloneA2AMessage(wmsg))
			}
			s.memMsgs[id] = msgs
			if result.TimedOutCount > 0 {
				room.UpdatedAt = now
				s.memRooms[id] = room
			}
		}
		return result, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	query := `
		SELECT r.room_id, r.stale_timeout_seconds, m.message_id, m.ask_id, m.sender_agent, m.ask_target, m.created_at
		FROM a2a_room_messages m
		JOIN a2a_rooms r ON r.room_id = m.room_id
		WHERE r.status = 'open' AND m.kind = 'ask' AND m.ask_status = 'open'`
	args := []any{}
	if owner != "" {
		args = append(args, owner)
		query += fmt.Sprintf(` AND r.owner_id = $%d`, len(args))
	}
	if rid != "" {
		args = append(args, rid)
		query += fmt.Sprintf(` AND r.room_id = $%d`, len(args))
	}
	query += ` ORDER BY m.created_at ASC, m.seq ASC`

	type staleAsk struct {
		roomID      string
		timeoutSec  int
		messageID   string
		askID       string
		asker       string
		target      string
		createdAt   time.Time
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return contracts.A2ASweepResult{}, err
	}
	var stale []staleAsk
	for rows.Next() {
		var item staleAsk
		if err := rows.Scan(&item.roomID, &item.timeoutSec, &item.messageID, &item.askID, &item.asker, &item.target, &item.createdAt); err != nil {
			rows.Close()
			return contracts.A2ASweepResult{}, err
		}
		if now.Sub(item.createdAt.UTC()) >= time.Duration(item.timeoutSec)*time.Second {
			stale = append(stale, item)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return contracts.A2ASweepResult{}, err
	}
	rows.Close()

	if len(stale) == 0 {
		return result, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.A2ASweepResult{}, err
	}
	defer tx.Rollback()

	for _, item := range stale {
		res, err := tx.ExecContext(ctx, `
			UPDATE a2a_room_messages SET ask_status = 'timed_out'
			WHERE room_id = $1 AND message_id = $2 AND ask_status = 'open'`, item.roomID, item.messageID)
		if err != nil {
			return contracts.A2ASweepResult{}, err
		}
		aff, err := res.RowsAffected()
		if err != nil || aff == 0 {
			continue
		}
		var maxClock, watchdogSeq int64
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(lamport_clock), 0) FROM a2a_room_messages WHERE room_id = $1`, item.roomID).Scan(&maxClock); err != nil {
			return contracts.A2ASweepResult{}, err
		}
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(sender_seq), 0) FROM a2a_room_messages WHERE room_id = $1 AND sender_agent = 'watchdog'`, item.roomID).Scan(&watchdogSeq); err != nil {
			return contracts.A2ASweepResult{}, err
		}
		wid, err := newA2AID("wdg")
		if err != nil {
			return contracts.A2ASweepResult{}, err
		}
		wmsg := contracts.A2ARoomMessage{
			MessageID:    wid,
			RoomID:       item.roomID,
			SenderAgent:  "watchdog",
			SenderNode:   "assistant-core",
			SenderSeq:    watchdogSeq + 1,
			LamportClock: maxClock + 1,
			Kind:         contracts.A2AMsgWatchdog,
			Body:         fmt.Sprintf("Watchdog timeout: ask %s to @%s exceeded %ds without reply. @%s notified.", item.askID, item.target, item.timeoutSec, item.asker),
			Mentions:     []string{item.asker},
			ReplyTo:      item.messageID,
			AskID:        item.askID,
			CreatedAt:    now,
		}
		if err := tx.QueryRowContext(ctx, `
			INSERT INTO a2a_room_messages (
				message_id, room_id, sender_agent, sender_node, sender_seq, lamport_clock,
				kind, body, mentions, reply_to, ask_id, parent_ask_id, ask_target, ask_chain, ask_budget, ask_status, created_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, '', '', '[]', 0, '', $12)
			RETURNING seq`,
			wmsg.MessageID, wmsg.RoomID, wmsg.SenderAgent, wmsg.SenderNode, wmsg.SenderSeq, wmsg.LamportClock,
			string(wmsg.Kind), wmsg.Body, marshalStringSlice(wmsg.Mentions), wmsg.ReplyTo, wmsg.AskID, now,
		).Scan(&wmsg.Seq); err != nil {
			return contracts.A2ASweepResult{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE a2a_rooms SET updated_at = $1 WHERE room_id = $2`, now, item.roomID); err != nil {
			return contracts.A2ASweepResult{}, err
		}
		result.TimedOutCount++
		result.WatchdogMsgs = append(result.WatchdogMsgs, wmsg)
	}
	if err := tx.Commit(); err != nil {
		return contracts.A2ASweepResult{}, err
	}
	return result, nil
}

// SearchRoomMemory enforces hard code-level private memory isolation for A2A rooms:
//   - Forbidden/private scopes (core, private, personal, persona, diary, etc.) are always rejected.
//   - Only scopes explicitly in room.AllowedMemoryScopes (plus "room:<room_id>") are searchable.
//   - Only DataClassPublic, ClaimSupported, verified (user_verified/observed), non-secret claims are returned.
func (s *A2ARoomStore) SearchRoomMemory(ctx context.Context, ledger SharedMemoryStore, ownerID, roomID string, req contracts.A2AMemorySearchRequest) (contracts.A2AMemorySearchResponse, error) {
	owner := strings.TrimSpace(ownerID)
	rid, err := normalizeA2ARoomID(roomID)
	if err != nil {
		return contracts.A2AMemorySearchResponse{}, err
	}
	var room contracts.A2ARoom
	if s.db == nil {
		s.mu.RLock()
		r, ok := s.memRooms[rid]
		s.mu.RUnlock()
		if !ok || r.OwnerID != owner {
			return contracts.A2AMemorySearchResponse{}, ErrA2ARoomNotFound
		}
		room = cloneA2ARoom(r)
	} else {
		room, err = s.getRoomSQL(ctx, owner, rid)
		if err != nil {
			return contracts.A2AMemorySearchResponse{}, err
		}
	}

	roomScope := "room:" + rid
	allowedSet := make(map[string]struct{}, len(room.AllowedMemoryScopes)+1)
	allowedList := make([]string, 0, len(room.AllowedMemoryScopes)+1)
	for _, sc := range append([]string{roomScope}, room.AllowedMemoryScopes...) {
		sc = strings.ToLower(strings.TrimSpace(sc))
		if sc == "" || IsForbiddenA2AMemoryScope(sc) {
			continue
		}
		if _, ok := allowedSet[sc]; !ok {
			allowedSet[sc] = struct{}{}
			allowedList = append(allowedList, sc)
		}
	}
	sort.Strings(allowedList)

	reqScope := strings.ToLower(strings.TrimSpace(req.Scope))
	if reqScope != "" {
		if IsForbiddenA2AMemoryScope(reqScope) {
			return contracts.A2AMemorySearchResponse{}, fmt.Errorf("%w: scope %q is hard-isolated from A2A rooms", ErrA2AScopeForbidden, reqScope)
		}
		if _, ok := allowedSet[reqScope]; !ok {
			return contracts.A2AMemorySearchResponse{}, fmt.Errorf("%w: scope %q is not in room allowlist", ErrA2AScopeForbidden, reqScope)
		}
	}

	resp := contracts.A2AMemorySearchResponse{
		RoomID:        rid,
		AllowedScopes: allowedList,
		Items:         []contracts.A2AMemorySearchItem{},
		IsolationNote: "private/personal/sensitive/restricted claims and core/persona/diary scopes are hard-isolated in code",
	}
	if ledger == nil || len(allowedList) == 0 {
		return resp, nil
	}

	maxItems := req.MaxItems
	if maxItems <= 0 {
		maxItems = DefaultA2AMemMaxItems
	}
	if maxItems > MaxA2AMemMaxItems {
		maxItems = MaxA2AMemMaxItems
	}
	maxChars := req.MaxChars
	if maxChars <= 0 {
		maxChars = DefaultA2AMemMaxChars
	}
	if maxChars > MaxA2AMemMaxChars {
		maxChars = MaxA2AMemMaxChars
	}
	query := strings.TrimSpace(req.Query)
	if len(query) > maxMemoryQueryBytes {
		return contracts.A2AMemorySearchResponse{}, fmt.Errorf("%w: query exceeds %d bytes", ErrA2AInvalid, maxMemoryQueryBytes)
	}

	targetScopes := allowedList
	if reqScope != "" {
		targetScopes = []string{reqScope}
	}
	agentActor := "a2a:" + rid
	if a := strings.TrimSpace(req.AgentID); a != "" {
		agentActor = "a2a:" + rid + ":" + a
	}

	seenID := make(map[string]struct{})
	usedChars := 0
	for _, sc := range targetScopes {
		if len(resp.Items) >= maxItems || usedChars >= maxChars {
			break
		}
		ret, err := ledger.Retrieve(WithDomain(ctx, contracts.DomainOps), contracts.MemoryRetrieveRequest{
			RequestID:         nextLane1MemoryRequestID("a2a-room-mem"),
			OwnerID:           owner,
			Actor:             agentActor,
			DeviceID:          "a2a-room:" + rid,
			Purpose:           "a2a_room",
			ModelRoute:        "pool/cloud-public",
			Scope:             sc,
			Keyword:           query,
			MaxItems:          maxItems * 2,
			MaxChars:          maxChars,
			IncludeUnverified: boolPointer(false),
		})
		if err != nil {
			return contracts.A2AMemorySearchResponse{}, err
		}
		resp.ExcludedCount += ret.ExcludedCount
		for _, item := range ret.Items {
			if _, dup := seenID[item.MemoryID]; dup {
				continue
			}
			// Defense-in-depth hard isolation in code regardless of ledger route settings.
			itemScope := strings.ToLower(strings.TrimSpace(item.Scope))
			if item.DataClass != contracts.DataClassPublic ||
				IsForbiddenA2AMemoryScope(itemScope) ||
				item.ClaimStatus != contracts.ClaimSupported ||
				(item.VerificationState != contracts.VerifyUserVerified && item.VerificationState != contracts.VerifyObserved) ||
				contracts.ContainsProhibitedSecret(item.ContentBody) ||
				contracts.ContainsProhibitedSecret(item.Subject) {
				resp.ExcludedCount++
				continue
			}
			if _, ok := allowedSet[itemScope]; !ok {
				resp.ExcludedCount++
				continue
			}
			entryChars := len(item.Subject) + len(item.ContentBody)
			if len(resp.Items) > 0 && usedChars+entryChars > maxChars {
				resp.ExcludedCount++
				continue
			}
			seenID[item.MemoryID] = struct{}{}
			usedChars += entryChars
			resp.Items = append(resp.Items, contracts.A2AMemorySearchItem{
				MemoryID:          item.MemoryID,
				Scope:             item.Scope,
				RecordType:        item.RecordType,
				Subject:           item.Subject,
				ContentBody:       item.ContentBody,
				Tags:              append([]string{}, item.Tags...),
				VerificationState: item.VerificationState,
				ServerRevision:    item.ServerRevision,
			})
			if len(resp.Items) >= maxItems {
				break
			}
		}
	}
	return resp, nil
}

func (s *A2ARoomStore) enrichMemRoomLocked(r contracts.A2ARoom) contracts.A2ARoom {
	cp := cloneA2ARoom(r)
	cp.MemberCount = len(s.memMembers[r.RoomID])
	for _, m := range s.memMsgs[r.RoomID] {
		if m.LamportClock > cp.RoomClock {
			cp.RoomClock = m.LamportClock
		}
		if m.Seq > cp.LatestSeq {
			cp.LatestSeq = m.Seq
		}
		if m.Kind == contracts.A2AMsgAsk && m.AskStatus == contracts.A2AAskOpen {
			cp.OpenAsksCount++
		}
	}
	return cp
}

func (s *A2ARoomStore) getRoomSQL(ctx context.Context, owner, rid string) (contracts.A2ARoom, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT
			r.room_id, r.owner_id, r.title, r.topic, r.task_context, r.allowed_memory_scopes,
			r.status, r.default_ask_budget, r.stale_timeout_seconds, r.created_by,
			r.created_at, r.updated_at, r.closed_at,
			COALESCE((SELECT MAX(m.lamport_clock) FROM a2a_room_messages m WHERE m.room_id = r.room_id), 0),
			COALESCE((SELECT MAX(m.seq) FROM a2a_room_messages m WHERE m.room_id = r.room_id), 0),
			(SELECT COUNT(*) FROM a2a_room_members mb WHERE mb.room_id = r.room_id),
			(SELECT COUNT(*) FROM a2a_room_messages m WHERE m.room_id = r.room_id AND m.ask_status = 'open')
		FROM a2a_rooms r
		WHERE r.owner_id = $1 AND r.room_id = $2`, owner, rid)
	room, err := scanA2ARoom(row)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.A2ARoom{}, ErrA2ARoomNotFound
	}
	return room, err
}

func (s *A2ARoomStore) listMembersSQL(ctx context.Context, rid string) ([]contracts.A2ARoomMember, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT room_id, agent_id, device_id, role, capabilities, last_read_seq, last_seen_at, joined_at
		FROM a2a_room_members
		WHERE room_id = $1
		ORDER BY agent_id ASC`, rid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]contracts.A2ARoomMember, 0)
	for rows.Next() {
		var m contracts.A2ARoomMember
		var roleStr, capsJSON string
		if err := rows.Scan(&m.RoomID, &m.AgentID, &m.DeviceID, &roleStr, &capsJSON, &m.LastReadSeq, &m.LastSeenAt, &m.JoinedAt); err != nil {
			return nil, err
		}
		m.Role = contracts.A2AMemberRole(roleStr)
		m.Capabilities = unmarshalStringSlice(capsJSON)
		m.LastSeenAt = m.LastSeenAt.UTC()
		m.JoinedAt = m.JoinedAt.UTC()
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *A2ARoomStore) listRecentMessagesSQL(ctx context.Context, rid string, limit int) ([]contracts.A2ARoomMessage, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, message_id, room_id, sender_agent, sender_node, sender_seq, lamport_clock,
		       kind, body, mentions, reply_to, ask_id, parent_ask_id, ask_target, ask_chain, ask_budget, ask_status, created_at
		FROM a2a_room_messages
		WHERE room_id = $1
		ORDER BY seq DESC
		LIMIT $2`, rid, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]contracts.A2ARoomMessage, 0)
	for rows.Next() {
		m, err := scanA2AMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sortA2AMessagesDeterministic(out)
	return out, nil
}

func (s *A2ARoomStore) listOpenAsksSQL(ctx context.Context, rid string) ([]contracts.A2ARoomMessage, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, message_id, room_id, sender_agent, sender_node, sender_seq, lamport_clock,
		       kind, body, mentions, reply_to, ask_id, parent_ask_id, ask_target, ask_chain, ask_budget, ask_status, created_at
		FROM a2a_room_messages
		WHERE room_id = $1 AND kind = 'ask' AND ask_status = 'open'
		ORDER BY lamport_clock ASC, sender_node ASC, seq ASC`, rid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]contracts.A2ARoomMessage, 0)
	for rows.Next() {
		m, err := scanA2AMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func scanA2ARoom(scanner interface{ Scan(...any) error }) (contracts.A2ARoom, error) {
	var r contracts.A2ARoom
	var scopesJSON, statusStr string
	var closedAt sql.NullTime
	if err := scanner.Scan(
		&r.RoomID, &r.OwnerID, &r.Title, &r.Topic, &r.TaskContext, &scopesJSON,
		&statusStr, &r.DefaultAskBudget, &r.StaleTimeoutSeconds, &r.CreatedBy,
		&r.CreatedAt, &r.UpdatedAt, &closedAt,
		&r.RoomClock, &r.LatestSeq, &r.MemberCount, &r.OpenAsksCount,
	); err != nil {
		return contracts.A2ARoom{}, err
	}
	r.AllowedMemoryScopes = unmarshalStringSlice(scopesJSON)
	r.Status = contracts.A2ARoomStatus(statusStr)
	r.CreatedAt = r.CreatedAt.UTC()
	r.UpdatedAt = r.UpdatedAt.UTC()
	if closedAt.Valid {
		t := closedAt.Time.UTC()
		r.ClosedAt = &t
	}
	return r, nil
}

func scanA2AMessage(scanner interface{ Scan(...any) error }) (contracts.A2ARoomMessage, error) {
	var m contracts.A2ARoomMessage
	var kindStr, mentionsJSON, askChainJSON, askStatusStr string
	if err := scanner.Scan(
		&m.Seq, &m.MessageID, &m.RoomID, &m.SenderAgent, &m.SenderNode, &m.SenderSeq, &m.LamportClock,
		&kindStr, &m.Body, &mentionsJSON, &m.ReplyTo, &m.AskID, &m.ParentAskID, &m.AskTarget,
		&askChainJSON, &m.AskBudget, &askStatusStr, &m.CreatedAt,
	); err != nil {
		return contracts.A2ARoomMessage{}, err
	}
	m.Kind = contracts.A2AMessageKind(kindStr)
	m.Mentions = unmarshalStringSlice(mentionsJSON)
	if chain := unmarshalStringSlice(askChainJSON); len(chain) > 0 {
		m.AskChain = chain
	}
	m.AskStatus = contracts.A2AAskStatus(askStatusStr)
	m.CreatedAt = m.CreatedAt.UTC()
	return m, nil
}
