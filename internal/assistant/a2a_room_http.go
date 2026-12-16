package assistant

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// SetA2ARoomStore binds the A2A collaboration room store and its owning principal to Server.
func (s *Server) SetA2ARoomStore(store *A2ARoomStore, ownerID string) {
	s.personaMu.Lock()
	s.a2aRoomStore = store
	s.a2aRoomOwnerID = strings.TrimSpace(ownerID)
	s.personaMu.Unlock()
}

func (s *Server) getA2ARoomStore() (*A2ARoomStore, string) {
	s.personaMu.Lock()
	defer s.personaMu.Unlock()
	return s.a2aRoomStore, s.a2aRoomOwnerID
}

func (s *Server) registerA2ARoomRoutes() {
	s.mux.HandleFunc("GET /v1/a2a/rooms", s.requireAuth(s.handleListA2ARooms))
	s.mux.HandleFunc("POST /v1/a2a/rooms", s.requireAuth(s.requireUserRole(s.handleCreateA2ARoom)))
	s.mux.HandleFunc("GET /v1/a2a/rooms/{id}", s.requireAuth(s.handleGetA2ARoom))
	s.mux.HandleFunc("POST /v1/a2a/rooms/{id}/join", s.requireAuth(s.handleJoinA2ARoom))
	s.mux.HandleFunc("GET /v1/a2a/rooms/{id}/messages", s.requireAuth(s.handleReadA2AMessages))
	s.mux.HandleFunc("POST /v1/a2a/rooms/{id}/messages", s.requireAuth(s.handlePostA2AMessage))
	s.mux.HandleFunc("POST /v1/a2a/rooms/{id}/ask", s.requireAuth(s.handleAskA2AAgent))
	s.mux.HandleFunc("POST /v1/a2a/rooms/{id}/memory/search", s.requireAuth(s.handleSearchA2ARoomMemory))
	s.mux.HandleFunc("POST /v1/a2a/rooms/{id}/sweep", s.requireAuth(s.handleSweepA2ARoom))
	s.mux.HandleFunc("POST /v1/a2a/rooms/{id}/close", s.requireAuth(s.requireUserRole(s.handleCloseA2ARoom)))
}

// resolveA2AOwner validates that the caller (operator, user, worker, or verifier) belongs to the
// room store's owner_id and returns the active store + owner.
func (s *Server) resolveA2AOwner(w http.ResponseWriter, r *http.Request) (*A2ARoomStore, string, DeviceIdentity, bool, bool) {
	st, configuredOwner := s.getA2ARoomStore()
	if st == nil {
		writeAPIError(w, http.StatusNotImplemented, "a2a_rooms_disabled", "a2a room store is not configured")
		return nil, "", DeviceIdentity{}, false, false
	}
	id, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity)
	if bound {
		role := strings.ToLower(strings.TrimSpace(id.Role))
		if role != "" && role != "user" && role != "worker" && role != "verifier" && role != "dispatcher" {
			writeAPIError(w, http.StatusForbidden, "forbidden", "device role is not authorized for a2a rooms")
			return nil, "", DeviceIdentity{}, true, false
		}
		if configuredOwner != "" && id.OwnerID != configuredOwner {
			writeAPIError(w, http.StatusForbidden, "forbidden", "a2a room access restricted to owning principal")
			return nil, "", DeviceIdentity{}, true, false
		}
		owner := configuredOwner
		if owner == "" {
			owner = strings.TrimSpace(id.OwnerID)
		}
		if owner == "" {
			writeAPIError(w, http.StatusForbidden, "forbidden", "a2a room owner identity missing")
			return nil, "", DeviceIdentity{}, true, false
		}
		return st, owner, id, true, true
	}
	owner := configuredOwner
	if owner == "" {
		owner = strings.TrimSpace(r.URL.Query().Get("owner_id"))
	}
	if owner == "" {
		writeAPIError(w, http.StatusNotImplemented, "a2a_rooms_disabled", "a2a room owner is not configured")
		return nil, "", DeviceIdentity{}, false, false
	}
	return st, owner, DeviceIdentity{}, false, true
}

func decodeA2AJSON(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) bool {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "failed to read request body")
		return false
	}
	if int64(len(raw)) > maxBytes {
		writeAPIError(w, http.StatusRequestEntityTooLarge, "body_too_large", "request body exceeds size limit")
		return false
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return true
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "invalid JSON body")
		return false
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "trailing JSON data")
		return false
	}
	return true
}

func writeA2AStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrA2ARoomNotFound), errors.Is(err, ErrA2AParentAskNotFound):
		writeAPIError(w, http.StatusNotFound, "a2a_not_found", err.Error())
	case errors.Is(err, ErrA2ARoomExists):
		writeAPIError(w, http.StatusConflict, "a2a_room_exists", err.Error())
	case errors.Is(err, ErrA2ARoomClosed), errors.Is(err, ErrA2AParentAskNotOpen):
		writeAPIError(w, http.StatusConflict, "a2a_conflict", err.Error())
	case errors.Is(err, ErrA2ASenderSeqConflict):
		writeAPIError(w, http.StatusConflict, "a2a_sender_seq_conflict", err.Error())
	case errors.Is(err, ErrA2ADeadlockCycle):
		writeAPIError(w, http.StatusConflict, "a2a_deadlock_cycle", err.Error())
	case errors.Is(err, ErrA2ABudgetExhausted):
		writeAPIError(w, http.StatusTooManyRequests, "a2a_budget_exhausted", err.Error())
	case errors.Is(err, ErrA2AScopeForbidden):
		writeAPIError(w, http.StatusForbidden, "a2a_scope_forbidden", err.Error())
	case errors.Is(err, ErrA2ASecretProhibited):
		writeAPIError(w, http.StatusBadRequest, "a2a_secret_prohibited", err.Error())
	case errors.Is(err, ErrA2AInvalid):
		writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
	default:
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "a2a room operation failed")
	}
}

func (s *Server) handleListA2ARooms(w http.ResponseWriter, r *http.Request) {
	st, owner, _, _, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	rooms, err := st.ListRooms(r.Context(), owner, status)
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rooms": rooms})
}

func (s *Server) handleCreateA2ARoom(w http.ResponseWriter, r *http.Request) {
	st, owner, id, bound, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	var req contracts.A2ACreateRoomRequest
	if !decodeA2AJSON(w, r, 32<<10, &req) {
		return
	}
	if req.CreatedBy == "" {
		if bound && id.DeviceID != "" {
			req.CreatedBy = id.DeviceID
		} else {
			req.CreatedBy = "super-agent"
		}
	}
	room, err := st.CreateRoom(r.Context(), owner, req)
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, room)
}

func (s *Server) handleGetA2ARoom(w http.ResponseWriter, r *http.Request) {
	st, owner, _, _, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	limit := int(parseQueryInt64(r.URL.Query().Get("limit"), DefaultA2AReadLimit))
	detail, err := st.GetRoomDetail(r.Context(), owner, r.PathValue("id"), limit)
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleJoinA2ARoom(w http.ResponseWriter, r *http.Request) {
	st, owner, id, bound, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	var req contracts.A2AJoinRoomRequest
	if !decodeA2AJSON(w, r, 16<<10, &req) {
		return
	}
	if bound && id.DeviceID != "" {
		// Pin device_id to the authenticated device token when bound.
		req.DeviceID = id.DeviceID
		// Prevent a worker device from self-promoting to super role.
		if id.Role != "user" && req.Role == contracts.A2ARoleSuper {
			writeAPIError(w, http.StatusForbidden, "forbidden", "worker devices cannot join with super role")
			return
		}
	}
	member, err := st.JoinRoom(r.Context(), owner, r.PathValue("id"), req)
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, member)
}

func (s *Server) handleReadA2AMessages(w http.ResponseWriter, r *http.Request) {
	st, owner, _, _, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	sinceSeq := parseQueryInt64(q.Get("since_seq"), 0)
	limit := int(parseQueryInt64(q.Get("limit"), DefaultA2AReadLimit))
	agentID := strings.TrimSpace(q.Get("agent_id"))
	onlyMentions, _ := strconv.ParseBool(strings.TrimSpace(q.Get("only_mentions")))

	resp, err := st.ReadSince(r.Context(), owner, r.PathValue("id"), agentID, sinceSeq, limit, onlyMentions)
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handlePostA2AMessage(w http.ResponseWriter, r *http.Request) {
	st, owner, id, bound, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	var req contracts.A2APostMessageRequest
	if !decodeA2AJSON(w, r, 32<<10, &req) {
		return
	}
	if bound && id.DeviceID != "" {
		req.SenderNode = id.DeviceID
	}
	res, err := st.PostMessage(r.Context(), owner, r.PathValue("id"), req)
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (s *Server) handleAskA2AAgent(w http.ResponseWriter, r *http.Request) {
	st, owner, id, bound, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	var req contracts.A2AAskRequest
	if !decodeA2AJSON(w, r, 32<<10, &req) {
		return
	}
	if bound && id.DeviceID != "" {
		req.SenderNode = id.DeviceID
	}
	res, err := st.AskAgent(r.Context(), owner, r.PathValue("id"), req)
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (s *Server) handleSearchA2ARoomMemory(w http.ResponseWriter, r *http.Request) {
	st, owner, _, _, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	var req contracts.A2AMemorySearchRequest
	if !decodeA2AJSON(w, r, 16<<10, &req) {
		return
	}
	res, err := st.SearchRoomMemory(r.Context(), s.ledger, owner, r.PathValue("id"), req)
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSweepA2ARoom(w http.ResponseWriter, r *http.Request) {
	st, owner, _, _, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	res, err := st.SweepStaleAsks(r.Context(), owner, r.PathValue("id"))
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleCloseA2ARoom(w http.ResponseWriter, r *http.Request) {
	st, owner, _, _, ok := s.resolveA2AOwner(w, r)
	if !ok {
		return
	}
	room, err := st.CloseRoom(r.Context(), owner, r.PathValue("id"))
	if err != nil {
		writeA2AStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, room)
}
