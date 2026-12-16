package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	defaultProtocolVersion = "2024-11-05"
	serverName             = "personal-mesh-a2a"
	serverVersion          = "1.0.0"
)

// ServerConfig binds the default agent identity for the 5-tool MCP bridge.
type ServerConfig struct {
	AgentID  string
	DeviceID string
	Role     contracts.A2AMemberRole
}

// Server implements an MCP JSON-RPC 2.0 stdio server exposing exactly 5 A2A room tools:
//   1. room_list_or_join
//   2. room_read_since
//   3. room_post
//   4. room_ask
//   5. memory_search
type Server struct {
	client *CoreClient
	cfg    ServerConfig

	mu         sync.Mutex
	roomClocks map[string]int64
}

// NewServer constructs an MCP stdio server backed by CoreClient.
func NewServer(client *CoreClient, cfg ServerConfig) (*Server, error) {
	if client == nil {
		return nil, errors.New("mcp: core client is required")
	}
	if strings.TrimSpace(cfg.AgentID) == "" {
		cfg.AgentID = "mcp-agent"
	}
	if cfg.Role == "" {
		cfg.Role = contracts.A2ARoleWorker
	}
	return &Server{
		client:     client,
		cfg:        cfg,
		roomClocks: make(map[string]int64),
	}, nil
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

type toolCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolCallResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

// ServeStdio reads newline-delimited JSON-RPC 2.0 messages from r and writes responses to w.
func (s *Server) ServeStdio(ctx context.Context, r io.Reader, w io.Writer) error {
	br := bufio.NewReaderSize(r, 64<<10)
	bw := bufio.NewWriter(w)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		line, err := br.ReadBytes('\n')
		if len(bytesTrimSpace(line)) > 0 {
			if resp := s.HandleRaw(ctx, line); resp != nil {
				encoded, merr := json.Marshal(resp)
				if merr != nil {
					return merr
				}
				if _, werr := bw.Write(encoded); werr != nil {
					return werr
				}
				if err := bw.WriteByte('\n'); err != nil {
					return err
				}
				if err := bw.Flush(); err != nil {
					return err
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func bytesTrimSpace(b []byte) []byte {
	return []byte(strings.TrimSpace(string(b)))
}

// HandleRaw processes a single JSON-RPC 2.0 request frame and returns nil for notifications.
func (s *Server) HandleRaw(ctx context.Context, raw []byte) *rpcResponse {
	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &rpcError{Code: -32700, Message: "parse error"},
		}
	}
	if req.JSONRPC != "" && req.JSONRPC != "2.0" {
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      nonNullID(req.ID),
			Error:   &rpcError{Code: -32600, Message: "unsupported jsonrpc version"},
		}
	}
	isNotification := len(req.ID) == 0 || string(req.ID) == "null"

	switch req.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &params)
		ver := defaultProtocolVersion
		if params.ProtocolVersion == "2024-11-05" || params.ProtocolVersion == "2025-03-26" {
			ver = params.ProtocolVersion
		}
		if isNotification {
			return nil
		}
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": ver,
				"capabilities": map[string]any{
					"tools": map[string]any{},
				},
				"serverInfo": map[string]any{
					"name":    serverName,
					"version": serverVersion,
				},
			},
		}

	case "notifications/initialized", "notifications/cancelled":
		return nil

	case "ping":
		if isNotification {
			return nil
		}
		return &rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}

	case "tools/list":
		if isNotification {
			return nil
		}
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": s.toolDefinitions()},
		}

	case "tools/call":
		if isNotification {
			return nil
		}
		var params toolCallParams
		if err := json.Unmarshal(req.Params, &params); err != nil || strings.TrimSpace(params.Name) == "" {
			return &rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid tools/call params"},
			}
		}
		result, rpcErr := s.dispatchTool(ctx, params.Name, params.Arguments)
		if rpcErr != nil {
			return &rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: rpcErr}
		}
		return &rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: result}

	default:
		if isNotification {
			return nil
		}
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)},
		}
	}
}

func nonNullID(id json.RawMessage) json.RawMessage {
	if len(id) == 0 {
		return json.RawMessage("null")
	}
	return id
}

func (s *Server) toolDefinitions() []toolDefinition {
	return []toolDefinition{
		{
			Name:        "room_list_or_join",
			Description: "List open A2A collaboration rooms, join a room by room_id as this agent, or create a task-scoped room (owner/user role only).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"room_id":               map[string]any{"type": "string", "description": "Optional room_id to join (or create if create_if_missing=true). Omit to list rooms."},
					"status":                map[string]any{"type": "string", "enum": []string{"open", "closed"}, "description": "Filter status when listing rooms (defaults to open)."},
					"agent_id":              map[string]any{"type": "string", "description": "Optional agent handle override when joining."},
					"role":                  map[string]any{"type": "string", "enum": []string{"super", "worker", "reviewer", "observer"}, "description": "Participant role when joining."},
					"capabilities":          map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Capabilities advertised by this agent."},
					"create_if_missing":     map[string]any{"type": "boolean", "description": "Create the room if it does not exist (requires user/operator token)."},
					"title":                 map[string]any{"type": "string", "description": "Room title when creating a new room."},
					"topic":                 map[string]any{"type": "string", "description": "Short topic when creating a new room."},
					"task_context":          map[string]any{"type": "string", "description": "Task-scoped context projected into the room (no private owner memory)."},
					"allowed_memory_scopes": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Explicitly permitted public memory scopes for the room."},
					"default_ask_budget":    map[string]any{"type": "integer", "description": "Initial cross-hop ask budget (1..16, default 4)."},
				},
			},
		},
		{
			Name:        "room_read_since",
			Description: "Read A2A room messages from a resumable cursor (since_seq), deterministically ordered by (lamport_clock, sender_node, seq). Sets wake_required=true only when this agent was @mentioned or asked.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"room_id"},
				"properties": map[string]any{
					"room_id":       map[string]any{"type": "string", "description": "Target A2A room_id."},
					"since_seq":     map[string]any{"type": "integer", "description": "Last seen message seq cursor (0 reads from start)."},
					"limit":         map[string]any{"type": "integer", "description": "Maximum messages to return (default 100, max 250)."},
					"agent_id":      map[string]any{"type": "string", "description": "Agent handle for wake_required calculation and cursor tracking."},
					"only_mentions": map[string]any{"type": "boolean", "description": "When true, return only messages that @mention or ask this agent."},
				},
			},
		},
		{
			Name:        "room_post",
			Description: "Append a single-writer ordered message to an A2A room. Supports @mention wakeups (zero wakeup when unmentioned) and auto-closes open asks when reply_to/ask_id is supplied.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"room_id", "body"},
				"properties": map[string]any{
					"room_id":       map[string]any{"type": "string", "description": "Target A2A room_id."},
					"body":          map[string]any{"type": "string", "description": "Message text (may contain @agent handles)."},
					"mentions":      map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Additional explicit @agent handles to wake."},
					"reply_to":      map[string]any{"type": "string", "description": "Optional message_id being replied to (auto-closes matching open ask)."},
					"ask_id":        map[string]any{"type": "string", "description": "Optional ask_id being answered."},
					"kind":          map[string]any{"type": "string", "enum": []string{"post", "answer", "status"}, "description": "Message kind (default post)."},
					"agent_id":      map[string]any{"type": "string", "description": "Optional sender_agent override."},
					"sender_seq":    map[string]any{"type": "integer", "description": "Optional explicit single-writer sequence assertion."},
					"lamport_clock": map[string]any{"type": "integer", "description": "Optional caller Lamport clock."},
				},
			},
		},
		{
			Name:        "room_ask",
			Description: "Submit a structured agent-to-agent question guarded by server-enforced deadlock cycle detection and cross-hop budget halving (child_budget = floor(parent_budget / 2)).",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"room_id", "target_agent", "body"},
				"properties": map[string]any{
					"room_id":       map[string]any{"type": "string", "description": "Target A2A room_id."},
					"target_agent":  map[string]any{"type": "string", "description": "Target agent handle being asked."},
					"body":          map[string]any{"type": "string", "description": "Question text."},
					"parent_ask_id": map[string]any{"type": "string", "description": "Parent ask_id when delegating a sub-question (triggers cycle check + budget halving)."},
					"budget":        map[string]any{"type": "integer", "description": "Optional ask budget cap."},
					"agent_id":      map[string]any{"type": "string", "description": "Optional sender_agent override."},
				},
			},
		},
		{
			Name:        "memory_search",
			Description: "Read-only search over room-allowed public shared memory. Private/personal/sensitive/restricted claims and core/persona/diary scopes are hard-isolated in code.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"room_id"},
				"properties": map[string]any{
					"room_id":   map[string]any{"type": "string", "description": "Target A2A room_id defining allowed memory scopes."},
					"query":     map[string]any{"type": "string", "description": "Optional keyword query."},
					"scope":     map[string]any{"type": "string", "description": "Optional specific public scope (must be in room allowlist)."},
					"max_items": map[string]any{"type": "integer", "description": "Maximum memory items (default 8, max 20)."},
					"agent_id":  map[string]any{"type": "string", "description": "Optional agent handle for audit attribution."},
				},
			},
		},
	}
}

func (s *Server) dispatchTool(ctx context.Context, name string, rawArgs json.RawMessage) (toolCallResult, *rpcError) {
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage("{}")
	}
	switch name {
	case "room_list_or_join":
		return s.toolRoomListOrJoin(ctx, rawArgs), nil
	case "room_read_since":
		return s.toolRoomReadSince(ctx, rawArgs), nil
	case "room_post":
		return s.toolRoomPost(ctx, rawArgs), nil
	case "room_ask":
		return s.toolRoomAsk(ctx, rawArgs), nil
	case "memory_search":
		return s.toolMemorySearch(ctx, rawArgs), nil
	default:
		return toolCallResult{}, &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", name)}
	}
}

func (s *Server) effectiveAgent(override string) string {
	if a := strings.TrimSpace(override); a != "" {
		return a
	}
	return s.cfg.AgentID
}

func (s *Server) observeClock(roomID string, clock int64) {
	if roomID == "" || clock <= 0 {
		return
	}
	s.mu.Lock()
	if clock > s.roomClocks[roomID] {
		s.roomClocks[roomID] = clock
	}
	s.mu.Unlock()
}

func (s *Server) currentClock(roomID string, explicit int64) int64 {
	s.mu.Lock()
	known := s.roomClocks[roomID]
	s.mu.Unlock()
	if explicit > known {
		return explicit
	}
	return known
}

func (s *Server) toolRoomListOrJoin(ctx context.Context, rawArgs json.RawMessage) toolCallResult {
	var args struct {
		RoomID              string                  `json:"room_id"`
		Status              string                  `json:"status"`
		AgentID             string                  `json:"agent_id"`
		Role                contracts.A2AMemberRole `json:"role"`
		Capabilities        []string                `json:"capabilities"`
		CreateIfMissing     bool                    `json:"create_if_missing"`
		Title               string                  `json:"title"`
		Topic               string                  `json:"topic"`
		TaskContext         string                  `json:"task_context"`
		AllowedMemoryScopes []string                `json:"allowed_memory_scopes"`
		DefaultAskBudget    int                     `json:"default_ask_budget"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return errToolResult("invalid_arguments", err.Error())
	}
	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" && !args.CreateIfMissing {
		status := strings.TrimSpace(args.Status)
		if status == "" {
			status = "open"
		}
		rooms, err := s.client.ListRooms(ctx, status)
		if err != nil {
			return apiErrToolResult(err)
		}
		return okToolResult(map[string]any{"rooms": rooms})
	}

	var createdRoom *contracts.A2ARoom
	if args.CreateIfMissing {
		title := strings.TrimSpace(args.Title)
		if title == "" {
			title = roomID
		}
		room, err := s.client.CreateRoom(ctx, contracts.A2ACreateRoomRequest{
			RoomID:              roomID,
			Title:               title,
			Topic:               args.Topic,
			TaskContext:         args.TaskContext,
			AllowedMemoryScopes: args.AllowedMemoryScopes,
			DefaultAskBudget:    args.DefaultAskBudget,
			CreatedBy:           s.effectiveAgent(args.AgentID),
		})
		if err != nil {
			var apiErr *APIError
			if !(errors.As(err, &apiErr) && apiErr.Code == "a2a_room_exists" && roomID != "") {
				return apiErrToolResult(err)
			}
		} else {
			createdRoom = &room
			roomID = room.RoomID
		}
	}

	role := args.Role
	if role == "" {
		role = s.cfg.Role
	}
	member, err := s.client.JoinRoom(ctx, roomID, contracts.A2AJoinRoomRequest{
		AgentID:      s.effectiveAgent(args.AgentID),
		DeviceID:     s.cfg.DeviceID,
		Role:         role,
		Capabilities: args.Capabilities,
	})
	if err != nil {
		return apiErrToolResult(err)
	}
	detail, err := s.client.GetRoom(ctx, roomID, 20)
	if err != nil {
		return apiErrToolResult(err)
	}
	s.observeClock(roomID, detail.Room.RoomClock)
	out := map[string]any{
		"joined":      true,
		"member":      member,
		"room":        detail.Room,
		"members":     detail.Members,
		"open_asks":   detail.OpenAsks,
		"recent_msgs": detail.Messages,
	}
	if createdRoom != nil {
		out["created"] = true
	}
	return okToolResult(out)
}

func (s *Server) toolRoomReadSince(ctx context.Context, rawArgs json.RawMessage) toolCallResult {
	var args struct {
		RoomID       string `json:"room_id"`
		SinceSeq     int64  `json:"since_seq"`
		Limit        int    `json:"limit"`
		AgentID      string `json:"agent_id"`
		OnlyMentions bool   `json:"only_mentions"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return errToolResult("invalid_arguments", err.Error())
	}
	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" {
		return errToolResult("invalid_arguments", "room_id is required")
	}
	resp, err := s.client.ReadSince(ctx, roomID, s.effectiveAgent(args.AgentID), args.SinceSeq, args.Limit, args.OnlyMentions)
	if err != nil {
		return apiErrToolResult(err)
	}
	s.observeClock(roomID, resp.RoomClock)
	return okToolResult(resp)
}

func (s *Server) toolRoomPost(ctx context.Context, rawArgs json.RawMessage) toolCallResult {
	var args struct {
		RoomID       string                   `json:"room_id"`
		Body         string                   `json:"body"`
		Mentions     []string                 `json:"mentions"`
		ReplyTo      string                   `json:"reply_to"`
		AskID        string                   `json:"ask_id"`
		Kind         contracts.A2AMessageKind `json:"kind"`
		AgentID      string                   `json:"agent_id"`
		SenderSeq    int64                    `json:"sender_seq"`
		LamportClock int64                    `json:"lamport_clock"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return errToolResult("invalid_arguments", err.Error())
	}
	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" || strings.TrimSpace(args.Body) == "" {
		return errToolResult("invalid_arguments", "room_id and body are required")
	}
	res, err := s.client.PostMessage(ctx, roomID, contracts.A2APostMessageRequest{
		SenderAgent:  s.effectiveAgent(args.AgentID),
		SenderNode:   s.cfg.DeviceID,
		SenderSeq:    args.SenderSeq,
		LamportClock: s.currentClock(roomID, args.LamportClock),
		Kind:         args.Kind,
		Body:         args.Body,
		Mentions:     args.Mentions,
		ReplyTo:      args.ReplyTo,
		AskID:        args.AskID,
	})
	if err != nil {
		return apiErrToolResult(err)
	}
	s.observeClock(roomID, res.RoomClock)
	return okToolResult(res)
}

func (s *Server) toolRoomAsk(ctx context.Context, rawArgs json.RawMessage) toolCallResult {
	var args struct {
		RoomID      string `json:"room_id"`
		TargetAgent string `json:"target_agent"`
		Body        string `json:"body"`
		ParentAskID string `json:"parent_ask_id"`
		Budget      int    `json:"budget"`
		AgentID     string `json:"agent_id"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return errToolResult("invalid_arguments", err.Error())
	}
	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" || strings.TrimSpace(args.TargetAgent) == "" || strings.TrimSpace(args.Body) == "" {
		return errToolResult("invalid_arguments", "room_id, target_agent, and body are required")
	}
	res, err := s.client.AskAgent(ctx, roomID, contracts.A2AAskRequest{
		SenderAgent:  s.effectiveAgent(args.AgentID),
		SenderNode:   s.cfg.DeviceID,
		LamportClock: s.currentClock(roomID, 0),
		TargetAgent:  args.TargetAgent,
		Body:         args.Body,
		ParentAskID:  args.ParentAskID,
		Budget:       args.Budget,
	})
	if err != nil {
		return apiErrToolResult(err)
	}
	s.observeClock(roomID, res.RoomClock)
	return okToolResult(res)
}

func (s *Server) toolMemorySearch(ctx context.Context, rawArgs json.RawMessage) toolCallResult {
	var args struct {
		RoomID   string `json:"room_id"`
		Query    string `json:"query"`
		Scope    string `json:"scope"`
		MaxItems int    `json:"max_items"`
		AgentID  string `json:"agent_id"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return errToolResult("invalid_arguments", err.Error())
	}
	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" {
		return errToolResult("invalid_arguments", "room_id is required")
	}
	res, err := s.client.SearchRoomMemory(ctx, roomID, contracts.A2AMemorySearchRequest{
		AgentID:  s.effectiveAgent(args.AgentID),
		Query:    args.Query,
		Scope:    args.Scope,
		MaxItems: args.MaxItems,
	})
	if err != nil {
		return apiErrToolResult(err)
	}
	return okToolResult(res)
}

func okToolResult(payload any) toolCallResult {
	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return errToolResult("encode_error", err.Error())
	}
	return toolCallResult{
		Content: []toolContent{{Type: "text", Text: string(raw)}},
	}
}

func errToolResult(code, message string) toolCallResult {
	raw, _ := json.Marshal(map[string]string{"code": code, "error": message})
	return toolCallResult{
		Content: []toolContent{{Type: "text", Text: string(raw)}},
		IsError: true,
	}
}

func apiErrToolResult(err error) toolCallResult {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		code := apiErr.Code
		if code == "" {
			code = "api_error"
		}
		return errToolResult(code, apiErr.Message)
	}
	return errToolResult("transport_error", err.Error())
}
