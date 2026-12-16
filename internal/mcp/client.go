package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// CoreClient communicates with assistant-core's authenticated A2A Room HTTP API.
type CoreClient struct {
	baseURL    string
	token      string
	httpClient *http.Client
}

// APIError captures a structured HTTP error response from assistant-core.
type APIError struct {
	StatusCode int    `json:"status_code"`
	Code       string `json:"code"`
	Message    string `json:"error"`
}

func (e *APIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("%s (%d): %s", e.Code, e.StatusCode, e.Message)
	}
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message)
}

// NewCoreClient constructs a fail-closed HTTP client for assistant-core.
func NewCoreClient(baseURL, token string, client *http.Client) (*CoreClient, error) {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("mcp: valid http(s) core_url is required")
	}
	tok := strings.TrimSpace(token)
	if tok == "" {
		return nil, errors.New("mcp: auth token is required (fail-closed)")
	}
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	return &CoreClient{
		baseURL:    strings.TrimRight(u.String(), "/"),
		token:      tok,
		httpClient: client,
	}, nil
}

func (c *CoreClient) doJSON(ctx context.Context, method, path string, body any, out any) error {
	var bodyReader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("request %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		apiErr := &APIError{StatusCode: resp.StatusCode, Message: strings.TrimSpace(string(raw))}
		var parsed struct {
			Code  string `json:"code"`
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &parsed) == nil && (parsed.Code != "" || parsed.Error != "") {
			apiErr.Code = parsed.Code
			apiErr.Message = parsed.Error
		}
		return apiErr
	}
	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode response: %w", err)
		}
	}
	return nil
}

func (c *CoreClient) ListRooms(ctx context.Context, status string) ([]contracts.A2ARoom, error) {
	path := "/v1/a2a/rooms"
	if s := strings.TrimSpace(status); s != "" {
		path += "?status=" + url.QueryEscape(s)
	}
	var out struct {
		Rooms []contracts.A2ARoom `json:"rooms"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	if out.Rooms == nil {
		out.Rooms = []contracts.A2ARoom{}
	}
	return out.Rooms, nil
}

func (c *CoreClient) CreateRoom(ctx context.Context, req contracts.A2ACreateRoomRequest) (contracts.A2ARoom, error) {
	var out contracts.A2ARoom
	err := c.doJSON(ctx, http.MethodPost, "/v1/a2a/rooms", req, &out)
	return out, err
}

func (c *CoreClient) GetRoom(ctx context.Context, roomID string, limit int) (contracts.A2ARoomDetail, error) {
	path := "/v1/a2a/rooms/" + url.PathEscape(roomID)
	if limit > 0 {
		path += "?limit=" + strconv.Itoa(limit)
	}
	var out contracts.A2ARoomDetail
	err := c.doJSON(ctx, http.MethodGet, path, nil, &out)
	return out, err
}

func (c *CoreClient) JoinRoom(ctx context.Context, roomID string, req contracts.A2AJoinRoomRequest) (contracts.A2ARoomMember, error) {
	var out contracts.A2ARoomMember
	err := c.doJSON(ctx, http.MethodPost, "/v1/a2a/rooms/"+url.PathEscape(roomID)+"/join", req, &out)
	return out, err
}

func (c *CoreClient) ReadSince(ctx context.Context, roomID, agentID string, sinceSeq int64, limit int, onlyMentions bool) (contracts.A2AReadResponse, error) {
	q := url.Values{}
	if sinceSeq > 0 {
		q.Set("since_seq", strconv.FormatInt(sinceSeq, 10))
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if strings.TrimSpace(agentID) != "" {
		q.Set("agent_id", strings.TrimSpace(agentID))
	}
	if onlyMentions {
		q.Set("only_mentions", "true")
	}
	path := "/v1/a2a/rooms/" + url.PathEscape(roomID) + "/messages"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var out contracts.A2AReadResponse
	err := c.doJSON(ctx, http.MethodGet, path, nil, &out)
	return out, err
}

func (c *CoreClient) PostMessage(ctx context.Context, roomID string, req contracts.A2APostMessageRequest) (contracts.A2APostResult, error) {
	var out contracts.A2APostResult
	err := c.doJSON(ctx, http.MethodPost, "/v1/a2a/rooms/"+url.PathEscape(roomID)+"/messages", req, &out)
	return out, err
}

func (c *CoreClient) AskAgent(ctx context.Context, roomID string, req contracts.A2AAskRequest) (contracts.A2APostResult, error) {
	var out contracts.A2APostResult
	err := c.doJSON(ctx, http.MethodPost, "/v1/a2a/rooms/"+url.PathEscape(roomID)+"/ask", req, &out)
	return out, err
}

func (c *CoreClient) SearchRoomMemory(ctx context.Context, roomID string, req contracts.A2AMemorySearchRequest) (contracts.A2AMemorySearchResponse, error) {
	var out contracts.A2AMemorySearchResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/a2a/rooms/"+url.PathEscape(roomID)+"/memory/search", req, &out)
	return out, err
}
