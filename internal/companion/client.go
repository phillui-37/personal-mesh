package companion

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

// Client calls the authenticated B-side companion API.
type Client struct {
	base  string
	token string
	http  *http.Client
}

type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *APIError) Error() string { return fmt.Sprintf("HTTP %d %s: %s", e.StatusCode, e.Code, e.Message) }

var errInvalidUpstreamResponse = errors.New("invalid upstream response")

func (c *Client) SubmitHandoff(ctx context.Context, offer contracts.HandoffOffer) (contracts.Handoff, int, error) {
	var result contracts.Handoff
	code, body, err := c.call(ctx, http.MethodPost, "/v1/handoffs", offer)
	if err != nil { return result, code, err }
	if code == http.StatusOK || code == http.StatusCreated {
		err = json.Unmarshal(body, &result)
		if err == nil && !contracts.IsSafeHandoffIdentifier(result.HandoffID) {
			err = fmt.Errorf("%w: submit handoff returned an invalid handoff_id", errInvalidUpstreamResponse)
		}
		if err == nil && result.ClientRequestID != offer.ClientRequestID {
			err = fmt.Errorf("%w: submit handoff returned a mismatched client_request_id", errInvalidUpstreamResponse)
		}
		return result, code, err
	}
	errorCode, message := responseError(body, code)
	return result, code, &APIError{StatusCode: code, Code: errorCode, Message: message}
}

func (c *Client) GetHandoff(ctx context.Context, id string) (contracts.Handoff, error) {
	var result contracts.Handoff
	code, body, err := c.call(ctx, http.MethodGet, "/v1/handoffs/"+url.PathEscape(id), nil)
	if err != nil { return result, err }
	if err := requireSuccess(body, code, "get handoff"); err != nil { return result, err }
	if err := json.Unmarshal(body, &result); err != nil {
		return result, fmt.Errorf("%w: get handoff: %v", errInvalidUpstreamResponse, err)
	}
	if result.HandoffID != id {
		return result, fmt.Errorf("%w: get handoff returned a mismatched handoff_id", errInvalidUpstreamResponse)
	}
	return result, nil
}

func (c *Client) ListHandoffs(ctx context.Context) ([]contracts.Handoff, error) {
	var result struct { Handoffs []contracts.Handoff `json:"handoffs"` }
	code, body, err := c.call(ctx, http.MethodGet, "/v1/handoffs", nil)
	if err != nil { return nil, err }
	if err := requireSuccess(body, code, "list handoffs"); err != nil { return nil, err }
	if err := decodeResponse(body, &result); err != nil { return nil, err }
	return result.Handoffs, nil
}

func (c *Client) ListRoutines(ctx context.Context) ([]contracts.Routine, error) {
	var result struct {
		Routines *[]json.RawMessage `json:"routines"`
	}
	code, body, err := c.call(ctx, http.MethodGet, "/v1/routines", nil)
	if err != nil {
		return nil, err
	}
	if err := requireSuccess(body, code, "list routines"); err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("%w: list routines returned HTTP %d", errInvalidUpstreamResponse, code)
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("%w: list routines: %v", errInvalidUpstreamResponse, err)
	}
	if result.Routines == nil {
		return nil, fmt.Errorf("%w: list routines requires a routines array", errInvalidUpstreamResponse)
	}
	routines := make([]contracts.Routine, len(*result.Routines))
	for i, raw := range *result.Routines {
		object := bytes.TrimSpace(raw)
		if len(object) == 0 || object[0] != '{' || json.Unmarshal(object, &routines[i]) != nil || routines[i].RoutineID == "" {
			return nil, fmt.Errorf("%w: list routines returned an invalid routine at index %d", errInvalidUpstreamResponse, i)
		}
	}
	return routines, nil
}

func (c *Client) CreateRoutine(ctx context.Context, def contracts.RoutineDefinition) (contracts.Routine, int, error) {
	var result contracts.Routine
	code, body, err := c.call(ctx, http.MethodPost, "/v1/routines", def)
	if err != nil { return result, code, err }
	if code == http.StatusCreated || code == http.StatusOK {
		err = decodeResponse(body, &result)
		return result, code, err
	}
	errorCode, message := responseError(body, code)
	return result, code, &APIError{StatusCode: code, Code: errorCode, Message: message}
}

// NewClient creates an API client with an optional custom HTTP client.
func NewClient(base, token string, timeout time.Duration, custom ...*http.Client) *Client {
	client := &http.Client{Timeout: timeout}
	if len(custom) > 0 && custom[0] != nil {
		copy := *custom[0]
		client = &copy
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{
		base:  strings.TrimRight(base, "/"),
		token: token,
		http:  client,
	}
}

func (c *Client) call(
	ctx context.Context,
	method string,
	path string,
	body any,
) (int, []byte, error) {
	var requestBody io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		requestBody = bytes.NewReader(encoded)
	}

	request, err := http.NewRequestWithContext(ctx, method, c.base+path, requestBody)
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}

	response, err := c.http.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()

	const maxResponse = 2 << 20
	rawBody, err := io.ReadAll(io.LimitReader(response.Body, maxResponse+1))
	if err != nil {
		return response.StatusCode, nil, err
	}
	if len(rawBody) > maxResponse {
		return response.StatusCode, nil, fmt.Errorf("upstream response exceeds %d bytes", maxResponse)
	}
	return response.StatusCode, rawBody, nil
}

func (c *Client) callRaw(
	ctx context.Context,
	method string,
	path string,
	contentType string,
	requestBody io.Reader,
	maxResponse int64,
) (int, string, []byte, error) {
	if maxResponse <= 0 {
		maxResponse = 2 << 20
	}
	request, err := http.NewRequestWithContext(ctx, method, c.base+path, requestBody)
	if err != nil {
		return 0, "", nil, err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	if strings.TrimSpace(contentType) != "" {
		request.Header.Set("Content-Type", contentType)
	}
	// Allow longer timeout for ZIP/image imports with optional Vision auto-tagging.
	client := c.http
	if strings.Contains(path, "/import") {
		cp := *c.http
		if cp.Timeout < 120*time.Second {
			cp.Timeout = 120 * time.Second
		}
		client = &cp
	}
	response, err := client.Do(request)
	if err != nil {
		return 0, "", nil, err
	}
	defer response.Body.Close()

	rawBody, err := io.ReadAll(io.LimitReader(response.Body, maxResponse+1))
	if err != nil {
		return response.StatusCode, "", nil, err
	}
	if int64(len(rawBody)) > maxResponse {
		return response.StatusCode, "", nil, fmt.Errorf("upstream response exceeds %d bytes", maxResponse)
	}
	return response.StatusCode, response.Header.Get("Content-Type"), rawBody, nil
}

// ProxySnapshot forwards an authenticated snapshot or turn-trace request.
func (c *Client) ProxySnapshot(ctx context.Context, method, path string, body any) (int, []byte, error) {
	return c.call(ctx, method, path, body)
}

// PostMutation sends one mutation and decodes its commit or conflict receipt.
func (c *Client) PostMutation(
	ctx context.Context,
	request contracts.MemoryMutationRequest,
) (MutationCallResult, error) {
	result := MutationCallResult{}
	code, rawBody, err := c.call(ctx, http.MethodPost, "/v1/memory/mutations", request)
	result.StatusCode = code
	if err != nil {
		return result, err
	}

	switch {
	case code == http.StatusOK || code == http.StatusCreated:
		err = json.Unmarshal(rawBody, &result.Receipt)
	case code == http.StatusConflict:
		var detail struct {
			Code        string `json:"code"`
			Error       string `json:"error"`
			LedgerEpoch string `json:"ledger_epoch"`
		}
		_ = json.Unmarshal(rawBody, &detail)
		if detail.Code == "ledger_epoch_mismatch" {
			result.ErrorCode = detail.Code
			result.ErrorMessage = detail.Error
			result.LedgerEpoch = detail.LedgerEpoch
		} else {
			err = json.Unmarshal(rawBody, &result.Receipt)
			result.ErrorCode = "edit_conflict"
			result.ErrorMessage = "concurrent edit conflict"
		}
	case code < http.StatusOK || code >= http.StatusMultipleChoices:
		var detail struct {
			Code        string `json:"code"`
			Error       string `json:"error"`
			LedgerEpoch string `json:"ledger_epoch"`
		}
		_ = json.Unmarshal(rawBody, &detail)
		result.ErrorCode = detail.Code
		result.ErrorMessage = detail.Error
		result.LedgerEpoch = detail.LedgerEpoch
		if result.ErrorMessage == "" {
			result.ErrorMessage = fmt.Sprintf("mutation returned HTTP %d", code)
		}
	}
	if err != nil {
		return result, err
	}
	return result, nil
}

func responseError(rawBody []byte, code int) (string, string) {
	var detail struct {
		Code  string `json:"code"`
		Error string `json:"error"`
	}
	_ = json.Unmarshal(rawBody, &detail)
	if detail.Error == "" {
		detail.Error = fmt.Sprintf("request returned HTTP %d", code)
	}
	return detail.Code, detail.Error
}

func requireSuccess(rawBody []byte, code int, operation string) error {
	if code >= http.StatusOK && code < http.StatusMultipleChoices {
		return nil
	}
	errorCode, message := responseError(rawBody, code)
	return fmt.Errorf("%s failed: %w", operation, &APIError{StatusCode: code, Code: errorCode, Message: message})
}

func decodeResponse(rawBody []byte, output any) error {
	if len(rawBody) == 0 {
		return nil
	}
	return json.Unmarshal(rawBody, output)
}

// SyncMemory fetches a page of revisions and tombstones.
func (c *Client) SyncMemory(
	ctx context.Context,
	ownerID string,
	deviceID string,
	since int64,
	limit int,
	advance bool,
) (contracts.MemorySyncResponse, error) {
	var result contracts.MemorySyncResponse
	query := url.Values{
		"owner_id":       {ownerID},
		"device_id":      {deviceID},
		"since_revision": {strconv.FormatInt(since, 10)},
		"limit":          {strconv.Itoa(limit)},
		"advance_cursor": {strconv.FormatBool(advance)},
	}
	code, rawBody, err := c.call(
		ctx,
		http.MethodGet,
		"/v1/memory/sync?"+query.Encode(),
		nil,
	)
	if err != nil {
		return result, err
	}
	if err := requireSuccess(rawBody, code, "memory sync"); err != nil {
		return result, err
	}
	if err := decodeResponse(rawBody, &result); err != nil {
		return result, err
	}
	return result, nil
}

// ListConflicts fetches server conflicts matching the requested status.
func (c *Client) ListConflicts(
	ctx context.Context,
	ownerID string,
	status string,
) ([]contracts.MemoryConflict, error) {
	var result struct {
		Conflicts []contracts.MemoryConflict `json:"conflicts"`
	}
	query := url.Values{"owner_id": {ownerID}, "status": {status}}
	code, rawBody, err := c.call(
		ctx,
		http.MethodGet,
		"/v1/memory/conflicts?"+query.Encode(),
		nil,
	)
	if err != nil {
		return nil, err
	}
	if err := requireSuccess(rawBody, code, "list conflicts"); err != nil {
		return nil, err
	}
	if err := decodeResponse(rawBody, &result); err != nil {
		return nil, err
	}
	return result.Conflicts, nil
}

// PullDeviceOutbox fetches events addressed to one device.
func (c *Client) PullDeviceOutbox(
	ctx context.Context,
	ownerID string,
	deviceID string,
	since int64,
	limit int,
	acked bool,
) ([]contracts.DeviceOutboxEvent, error) {
	var result struct {
		Events []contracts.DeviceOutboxEvent `json:"events"`
	}
	query := url.Values{
		"owner_id":      {ownerID},
		"since_seq":     {strconv.FormatInt(since, 10)},
		"limit":         {strconv.Itoa(limit)},
		"include_acked": {strconv.FormatBool(acked)},
	}
	path := "/v1/devices/" + url.PathEscape(deviceID) + "/outbox?" + query.Encode()
	code, rawBody, err := c.call(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if err := requireSuccess(rawBody, code, "pull device outbox"); err != nil {
		return nil, err
	}
	if err := decodeResponse(rawBody, &result); err != nil {
		return nil, err
	}
	return result.Events, nil
}

// AckDeviceOutbox acknowledges one event for a device.
func (c *Client) AckDeviceOutbox(
	ctx context.Context,
	ownerID string,
	deviceID string,
	sequence int64,
) error {
	query := url.Values{"owner_id": {ownerID}}
	path := "/v1/devices/" + url.PathEscape(deviceID) +
		"/outbox/" + strconv.FormatInt(sequence, 10) + "/ack?" + query.Encode()
	code, rawBody, err := c.call(ctx, http.MethodPost, path, nil)
	if err != nil {
		return err
	}
	return requireSuccess(rawBody, code, "ack device outbox")
}

// ChannelIngressReceipt mirrors the assistant-core POST /v1/ingress/channel response.
type ChannelIngressReceipt struct {
	Seq      int64  `json:"seq"`
	Inserted bool   `json:"inserted"`
	Source   string `json:"source"`
	EventID  string `json:"event_id"`
	Lane     string `json:"lane"`
	Priority int    `json:"priority"`
}

// PersonaBaseDoc mirrors assistant-core GET/PUT /v1/persona/base.
type PersonaBaseDoc struct {
	Editable  bool      `json:"editable"`
	Content   string    `json:"content"`
	SHA256    string    `json:"sha256"`
	Bytes     int       `json:"bytes"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

// WebReplyButton mirrors assistant.ReplyButton for clickable fallback approval controls.
type WebReplyButton struct {
	Label string `json:"label"`
	Data  string `json:"data"`
}

// WebReplyItem mirrors assistant-core GET /v1/web/replies entries.
type WebReplyItem struct {
	ActionID    string             `json:"action_id"`
	TaskID      string             `json:"task_id"`
	OwnerID     string             `json:"owner_id,omitempty"`
	DeviceID    string             `json:"device_id"`
	Kind        string             `json:"kind,omitempty"`
	Text        string             `json:"text"`
	StickerID   string             `json:"sticker_id,omitempty"`
	Buttons     [][]WebReplyButton `json:"buttons,omitempty"`
	Urgency     string             `json:"urgency,omitempty"`
	DeliveredAt time.Time          `json:"delivered_at"`
}

// ListWebReplies fetches actual reply.web messages persisted for this device.
func (c *Client) ListWebReplies(ctx context.Context, limit int) ([]WebReplyItem, error) {
	var result struct {
		Replies []WebReplyItem `json:"replies"`
	}
	path := "/v1/web/replies"
	if limit > 0 {
		path += "?limit=" + strconv.Itoa(limit)
	}
	code, rawBody, err := c.call(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if err := requireSuccess(rawBody, code, "list web replies"); err != nil {
		return nil, err
	}
	if err := decodeResponse(rawBody, &result); err != nil {
		return nil, err
	}
	return result.Replies, nil
}

// SendChannelMessage posts a canonical web chat or approval command to assistant-core.
func (c *Client) SendChannelMessage(ctx context.Context, msg contracts.ChannelMessage) (ChannelIngressReceipt, error) {
	var receipt ChannelIngressReceipt
	code, rawBody, err := c.call(ctx, http.MethodPost, "/v1/ingress/channel", msg)
	if err != nil {
		return receipt, err
	}
	if err := requireSuccess(rawBody, code, "send channel message"); err != nil {
		return receipt, err
	}
	if err := decodeResponse(rawBody, &receipt); err != nil {
		return receipt, err
	}
	return receipt, nil
}

// ListTasks retrieves recent interactive and backend tasks from assistant-core.
func (c *Client) ListTasks(ctx context.Context, statusFilter string) ([]contracts.Task, error) {
	var result struct {
		Tasks []contracts.Task `json:"tasks"`
	}
	path := "/v1/tasks"
	if trimmed := strings.TrimSpace(statusFilter); trimmed != "" {
		path += "?status=" + url.QueryEscape(trimmed)
	}
	code, rawBody, err := c.call(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if err := requireSuccess(rawBody, code, "list tasks"); err != nil {
		return nil, err
	}
	if err := decodeResponse(rawBody, &result); err != nil {
		return nil, err
	}
	return result.Tasks, nil
}

// AckWebReply marks a persisted web reply as acknowledged on assistant-core.
func (c *Client) AckWebReply(ctx context.Context, actionID string) error {
	id := strings.TrimSpace(actionID)
	if id == "" {
		return errors.New("action_id is required")
	}
	code, rawBody, err := c.call(ctx, http.MethodPost, "/v1/web/replies/"+url.PathEscape(id)+"/ack", map[string]any{})
	if err != nil {
		return err
	}
	return requireSuccess(rawBody, code, "ack web reply")
}

// AckTask marks a terminal task as acknowledged on assistant-core.
func (c *Client) AckTask(ctx context.Context, taskID string) error {
	id := strings.TrimSpace(taskID)
	if id == "" {
		return errors.New("task_id is required")
	}
	code, rawBody, err := c.call(ctx, http.MethodPost, "/v1/tasks/"+url.PathEscape(id)+"/ack", map[string]any{})
	if err != nil {
		return err
	}
	return requireSuccess(rawBody, code, "ack task")
}

// GetPersonaBase fetches the active private Lane-1 base persona card from assistant-core.
func (c *Client) GetPersonaBase(ctx context.Context) (PersonaBaseDoc, error) {
	var doc PersonaBaseDoc
	code, rawBody, err := c.call(ctx, http.MethodGet, "/v1/persona/base", nil)
	if err != nil {
		return doc, err
	}
	if err := requireSuccess(rawBody, code, "get persona base"); err != nil {
		return doc, err
	}
	if err := decodeResponse(rawBody, &doc); err != nil {
		return doc, err
	}
	return doc, nil
}

// UpdatePersonaBase atomically updates and hot-reloads the private Lane-1 base persona card.
func (c *Client) UpdatePersonaBase(ctx context.Context, content, expectedSHA256 string) (PersonaBaseDoc, error) {
	var doc PersonaBaseDoc
	payload := map[string]string{
		"content":         content,
		"expected_sha256": strings.TrimSpace(expectedSHA256),
	}
	code, rawBody, err := c.call(ctx, http.MethodPut, "/v1/persona/base", payload)
	if err != nil {
		return doc, err
	}
	if err := requireSuccess(rawBody, code, "update persona base"); err != nil {
		return doc, err
	}
	if err := decodeResponse(rawBody, &doc); err != nil {
		return doc, err
	}
	return doc, nil
}

// InfoSourcesDoc mirrors assistant-core GET/PUT /v1/info-sources.
type InfoSourcesDoc struct {
	Enabled  bool            `json:"enabled"`
	Sources  json.RawMessage `json:"sources"`
	Statuses json.RawMessage `json:"statuses,omitempty"`
	SHA256   string          `json:"sha256,omitempty"`
}

// GetInfoSources fetches the configured daily personal info sources from assistant-core.
func (c *Client) GetInfoSources(ctx context.Context) (InfoSourcesDoc, error) {
	var doc InfoSourcesDoc
	code, rawBody, err := c.call(ctx, http.MethodGet, "/v1/info-sources", nil)
	if err != nil {
		return doc, err
	}
	if err := requireSuccess(rawBody, code, "get info sources"); err != nil {
		return doc, err
	}
	if err := decodeResponse(rawBody, &doc); err != nil {
		return doc, err
	}
	return doc, nil
}

// UpdateInfoSources replaces the configured daily personal info sources on assistant-core.
func (c *Client) UpdateInfoSources(ctx context.Context, rawSources json.RawMessage, expectedSHA256 string) (InfoSourcesDoc, error) {
	var doc InfoSourcesDoc
	payload := map[string]any{"sources": rawSources}
	if s := strings.TrimSpace(expectedSHA256); s != "" {
		payload["expected_sha256"] = s
	}
	code, rawBody, err := c.call(ctx, http.MethodPut, "/v1/info-sources", payload)
	if err != nil {
		return doc, err
	}
	if err := requireSuccess(rawBody, code, "update info sources"); err != nil {
		return doc, err
	}
	if err := decodeResponse(rawBody, &doc); err != nil {
		return doc, err
	}
	return doc, nil
}

// CrawlInfoSources triggers an immediate crawl of personal info sources into shared memory.
func (c *Client) CrawlInfoSources(ctx context.Context) (json.RawMessage, error) {
	crawlClient := c
	if c.http != nil && c.http.Timeout > 0 && c.http.Timeout < 90*time.Second {
		httpCopy := *c.http
		httpCopy.Timeout = 90 * time.Second
		clientCopy := *c
		clientCopy.http = &httpCopy
		crawlClient = &clientCopy
	}
	code, rawBody, err := crawlClient.call(ctx, http.MethodPost, "/v1/info-sources/crawl", nil)
	if err != nil {
		return nil, err
	}
	if err := requireSuccess(rawBody, code, "crawl info sources"); err != nil {
		return nil, err
	}
	return json.RawMessage(rawBody), nil
}

// CockpitOverview mirrors assistant-core GET /v1/cockpit/overview.
type CockpitOverview struct {
	Enabled          bool   `json:"enabled"`
	LogIngestEnabled bool   `json:"log_ingest_enabled,omitempty"`
	MonitorLabel     string `json:"monitor_label,omitempty"`
	MonitorURL   string `json:"monitor_url,omitempty"`
	Services     []struct {
		Name       string `json:"name"`
		OK         bool   `json:"ok"`
		HTTPStatus int    `json:"http_status,omitempty"`
		LatencyMS  int64  `json:"latency_ms"`
		Error      string `json:"error,omitempty"`
	} `json:"services"`
	AllowedLogs []string `json:"allowed_logs"`
	AllowedDAGs []string `json:"allowed_dags"`
	Commands    []struct {
		Command     string   `json:"command"`
		Usage       string   `json:"usage"`
		Description string   `json:"description"`
		Aliases     []string `json:"aliases,omitempty"`
	} `json:"commands,omitempty"`
	CheckedAt time.Time `json:"checked_at"`
}

// CockpitLogTail mirrors assistant-core GET /v1/cockpit/logs.
type CockpitLogTail struct {
	Service   string    `json:"service"`
	Lines     []string  `json:"lines"`
	Truncated bool      `json:"truncated"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

// GetCockpitOverview fetches live AI service health probes from assistant-core.
func (c *Client) GetCockpitOverview(ctx context.Context) (CockpitOverview, error) {
	var ov CockpitOverview
	code, rawBody, err := c.call(ctx, http.MethodGet, "/v1/cockpit/overview", nil)
	if err != nil {
		return ov, err
	}
	if err := requireSuccess(rawBody, code, "get cockpit overview"); err != nil {
		return ov, err
	}
	if err := decodeResponse(rawBody, &ov); err != nil {
		return ov, err
	}
	return ov, nil
}

// GetCockpitLogs fetches redacted trailing log lines for an allowlisted VPS service.
func (c *Client) GetCockpitLogs(ctx context.Context, service string, lines int) (CockpitLogTail, error) {
	var tail CockpitLogTail
	q := url.Values{"service": {strings.TrimSpace(service)}}
	if lines > 0 {
		q.Set("lines", strconv.Itoa(lines))
	}
	code, rawBody, err := c.call(ctx, http.MethodGet, "/v1/cockpit/logs?"+q.Encode(), nil)
	if err != nil {
		return tail, err
	}
	if err := requireSuccess(rawBody, code, "get cockpit logs"); err != nil {
		return tail, err
	}
	if err := decodeResponse(rawBody, &tail); err != nil {
		return tail, err
	}
	return tail, nil
}

// GetCockpitLogSources fetches ingested device/component log sources and live presence from assistant-core.
func (c *Client) GetCockpitLogSources(ctx context.Context) (json.RawMessage, error) {
	code, rawBody, err := c.call(ctx, http.MethodGet, "/v1/cockpit/logs/sources", nil)
	if err != nil {
		return nil, err
	}
	if err := requireSuccess(rawBody, code, "get cockpit log sources"); err != nil {
		return nil, err
	}
	return json.RawMessage(rawBody), nil
}

// QueryCockpitLogs executes a server-side indexed component log query against assistant-core.
func (c *Client) QueryCockpitLogs(ctx context.Context, rawQuery string) (json.RawMessage, error) {
	endpoint := "/v1/cockpit/logs/query"
	if strings.TrimSpace(rawQuery) != "" {
		endpoint += "?" + rawQuery
	}
	code, rawBody, err := c.call(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	if err := requireSuccess(rawBody, code, "query cockpit logs"); err != nil {
		return nil, err
	}
	return json.RawMessage(rawBody), nil
}

// TaskDetailDoc mirrors assistant-core GET /v1/tasks/{id}.
type TaskDetailDoc struct {
	Task   contracts.Task           `json:"task"`
	Events []contracts.TaskEvent    `json:"events"`
	Outbox []contracts.OutboxAction `json:"outbox"`
}

// DeviceFleetSnapshotDoc mirrors assistant-core GET /v1/devices.
type DeviceFleetSnapshotDoc struct {
	TaskNodes map[string]string `json:"task_nodes,omitempty"`
	CheckedAt time.Time         `json:"checked_at"`
	Devices   []struct {
		contracts.DeviceProfileInfo
		LastSeen      *time.Time `json:"last_seen,omitempty"`
		ID            string     `json:"id"`
		Role          string     `json:"role"`
		Status        string     `json:"status"`
		Health        string     `json:"health,omitempty"`
		HealthReason  string     `json:"health_reason,omitempty"`
		Working       int        `json:"working"`
		Pending       int        `json:"pending"`
		LastSeenAt    *time.Time `json:"last_seen_at,omitempty"`
		ProbeOK       *bool      `json:"probe_ok,omitempty"`
		CodeWorker    bool       `json:"code_worker,omitempty"`
		CurrentJob    string     `json:"current_job,omitempty"`
		LastJob       string     `json:"last_job,omitempty"`
		LastJobStatus string     `json:"last_job_status,omitempty"`
		LastJobAt     *time.Time `json:"last_job_at,omitempty"`
	} `json:"devices"`
	TotalWorking int  `json:"total_working"`
	TotalPending int  `json:"total_pending"`
	Partial      bool `json:"partial"`
}

// GetTaskDetail fetches full task detail, audit events, and outbox actions from assistant-core.
func (c *Client) GetTaskDetail(ctx context.Context, taskID string) (TaskDetailDoc, error) {
	var detail TaskDetailDoc
	id := strings.TrimSpace(taskID)
	if id == "" {
		return detail, errors.New("task_id is required")
	}
	code, rawBody, err := c.call(ctx, http.MethodGet, "/v1/tasks/"+url.PathEscape(id), nil)
	if err != nil {
		return detail, err
	}
	if err := requireSuccess(rawBody, code, "get task detail"); err != nil {
		return detail, err
	}
	if err := decodeResponse(rawBody, &detail); err != nil {
		return detail, err
	}
	return detail, nil
}

// GetDevices fetches live cross-node device fleet status and workload counts from assistant-core.
func (c *Client) GetDevices(ctx context.Context) (DeviceFleetSnapshotDoc, error) {
	var snap DeviceFleetSnapshotDoc
	code, rawBody, err := c.call(ctx, http.MethodGet, "/v1/devices", nil)
	if err != nil {
		return snap, err
	}
	if err := requireSuccess(rawBody, code, "get devices"); err != nil {
		return snap, err
	}
	if err := decodeResponse(rawBody, &snap); err != nil {
		return snap, err
	}
	return snap, nil
}

// GetCapabilities fetches the live MCP/skills-style assistant capability catalog from assistant-core.
func (c *Client) GetCapabilities(ctx context.Context) (json.RawMessage, error) {
	code, rawBody, err := c.call(ctx, http.MethodGet, "/v1/capabilities", nil)
	if err != nil {
		return nil, err
	}
	if err := requireSuccess(rawBody, code, "get capabilities"); err != nil {
		return nil, err
	}
	return json.RawMessage(rawBody), nil
}
