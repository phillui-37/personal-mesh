package hub

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
	"github.com/open-personal-ai/framework/pkg/logging"
)

// MaxRequestBodyBytes bounds buffered OpenAI inference request bodies (16 MiB).
const MaxRequestBodyBytes = 16 << 20

// NewHTTPTransport builds a transport with separate short connect timeout and longer cold-load TTFT timeout.
func NewHTTPTransport(connectTimeout, ttftTimeout time.Duration) *http.Transport {
	return NewHTTPTransportWithTLS(connectTimeout, ttftTimeout, nil)
}

func NewHTTPTransportWithTLS(connectTimeout, ttftTimeout time.Duration, tlsCfg *tls.Config) *http.Transport {
	if connectTimeout <= 0 {
		connectTimeout = DefaultConnectTimeoutMs * time.Millisecond
	}
	if ttftTimeout <= 0 {
		ttftTimeout = DefaultTTFTTimeoutMs * time.Millisecond
	}
	dialer := &net.Dialer{
		Timeout:   connectTimeout,
		KeepAlive: 30 * time.Second,
	}
	var clientTLS *tls.Config
	if tlsCfg != nil {
		clientTLS = tlsCfg.Clone()
	}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     false,
		MaxIdleConns:          64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   connectTimeout,
		TLSClientConfig:       clientTLS,
		ResponseHeaderTimeout: ttftTimeout,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// OpenAIRequestMeta contains parsed routing metadata from an incoming OpenAI request body.
type OpenAIRequestMeta struct {
	Model  string
	Stream bool
	Fields map[string]json.RawMessage
}

// ParseOpenAIRequest reads and validates the JSON body, extracting model and stream flags without logging prompts.
func ParseOpenAIRequest(body io.Reader) (OpenAIRequestMeta, error) {
	limited := io.LimitReader(body, MaxRequestBodyBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return OpenAIRequestMeta{}, fmt.Errorf("read request body: %w", err)
	}
	if len(raw) > MaxRequestBodyBytes {
		return OpenAIRequestMeta{}, errors.New("request body exceeds maximum size")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return OpenAIRequestMeta{}, fmt.Errorf("invalid JSON request body: %w", err)
	}
	modelRaw, ok := fields["model"]
	if !ok {
		return OpenAIRequestMeta{}, errors.New("missing required field \"model\"")
	}
	var model string
	if err := json.Unmarshal(modelRaw, &model); err != nil || strings.TrimSpace(model) == "" {
		return OpenAIRequestMeta{}, errors.New("field \"model\" must be a non-empty string")
	}
	var stream bool
	if streamRaw, ok := fields["stream"]; ok {
		_ = json.Unmarshal(streamRaw, &stream)
	}
	return OpenAIRequestMeta{
		Model:  strings.TrimSpace(model),
		Stream: stream,
		Fields: fields,
	}, nil
}

// RewriteModelBody marshals the OpenAI JSON request with "model" replaced by targetModel.
func RewriteModelBody(fields map[string]json.RawMessage, targetModel string) ([]byte, error) {
	cloned := make(map[string]json.RawMessage, len(fields))
	for k, v := range fields {
		cloned[k] = v
	}
	encodedModel, err := json.Marshal(targetModel)
	if err != nil {
		return nil, err
	}
	cloned["model"] = encodedModel
	return json.Marshal(cloned)
}

// UsageTokens holds token counts extracted from an OpenAI response or final SSE chunk.
type UsageTokens struct {
	PromptTokens     int
	CompletionTokens int
}

type usageEnvelope struct {
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

// ExtractUsageJSON extracts usage counts from a JSON OpenAI response body if present.
func ExtractUsageJSON(raw []byte) UsageTokens {
	var env usageEnvelope
	if err := json.Unmarshal(raw, &env); err != nil || env.Usage == nil {
		return UsageTokens{}
	}
	return UsageTokens{
		PromptTokens:     env.Usage.PromptTokens,
		CompletionTokens: env.Usage.CompletionTokens,
	}
}

// AttemptResult summarizes a single upstream HTTP proxy attempt.
type AttemptResult struct {
	Committed        bool // true once response headers/body were written to client
	StatusCode       int
	Retryable        bool
	ConnectError     bool
	ErrorCode        string
	ErrorReason      string
	TTFTMs           int64
	PromptTokens     int
	CompletionTokens int
}

// ForwardOpenAIRequest forwards an OpenAI JSON request to one upstream endpoint, handling both SSE streaming
// (with immediate per-chunk flush and idle stream timeout) and non-streaming responses.
// Connection failures, 503/502/504 responses, buffered body read failures, and upstream SSE
// failures before the first body byte are retryable without committing a response to w.
func ForwardOpenAIRequest(
	ctx context.Context,
	client *http.Client,
	idleStreamTimeout time.Duration,
	endpoint string,
	apiPath string,
	bearerToken string,
	body []byte,
	wantStream bool,
	w http.ResponseWriter,
	extraHeaders map[string]string,
	reqStart time.Time,
) AttemptResult {
	targetURL := strings.TrimRight(endpoint, "/") + apiPath

	upCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	req, err := http.NewRequestWithContext(upCtx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return AttemptResult{
			StatusCode:  http.StatusBadGateway,
			Retryable:   true,
			ErrorCode:   "upstream_request_error",
			ErrorReason: err.Error(),
		}
	}
	req.Header.Set("Content-Type", "application/json")
	if wantStream {
		req.Header.Set("Accept", "text/event-stream")
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}

	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return AttemptResult{
				StatusCode:  499,
				Retryable:   false,
				ErrorCode:   "client_cancelled",
				ErrorReason: ctx.Err().Error(),
			}
		}
		return AttemptResult{
			StatusCode:   http.StatusBadGateway,
			Retryable:    true,
			ConnectError: true,
			ErrorCode:    "upstream_connect_error",
			ErrorReason:  "connect_or_ttft_failed",
		}
	}
	defer resp.Body.Close()

	// Read optional error details within the body deadline before failing over on 503/502/504.
	if resp.StatusCode == http.StatusServiceUnavailable ||
		resp.StatusCode == http.StatusBadGateway ||
		resp.StatusCode == http.StatusGatewayTimeout {
		errPayload, _, _ := readBodyWithTimeout(io.LimitReader(resp.Body, 64<<10), idleStreamTimeout, cancel)
		if ctx.Err() != nil {
			return AttemptResult{
				StatusCode:  499,
				ErrorCode:   "client_cancelled",
				ErrorReason: ctx.Err().Error(),
			}
		}
		code, reason := parseUpstreamError(errPayload)
		if code == "" {
			code = "upstream_unavailable"
		}
		return AttemptResult{
			StatusCode:  resp.StatusCode,
			Retryable:   true,
			ErrorCode:   code,
			ErrorReason: reason,
		}
	}

	isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") ||
		(wantStream && resp.StatusCode == http.StatusOK)

	if isSSE && resp.StatusCode == http.StatusOK {
		return streamSSEResponse(ctx, upCtx, w, resp, cancel, idleStreamTimeout, extraHeaders, reqStart)
	}

	// Non-streaming response: read body completely before committing.
	respBody, readErr, timedOut := readBodyWithTimeout(resp.Body, idleStreamTimeout, cancel)
	ttftMs := time.Since(reqStart).Milliseconds()
	if readErr != nil {
		if ctx.Err() != nil {
			return AttemptResult{
				StatusCode: 499,
				Retryable:  false,
				ErrorCode:  "client_cancelled",
				TTFTMs:     ttftMs,
			}
		}
		if timedOut {
			return AttemptResult{
				StatusCode:  http.StatusGatewayTimeout,
				Retryable:   true,
				ErrorCode:   "upstream_read_timeout",
				ErrorReason: "body_read_timeout",
				TTFTMs:      ttftMs,
			}
		}
		return AttemptResult{
			StatusCode:  http.StatusBadGateway,
			Retryable:   true,
			ErrorCode:   "upstream_read_error",
			ErrorReason: "body_read_failed",
			TTFTMs:      ttftMs,
		}
	}

	copyResponseHeaders(w.Header(), resp.Header)
	for k, v := range extraHeaders {
		if v != "" {
			w.Header().Set(k, v)
		}
	}
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)

	usage := ExtractUsageJSON(respBody)
	errCode := ""
	if resp.StatusCode >= 400 {
		errCode, _ = parseUpstreamError(respBody)
		if errCode == "" {
			errCode = fmt.Sprintf("upstream_http_%d", resp.StatusCode)
		}
	}
	return AttemptResult{
		Committed:        true,
		StatusCode:       resp.StatusCode,
		TTFTMs:           ttftMs,
		PromptTokens:     usage.PromptTokens,
		CompletionTokens: usage.CompletionTokens,
		ErrorCode:        errCode,
	}
}

type idleResetReader struct {
	r       io.Reader
	timer   *time.Timer
	timeout time.Duration
}

func (r *idleResetReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.timer.Reset(r.timeout)
	}
	return n, err
}

func readBodyWithTimeout(body io.Reader, timeout time.Duration, cancelUpstream context.CancelFunc) ([]byte, error, bool) {
	if timeout <= 0 {
		timeout = DefaultIdleStreamTimeoutMs * time.Millisecond
	}
	var timedOut atomic.Bool
	// Cancel the request if no progress arrives within the idle timeout. The caller owns closing the body.
	timer := time.AfterFunc(timeout, func() {
		timedOut.Store(true)
		cancelUpstream()
	})
	defer timer.Stop()
	payload, err := io.ReadAll(&idleResetReader{r: body, timer: timer, timeout: timeout})
	return payload, err, timedOut.Load()
}

func streamSSEResponse(
	ctx context.Context,
	upCtx context.Context,
	w http.ResponseWriter,
	resp *http.Response,
	cancelUpstream context.CancelFunc,
	idleTimeout time.Duration,
	extraHeaders map[string]string,
	reqStart time.Time,
) AttemptResult {
	var idleTimer *time.Timer
	if idleTimeout > 0 {
		idleTimer = time.AfterFunc(idleTimeout, cancelUpstream)
		defer func() {
			if idleTimer != nil {
				idleTimer.Stop()
			}
		}()
	}

	reader := bufio.NewReaderSize(resp.Body, 4096)
	if _, err := reader.Peek(1); err != nil {
		switch {
		case ctx.Err() != nil:
			return AttemptResult{
				StatusCode: 499,
				ErrorCode:  "client_cancelled",
			}
		case errors.Is(err, io.EOF):
			return AttemptResult{
				StatusCode:  http.StatusBadGateway,
				Retryable:   true,
				ErrorCode:   "upstream_empty_stream",
				ErrorReason: "eof_before_first_byte",
			}
		default:
			return AttemptResult{
				StatusCode:  http.StatusBadGateway,
				Retryable:   true,
				ErrorCode:   "upstream_read_error",
				ErrorReason: "stream_failed_before_first_byte",
			}
		}
	}
	preCommitExpired := false
	if idleTimer != nil {
		preCommitExpired = !idleTimer.Stop()
	}
	if ctx.Err() != nil {
		return AttemptResult{
			StatusCode: 499,
			ErrorCode:  "client_cancelled",
		}
	}
	if preCommitExpired || upCtx.Err() != nil {
		return AttemptResult{
			StatusCode:  http.StatusBadGateway,
			Retryable:   true,
			ErrorCode:   "upstream_read_error",
			ErrorReason: "stream_failed_before_first_byte",
		}
	}
	if idleTimeout > 0 {
		idleTimer = time.AfterFunc(idleTimeout, cancelUpstream)
	}
	ttftMs := time.Since(reqStart).Milliseconds()

	copyResponseHeaders(w.Header(), resp.Header)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	for k, v := range extraHeaders {
		if v != "" {
			w.Header().Set(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	flusher, canFlush := w.(http.Flusher)
	if canFlush {
		flusher.Flush()
	}

	var usage UsageTokens

	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			if idleTimer != nil {
				idleTimer.Reset(idleTimeout)
			}
			// Inspect SSE data lines for usage metadata without modifying forwarded bytes.
			if bytes.HasPrefix(line, []byte("data:")) {
				payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
				if len(payload) > 0 && !bytes.Equal(payload, []byte("[DONE]")) {
					if u := ExtractUsageJSON(payload); u.PromptTokens > 0 || u.CompletionTokens > 0 {
						usage = u
					}
				}
			}
			if _, writeErr := w.Write(line); writeErr != nil {
				cancelUpstream()
				return AttemptResult{
					Committed:        true,
					StatusCode:       resp.StatusCode,
					TTFTMs:           ttftMs,
					PromptTokens:     usage.PromptTokens,
					CompletionTokens: usage.CompletionTokens,
					ErrorCode:        "client_write_error",
				}
			}
			if canFlush {
				flusher.Flush()
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return AttemptResult{
				Committed:        true,
				StatusCode:       resp.StatusCode,
				TTFTMs:           ttftMs,
				PromptTokens:     usage.PromptTokens,
				CompletionTokens: usage.CompletionTokens,
				ErrorCode:        "stream_interrupted",
			}
		}
	}

	return AttemptResult{
		Committed:        true,
		StatusCode:       resp.StatusCode,
		TTFTMs:           ttftMs,
		PromptTokens:     usage.PromptTokens,
		CompletionTokens: usage.CompletionTokens,
	}
}

func parseUpstreamError(raw []byte) (code string, reason string) {
	var payload contracts.OpenAIErrorPayload
	if err := json.Unmarshal(raw, &payload); err == nil {
		return payload.Error.Code, payload.Error.Reason
	}
	return "", ""
}

func copyResponseHeaders(dst, src http.Header) {
	for k, vals := range src {
		switch strings.ToLower(k) {
		case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers", "transfer-encoding", "upgrade", "content-length":
			continue
		default:
			for _, v := range vals {
				dst.Add(k, v)
			}
		}
	}
}

// WriteJSON writes a JSON response with the given status code.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// WriteOpenAIError writes a standard OpenAI-compatible JSON error envelope.
func WriteOpenAIError(w http.ResponseWriter, status int, errType, code, reason, message string) {
	WriteJSON(w, status, contracts.OpenAIErrorPayload{
		Error: contracts.OpenAIErrorDetail{
			Message: message,
			Type:    errType,
			Code:    code,
			Reason:  reason,
		},
	})
}

// EmitAuditRecord logs a structured contracts.AuditRecord with zero secret or prompt fields.
// If redactor is non-nil, string fields are scrubbed before serialization so even caller-supplied
// headers (e.g. X-Caller-ID, X-Request-ID) cannot leak registered secrets.
func EmitAuditRecord(logger *slog.Logger, redactor *logging.Redactor, rec contracts.AuditRecord) {
	if logger == nil {
		return
	}
	if rec.Timestamp.IsZero() {
		rec.Timestamp = time.Now().UTC()
	}
	if redactor != nil {
		rec.RequestID = redactor.ScrubString(rec.RequestID)
		rec.CallerID = redactor.ScrubString(rec.CallerID)
		rec.RequestedModel = redactor.ScrubString(rec.RequestedModel)
		rec.ResolvedPool = redactor.ScrubString(rec.ResolvedPool)
		rec.ServedNode = redactor.ScrubString(rec.ServedNode)
		rec.ServedModel = redactor.ScrubString(rec.ServedModel)
		rec.ErrorCode = redactor.ScrubString(rec.ErrorCode)
	}
	logger.Info("inference_audit", slog.Any("audit", rec))
}

// ValidateBearerToken compares the Authorization header against allowed non-empty bearer tokens in constant time.
func ValidateBearerToken(r *http.Request, allowedTokens ...string) (string, bool) {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) < 7 || !strings.EqualFold(auth[:7], "Bearer ") {
		return "", false
	}
	presented := strings.TrimSpace(auth[7:])
	if presented == "" {
		return "", false
	}
	for _, allowed := range allowedTokens {
		if allowed == "" {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(presented), []byte(allowed)) == 1 {
			return presented, true
		}
	}
	return "", false
}

// NewRequestID generates a random hex request ID (or reuses a safe incoming X-Request-ID).
func NewRequestID(r *http.Request) string {
	if incoming := strings.TrimSpace(r.Header.Get("X-Request-ID")); incoming != "" && len(incoming) <= 64 {
		return incoming
	}
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "req-" + hex.EncodeToString(b[:])
}

// CallerIDFromRequest derives a safe caller identifier without exposing credentials.
func CallerIDFromRequest(r *http.Request, fallback string) string {
	if cid := strings.TrimSpace(r.Header.Get("X-Caller-ID")); cid != "" && len(cid) <= 64 {
		return cid
	}
	if fallback != "" {
		return fallback
	}
	return "anonymous"
}
