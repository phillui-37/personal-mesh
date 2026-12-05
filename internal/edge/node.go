package edge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/open-personal-ai/framework/adapters/guards"
	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/pkg/contracts"
	"github.com/open-personal-ai/framework/pkg/logging"
)

// Limit concurrent allowlisted ingress requests buffering up to MaxRequestBodyBytes before admission.
const ingressParseLimit = 4

var errIngressBodyReadTimeout = errors.New("timed out reading request body")

// ModelDiscoverer optionally discovers live models and hot-loaded state from the local backend.
type ModelDiscoverer func(ctx context.Context) ([]contracts.ModelInfo, error)

// Node runs both the local OpenAI router (Same-LAN Direct First + VPS Relay Fallback)
// and the authenticated LAN ingress guard shim, plus periodic hub heartbeat & directory caching.
type Node struct {
	cfg        Config
	secrets    ResolvedSecrets
	guard      guards.Guard
	logger     *slog.Logger
	redactor      *logging.Redactor
	cache         *DirectoryCache
	sem           *hub.Semaphore
	lanClient     *http.Client
	hubClient     *http.Client
	backendClient *http.Client
	clusterTokens *hub.ClusterTokenRing
	now           func() time.Time
	discoverer    ModelDiscoverer

	ingressParses          chan struct{}
	ingressBodyReadTimeout time.Duration

	routerMux  *http.ServeMux
	ingressMux *http.ServeMux
}

// Option customizes an edge Node.
type Option func(*Node)

// WithGuard supplies a custom guards.Guard implementation (overriding cfg.Guard).
func WithGuard(g guards.Guard) Option {
	return func(n *Node) {
		if g != nil {
			n.guard = g
		}
	}
}

// WithClock overrides the clock used for timestamps and cache grace calculation.
func WithClock(now func() time.Time) Option {
	return func(n *Node) {
		if now != nil {
			n.now = now
		}
	}
}

// WithModelDiscoverer sets a hook to probe live models from the local inference backend.
func WithModelDiscoverer(fn ModelDiscoverer) Option {
	return func(n *Node) {
		n.discoverer = fn
	}
}

// WithHubTransport overrides the hub transport without enabling redirects.
func WithHubTransport(rt http.RoundTripper) Option {
	return func(n *Node) {
		if rt != nil {
			n.hubClient.Transport = rt
			n.hubClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		}
	}
}

// WithLANTransport overrides the peer LAN transport without enabling redirects.
func WithLANTransport(rt http.RoundTripper) Option {
	return func(n *Node) {
		if rt != nil {
			n.lanClient.Transport = rt
			n.lanClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		}
	}
}

// NewNode constructs a validated edge Node with router, ingress guard shim, and directory cache.
func NewNode(cfg Config, secrets ResolvedSecrets, logger *slog.Logger, opts ...Option) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	clientTLS, err := cfg.ClientTLS.BuildClientTLSConfig()
	if err != nil {
		return nil, err
	}
	cfg.IngressAllowedModels = slices.Clone(cfg.IngressAllowedModels)
	noRedirect := func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	n := &Node{
		cfg:                    cfg,
		secrets:                secrets,
		logger:                 logger,
		redactor:               logging.NewRedactor(secrets.All()...),
		cache:                  NewDirectoryCache(cfg.CacheFile),
		sem:                    hub.NewSemaphore(),
		ingressParses:          make(chan struct{}, ingressParseLimit),
		ingressBodyReadTimeout: 10 * time.Second,
		lanClient:              &http.Client{Transport: hub.NewHTTPTransportWithTLS(cfg.ConnectTimeout(), cfg.TTFTTimeout(), clientTLS), CheckRedirect: noRedirect},
		hubClient:              &http.Client{Transport: hub.NewHTTPTransportWithTLS(cfg.ConnectTimeout(), cfg.TTFTTimeout(), clientTLS), CheckRedirect: noRedirect},
		backendClient:          &http.Client{Transport: hub.NewHTTPTransport(cfg.ConnectTimeout(), cfg.TTFTTimeout()), CheckRedirect: noRedirect},
		clusterTokens:          hub.NewClusterTokenRing(secrets.ClusterToken, secrets.PreviousClusterToken),
		now:                    time.Now,
	}
	g, err := cfg.Guard.BuildGuardWithClock(func() time.Time {
		return n.now()
	})
	if err != nil {
		return nil, err
	}
	n.guard = g
	for _, opt := range opts {
		opt(n)
	}
	n.routerMux = http.NewServeMux()
	n.ingressMux = http.NewServeMux()
	n.registerRouterRoutes()
	n.registerIngressRoutes()
	return n, nil
}

// RouterHandler returns the http.Handler for the local OpenAI router (127.0.0.1:14000 default).
func (n *Node) RouterHandler() http.Handler {
	return n.routerMux
}

// IngressHandler returns the http.Handler for the authenticated LAN ingress guard shim.
func (n *Node) IngressHandler() http.Handler {
	return n.ingressMux
}

// Cache exposes the local directory cache for inspection in tests.
func (n *Node) Cache() *DirectoryCache {
	return n.cache
}

func (n *Node) RotateClusterToken(newToken string, keepPrevious bool) error {
	if err := hub.ValidateClusterToken(newToken); err != nil {
		return err
	}
	n.redactor.AddSecrets(newToken)
	logging.AddSecrets(n.logger, newToken)
	return n.clusterTokens.Rotate(newToken, keepPrevious)
}

func (n *Node) DropPreviousClusterToken() {
	n.clusterTokens.DropPrevious()
}

func (n *Node) ReloadClusterTokenFile(path string, keepPrevious bool) error {
	active, err := hub.ReadClusterTokenFile(path)
	if err != nil {
		return err
	}
	n.redactor.AddSecrets(active)
	logging.AddSecrets(n.logger, active)
	return n.clusterTokens.Rotate(active, keepPrevious)
}

// CurrentModels returns the node's advertised models, querying any configured discoverer first.
func (n *Node) CurrentModels(ctx context.Context) []contracts.ModelInfo {
	models := n.localModels(ctx)
	if n.cfg.IngressAllowedModels == nil {
		return models
	}
	allowed := make([]contracts.ModelInfo, 0, len(models))
	for _, model := range models {
		if slices.Contains(n.cfg.IngressAllowedModels, model.ID) {
			allowed = append(allowed, model)
		}
	}
	return allowed
}

func (n *Node) localModels(ctx context.Context) []contracts.ModelInfo {
	if n.discoverer != nil {
		if models, err := n.discoverer(ctx); err == nil && len(models) > 0 {
			return models
		}
	}
	if len(n.cfg.Models) == 0 {
		return nil
	}
	out := make([]contracts.ModelInfo, len(n.cfg.Models))
	copy(out, n.cfg.Models)
	return out
}

// BuildHeartbeatRecord constructs the node's current NodeRecord snapshot for hub registration.
func (n *Node) BuildHeartbeatRecord(ctx context.Context) contracts.NodeRecord {
	st := n.guard.Status(ctx)
	return contracts.NodeRecord{
		NodeID:         n.cfg.NodeID,
		LANGroup:       n.cfg.LANGroup,
		LANEndpoint:    n.cfg.LANEndpoint,
		RelayEndpoint:  n.cfg.RelayEndpoint,
		GuardState:     st.State,
		GuardReason:    st.Reason,
		MaxInflight:    n.cfg.EffectiveMaxInflight(),
		ActiveInflight: n.sem.Active(n.cfg.NodeID),
		Models:         n.CurrentModels(ctx),
		LastSeenAt:     n.now().UTC(),
		TTLSeconds:     n.cfg.EffectiveTTLSeconds(),
	}
}

// SyncOnce sends one heartbeat to the hub and refreshes the local directory cache.
// If the hub is unreachable, existing cached peers are preserved.
func (n *Node) SyncOnce(ctx context.Context) error {
	if strings.TrimSpace(n.cfg.HubURL) == "" {
		return nil
	}
	syncCtx, cancel := context.WithTimeout(ctx, n.cfg.ConnectTimeout()+2*time.Second)
	defer cancel()

	var errs []error
	if err := n.sendHeartbeat(syncCtx); err != nil {
		errs = append(errs, err)
	}
	if err := n.refreshDirectory(syncCtx); err != nil {
		n.cache.MarkHubUnreachable()
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// StartSyncLoop runs an immediate sync and then syncs periodically until ctx is cancelled.
func (n *Node) StartSyncLoop(ctx context.Context) {
	if strings.TrimSpace(n.cfg.HubURL) == "" {
		return
	}
	if err := n.SyncOnce(ctx); err != nil && n.logger != nil {
		n.logger.Warn("initial hub sync failed; continuing with cached directory", slog.String("error", err.Error()))
	}
	ticker := time.NewTicker(n.cfg.HeartbeatInterval())
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := n.SyncOnce(ctx); err != nil && n.logger != nil {
					n.logger.Warn("periodic hub sync failed; retaining cached directory", slog.String("error", err.Error()))
				}
			}
		}
	}()
}

func (n *Node) sendHeartbeat(ctx context.Context) error {
	if !n.cfg.AllowInsecureLANHTTP && !hub.IsSecureOrLoopbackHTTP(n.cfg.HubURL) {
		return errors.New("insecure_hub_url")
	}
	rec := n.BuildHeartbeatRecord(ctx)
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(n.cfg.HubURL, "/")+"/v1/nodes/heartbeat", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token := n.clusterTokens.Primary(); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := n.hubClient.Do(req)
	if err != nil {
		return fmt.Errorf("heartbeat post: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 8<<10))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("heartbeat returned status %d", resp.StatusCode)
	}
	return nil
}

func (n *Node) refreshDirectory(ctx context.Context) error {
	if !n.cfg.AllowInsecureLANHTTP && !hub.IsSecureOrLoopbackHTTP(n.cfg.HubURL) {
		return errors.New("insecure_hub_url")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(n.cfg.HubURL, "/")+"/v1/nodes", nil)
	if err != nil {
		return err
	}
	if token := n.clusterTokens.Primary(); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := n.hubClient.Do(req)
	if err != nil {
		return fmt.Errorf("directory get: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 8<<10))
		return fmt.Errorf("directory get returned status %d", resp.StatusCode)
	}
	var env struct {
		Nodes []contracts.NodeRecord `json:"nodes"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&env); err != nil {
		return fmt.Errorf("decode directory response: %w", err)
	}
	n.cache.UpdateFromHub(env.Nodes, n.now())
	return nil
}

// --- Authenticated LAN Ingress Guard Shim ---

func (n *Node) registerIngressRoutes() {
	n.ingressMux.HandleFunc("GET /healthz", n.handleHealthz)
	n.ingressMux.HandleFunc("GET /guard/status", n.requireIngressAuth(n.handleGuardStatus))
	n.ingressMux.HandleFunc("GET /v1/models", n.requireIngressAuth(n.handleIngressModels))
	n.ingressMux.HandleFunc("/v1/chat/completions", n.requireIngressAuth(n.handleIngressInference("/v1/chat/completions")))
	n.ingressMux.HandleFunc("/v1/embeddings", n.requireIngressAuth(n.handleIngressInference("/v1/embeddings")))
}

func (n *Node) requireIngressAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if n.cfg.IngressAuthRequired() {
			if _, ok := hub.ValidateBearerToken(r, n.clusterTokens.Accepted()...); !ok {
				hub.WriteOpenAIError(w, http.StatusUnauthorized, "authentication_error", "unauthorized", "", "invalid or missing cluster bearer token")
				return
			}
		}
		next(w, r)
	}
}

func (n *Node) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	hub.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (n *Node) handleGuardStatus(w http.ResponseWriter, r *http.Request) {
	hub.WriteJSON(w, http.StatusOK, n.guard.Status(r.Context()))
}

func (n *Node) handleIngressModels(w http.ResponseWriter, r *http.Request) {
	models := n.CurrentModels(r.Context())
	out := make([]hub.OpenAIModelObject, 0, len(models))
	for _, m := range models {
		out = append(out, hub.OpenAIModelObject{
			ID:      m.ID,
			Object:  "model",
			OwnedBy: n.cfg.NodeID,
		})
	}
	hub.WriteJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   out,
	})
}

func (n *Node) handleIngressInference(apiPath string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}
		start := n.now()
		reqID := hub.NewRequestID(r)
		callerID := hub.CallerIDFromRequest(r, "lan-peer")

		// Evaluate local admission guard BEFORE touching the loopback inference backend.
		st := n.guard.Status(r.Context())
		if st.State != contracts.GuardReady {
			payload := guards.GuardBusyErrorPayload(st)
			hub.WriteJSON(w, http.StatusServiceUnavailable, payload)
			hub.EmitAuditRecord(n.logger, n.redactor, contracts.AuditRecord{
				RequestID:  reqID,
				CallerID:   callerID,
				ServedNode: n.cfg.NodeID,
				Transport:  contracts.TransportLAN,
				Status:     http.StatusServiceUnavailable,
				TotalMs:    time.Since(start).Milliseconds(),
				ErrorCode:  payload.Error.Code,
				Timestamp:  n.now().UTC(),
			})
			return
		}

		var meta hub.OpenAIRequestMeta
		var rawBody []byte
		parseSlotHeld := false
		if n.cfg.IngressAllowedModels != nil {
			select {
			case n.ingressParses <- struct{}{}:
				parseSlotHeld = true
			default:
				hub.WriteOpenAIError(w, http.StatusServiceUnavailable, "service_unavailable", "node_busy", "", "local node ingress parsing limit reached")
				return
			}
			defer func() {
				if parseSlotHeld {
					<-n.ingressParses
				}
			}()
			rc := http.NewResponseController(w)
			_ = rc.SetReadDeadline(n.now().Add(n.ingressBodyReadTimeout))
			var err error
			rawBody, meta, err = readAllowlistedIngressRequest(r.Body)
			_ = rc.SetReadDeadline(time.Time{})
			if err != nil {
				if errors.Is(err, errIngressBodyReadTimeout) {
					// The upload is incomplete. Skip draining it before writing the error.
					w.Header().Set("Connection", "close")
					hub.WriteOpenAIError(w, http.StatusRequestTimeout, "invalid_request_error", "request_timeout", "", err.Error())
					return
				}
				hub.WriteOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", "", err.Error())
				return
			}
			if !slices.Contains(n.cfg.IngressAllowedModels, meta.Model) {
				const code = "model_not_allowed"
				w.Header().Set("X-Request-ID", reqID)
				hub.WriteOpenAIError(w, http.StatusForbidden, "permission_error", code, "", "requested model is not allowed on this ingress")
				hub.EmitAuditRecord(n.logger, n.redactor, contracts.AuditRecord{
					RequestID:      reqID,
					CallerID:       callerID,
					RequestedModel: boundedRejectedModel(n.redactor.ScrubString(meta.Model)),
					ServedNode:     n.cfg.NodeID,
					Transport:      contracts.TransportLAN,
					Status:         http.StatusForbidden,
					TotalMs:        time.Since(start).Milliseconds(),
					ErrorCode:      code,
					Timestamp:      n.now().UTC(),
				})
				return
			}
		}

		if strings.TrimSpace(n.cfg.LocalBackendURL) == "" {
			hub.WriteOpenAIError(w, http.StatusServiceUnavailable, "service_unavailable", "no_local_backend", "", "node has no local inference backend configured")
			return
		}

		release, ok := n.sem.TryAcquire(n.cfg.NodeID, n.cfg.EffectiveMaxInflight())
		if !ok {
			hub.WriteOpenAIError(w, http.StatusServiceUnavailable, "service_unavailable", "node_concurrency_full", "max_inflight_reached", "local node concurrency limit reached")
			hub.EmitAuditRecord(n.logger, n.redactor, contracts.AuditRecord{
				RequestID:  reqID,
				CallerID:   callerID,
				ServedNode: n.cfg.NodeID,
				Transport:  contracts.TransportLAN,
				Status:     http.StatusServiceUnavailable,
				TotalMs:    time.Since(start).Milliseconds(),
				ErrorCode:  "node_concurrency_full",
				Timestamp:  n.now().UTC(),
			})
			return
		}
		defer release()
		// The inference slot now accounts for the buffered request through forwarding.
		if parseSlotHeld {
			<-n.ingressParses
			parseSlotHeld = false
		}

		if n.cfg.IngressAllowedModels == nil {
			var err error
			meta, err = hub.ParseOpenAIRequest(r.Body)
			if err != nil {
				hub.WriteOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", "", err.Error())
				return
			}
			rawBody, err = hub.RewriteModelBody(meta.Fields, meta.Model)
			if err != nil {
				hub.WriteOpenAIError(w, http.StatusInternalServerError, "server_error", "rewrite_failed", "", "failed to serialize request")
				return
			}
		}

		extraHeaders := map[string]string{
			"X-Request-ID":  reqID,
			"X-Served-Node": n.cfg.NodeID,
			"X-Transport":   string(contracts.TransportLAN),
		}
		res := hub.ForwardOpenAIRequest(
			r.Context(),
			n.backendClient,
			n.cfg.IdleStreamTimeout(),
			n.cfg.LocalBackendURL,
			apiPath,
			"",
			rawBody,
			meta.Stream,
			w,
			extraHeaders,
			start,
		)
		if !res.Committed {
			status := res.StatusCode
			if status == 0 {
				status = http.StatusBadGateway
			}
			hub.WriteOpenAIError(w, status, "service_unavailable", res.ErrorCode, res.ErrorReason, "local inference backend failed")
		}
		hub.EmitAuditRecord(n.logger, n.redactor, contracts.AuditRecord{
			RequestID:        reqID,
			CallerID:         callerID,
			RequestedModel:   meta.Model,
			ServedNode:       n.cfg.NodeID,
			Transport:        contracts.TransportLAN,
			ServedModel:      meta.Model,
			Status:           res.StatusCode,
			TTFTMs:           res.TTFTMs,
			TotalMs:          time.Since(start).Milliseconds(),
			PromptTokens:     res.PromptTokens,
			CompletionTokens: res.CompletionTokens,
			ErrorCode:        res.ErrorCode,
			Timestamp:        n.now().UTC(),
		})
	}
}

func boundedRejectedModel(model string) string {
	const maxBytes = 256
	const suffix = "...(truncated)"
	if len(model) <= maxBytes {
		return model
	}
	end := maxBytes - len(suffix)
	for !utf8.RuneStart(model[end]) {
		end--
	}
	return model[:end] + suffix
}

// readAllowlistedIngressRequest preserves the request body and the exact model ID.
func readAllowlistedIngressRequest(body io.Reader) ([]byte, hub.OpenAIRequestMeta, error) {
	var meta hub.OpenAIRequestMeta
	raw, err := io.ReadAll(io.LimitReader(body, hub.MaxRequestBodyBytes+1))
	if err != nil {
		var netErr net.Error
		if errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
			return nil, meta, errIngressBodyReadTimeout
		}
		return nil, meta, errors.New("could not read request body")
	}
	if len(raw) > hub.MaxRequestBodyBytes {
		return nil, meta, errors.New("request body exceeds maximum size")
	}
	if !json.Valid(raw) || bytes.TrimSpace(raw)[0] != '{' {
		return nil, meta, errors.New("request body must be a JSON object")
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	_, _ = dec.Token() // Opening brace of the validated object.
	modelSeen := false
	var value json.RawMessage
	for dec.More() {
		key, _ := dec.Token()
		_ = dec.Decode(&value) // Syntax was checked by json.Valid.
		switch {
		case strings.EqualFold(key.(string), "model"):
			// Different JSON decoders may resolve duplicate or case-variant keys differently.
			if key != "model" || modelSeen {
				return nil, meta, errors.New("request body must use a single lowercase model field")
			}
			modelSeen = true
			if value[0] == '"' && !validIngressModelUnicode(value) {
				return nil, meta, errors.New("field \"model\" contains malformed Unicode")
			}
			if err := json.Unmarshal(value, &meta.Model); err != nil {
				return nil, meta, errors.New("field \"model\" must be a string")
			}
		case key == "stream":
			_ = json.Unmarshal(value, &meta.Stream)
		}
	}
	return raw, meta, nil
}

// validIngressModelUnicode checks a syntactically valid JSON string before
// json.Unmarshal can replace malformed Unicode with U+FFFD.
func validIngressModelUnicode(token []byte) bool {
	if !utf8.Valid(token) {
		return false
	}
	for i := 1; i < len(token)-1; i++ {
		if token[i] != '\\' {
			continue
		}
		i++
		if token[i] != 'u' {
			continue
		}
		unit, _ := strconv.ParseUint(string(token[i+1:i+5]), 16, 16)
		i += 4
		switch {
		case unit >= 0xDC00 && unit <= 0xDFFF:
			return false
		case unit >= 0xD800 && unit <= 0xDBFF:
			if i+6 >= len(token) || token[i+1] != '\\' || token[i+2] != 'u' {
				return false
			}
			low, _ := strconv.ParseUint(string(token[i+3:i+7]), 16, 16)
			if low < 0xDC00 || low > 0xDFFF {
				return false
			}
			i += 6
		}
	}
	return true
}

// --- Local OpenAI Router (Same-LAN Direct First + VPS Relay Fallback) ---

func (n *Node) registerRouterRoutes() {
	n.routerMux.HandleFunc("GET /healthz", n.handleHealthz)
	n.routerMux.HandleFunc("GET /v1/nodes", n.handleRouterNodes)
	n.routerMux.HandleFunc("GET /v1/models", n.handleRouterModels)
	n.routerMux.HandleFunc("POST /v1/chat/completions", n.handleRouterInference("/v1/chat/completions"))
	n.routerMux.HandleFunc("POST /v1/embeddings", n.handleRouterInference("/v1/embeddings"))
}

func (n *Node) handleRouterNodes(w http.ResponseWriter, _ *http.Request) {
	nodes := n.cache.UsableNodes(n.now(), n.cfg.CacheGrace())
	hub.WriteJSON(w, http.StatusOK, map[string]any{
		"nodes":         nodes,
		"hub_reachable": n.cache.HubReachable(),
	})
}

func (n *Node) handleRouterModels(w http.ResponseWriter, _ *http.Request) {
	seen := make(map[string]hub.OpenAIModelObject)
	for poolName := range n.cfg.Pools {
		seen[poolName] = hub.OpenAIModelObject{
			ID:      poolName,
			Object:  "model",
			OwnedBy: "pool",
		}
	}
	for _, node := range n.cache.UsableNodes(n.now(), n.cfg.CacheGrace()) {
		if n.cache.HubReachable() && node.GuardState != contracts.GuardReady {
			continue
		}
		for _, m := range node.Models {
			id := node.NodeID + "/" + m.ID
			seen[id] = hub.OpenAIModelObject{
				ID:      id,
				Object:  "model",
				OwnedBy: node.NodeID,
			}
		}
	}
	out := make([]hub.OpenAIModelObject, 0, len(seen))
	for _, item := range seen {
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	hub.WriteJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   out,
	})
}

type edgeLocalCandidate struct {
	node      contracts.NodeRecord
	model     string
	hotLoaded bool
	priority  int
}

func (n *Node) handleRouterInference(apiPath string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := n.now()
		reqID := hub.NewRequestID(r)
		callerID := hub.CallerIDFromRequest(r, n.cfg.NodeID)

		meta, err := hub.ParseOpenAIRequest(r.Body)
		if err != nil {
			hub.WriteOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", "", err.Error())
			return
		}

		reqModel := meta.Model
		switch {
		case strings.HasPrefix(reqModel, contracts.PoolLocalPrefix):
			n.routeLocalPool(w, r, apiPath, meta, reqID, callerID, start, false)
		case strings.HasPrefix(reqModel, contracts.PoolHybridPrefix):
			n.routeLocalPool(w, r, apiPath, meta, reqID, callerID, start, true)
		case strings.HasPrefix(reqModel, contracts.PoolCloudPrefix):
			n.forwardToHub(w, r, apiPath, meta, reqModel, reqModel, contracts.TransportCloud, reqID, callerID, start, 0)
		case strings.HasPrefix(reqModel, "pool/"):
			hub.WriteOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_model_namespace", "", "unsupported pool namespace")
		default:
			nodeID, modelID, ok := strings.Cut(reqModel, "/")
			if !ok || strings.TrimSpace(nodeID) == "" || strings.TrimSpace(modelID) == "" {
				hub.WriteOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_model_namespace", "", "model must use explicit namespace <node_id>/<model> or pool/<local|cloud|hybrid>-*")
				return
			}
			n.routePinnedNode(w, r, apiPath, meta, nodeID, modelID, reqID, callerID, start)
		}
	}
}

func (n *Node) routeLocalPool(
	w http.ResponseWriter,
	r *http.Request,
	apiPath string,
	meta hub.OpenAIRequestMeta,
	reqID, callerID string,
	start time.Time,
	allowCloudFallback bool,
) {
	poolCfg, hasPool := n.cfg.Pools[meta.Model]
	if !hasPool {
		if strings.TrimSpace(n.cfg.HubURL) == "" {
			hub.WriteOpenAIError(w, http.StatusNotFound, "invalid_request_error", "pool_not_found", "", fmt.Sprintf("pool %q is not configured", meta.Model))
			return
		}
		// Delegate unknown pool resolution to hub (which enforces pool/local-* hard invariant).
		n.forwardToHub(w, r, apiPath, meta, meta.Model, meta.Model, contracts.TransportRelay, reqID, callerID, start, 0)
		return
	}

	cands, lastBusyReason := n.resolveCachedPoolCandidates(poolCfg.Nodes)
	failovers := 0
	lastStatus := http.StatusServiceUnavailable
	lastCode := "no_local_nodes_available"
	lastReason := lastBusyReason
	if lastBusyReason != "" {
		lastCode = "node_guard_busy"
	}

	for _, cand := range cands {
		res, transport, usedFailovers, done := n.dispatchToNode(w, r, apiPath, meta, cand.node, cand.model, meta.Model, reqID, callerID, start, failovers)
		failovers = usedFailovers
		if done {
			if !res.Committed && !res.Retryable {
				hub.WriteOpenAIError(w, http.StatusRequestTimeout, "client_error", res.ErrorCode, res.ErrorReason, "request cancelled by client")
			}
			_ = transport
			return
		}
		failovers++
		if res.StatusCode != 0 {
			lastStatus = res.StatusCode
		}
		if res.ErrorCode != "" {
			lastCode = res.ErrorCode
		}
		if res.ErrorReason != "" {
			lastReason = res.ErrorReason
		}
	}

	// HARD INVARIANT: pool/local-* NEVER falls back to cloud providers.
	if allowCloudFallback && strings.TrimSpace(n.cfg.HubURL) != "" {
		n.forwardToHub(w, r, apiPath, meta, meta.Model, meta.Model, contracts.TransportCloud, reqID, callerID, start, failovers)
		return
	}

	hub.WriteOpenAIError(w, lastStatus, "service_unavailable", lastCode, lastReason, fmt.Sprintf("no ready local nodes available for %q", meta.Model))
	hub.EmitAuditRecord(n.logger, n.redactor, contracts.AuditRecord{
		RequestID:      reqID,
		CallerID:       callerID,
		RequestedModel: meta.Model,
		ResolvedPool:   meta.Model,
		Status:         lastStatus,
		Failovers:      failovers,
		TotalMs:        time.Since(start).Milliseconds(),
		ErrorCode:      lastCode,
		Timestamp:      n.now().UTC(),
	})
}

func (n *Node) routePinnedNode(
	w http.ResponseWriter,
	r *http.Request,
	apiPath string,
	meta hub.OpenAIRequestMeta,
	nodeID, modelID string,
	reqID, callerID string,
	start time.Time,
) {
	rec, usable, exists := n.cache.Lookup(nodeID, n.now(), n.cfg.CacheGrace())
	if !exists || !usable {
		if strings.TrimSpace(n.cfg.HubURL) != "" {
			n.forwardToHub(w, r, apiPath, meta, meta.Model, "", contracts.TransportRelay, reqID, callerID, start, 0)
			return
		}
		hub.WriteOpenAIError(w, http.StatusServiceUnavailable, "service_unavailable", "node_unavailable", "", fmt.Sprintf("node %q is unavailable in local cache", nodeID))
		return
	}

	if n.cache.HubReachable() && rec.GuardState != contracts.GuardReady {
		hub.WriteOpenAIError(w, http.StatusServiceUnavailable, "service_unavailable", "node_guard_busy", rec.GuardReason, fmt.Sprintf("node %q admission guard is %s", nodeID, rec.GuardState))
		return
	}

	res, _, failovers, done := n.dispatchToNode(w, r, apiPath, meta, rec, modelID, "", reqID, callerID, start, 0)
	if done {
		if !res.Committed && !res.Retryable {
			hub.WriteOpenAIError(w, http.StatusRequestTimeout, "client_error", res.ErrorCode, res.ErrorReason, "request cancelled by client")
		}
		return
	}

	status := res.StatusCode
	if status == 0 {
		status = http.StatusServiceUnavailable
	}
	code := res.ErrorCode
	if code == "" {
		code = "node_unavailable"
	}
	hub.WriteOpenAIError(w, status, "service_unavailable", code, res.ErrorReason, fmt.Sprintf("node %q could not serve model %q", nodeID, modelID))
	hub.EmitAuditRecord(n.logger, n.redactor, contracts.AuditRecord{
		RequestID:      reqID,
		CallerID:       callerID,
		RequestedModel: meta.Model,
		ServedNode:     nodeID,
		ServedModel:    modelID,
		Status:         status,
		Failovers:      failovers,
		TotalMs:        time.Since(start).Milliseconds(),
		ErrorCode:      code,
		Timestamp:      n.now().UTC(),
	})
}

// dispatchToNode implements Same-LAN Direct First + VPS Relay Fallback for a single target node.
// Returns done=true when a final response was committed (or client cancelled).
func (n *Node) dispatchToNode(
	w http.ResponseWriter,
	r *http.Request,
	apiPath string,
	meta hub.OpenAIRequestMeta,
	node contracts.NodeRecord,
	targetModel string,
	resolvedPool string,
	reqID, callerID string,
	start time.Time,
	failovers int,
) (hub.AttemptResult, contracts.TransportKind, int, bool) {
	sameLAN := strings.TrimSpace(n.cfg.LANGroup) != "" &&
		strings.TrimSpace(node.LANGroup) == strings.TrimSpace(n.cfg.LANGroup) &&
		strings.TrimSpace(node.LANEndpoint) != ""

	if sameLAN && !hub.IsSecureOrLoopbackHTTP(node.LANEndpoint) && !n.cfg.AllowInsecureLANHTTP {
		sameLAN = false
	}

	if sameLAN {
		body, err := hub.RewriteModelBody(meta.Fields, targetModel)
		if err != nil {
			return hub.AttemptResult{StatusCode: http.StatusInternalServerError, ErrorCode: "rewrite_failed"}, contracts.TransportLAN, failovers, false
		}
		extraHeaders := map[string]string{
			"X-Request-ID":  reqID,
			"X-Served-Node": node.NodeID,
			"X-Transport":   string(contracts.TransportLAN),
		}
		res := hub.ForwardOpenAIRequest(
			r.Context(),
			n.lanClient,
			n.cfg.IdleStreamTimeout(),
			node.LANEndpoint,
			apiPath,
			n.clusterTokens.Primary(),
			body,
			meta.Stream,
			w,
			extraHeaders,
			start,
		)
		if res.Committed {
			hub.EmitAuditRecord(n.logger, n.redactor, contracts.AuditRecord{
				RequestID:        reqID,
				CallerID:         callerID,
				RequestedModel:   meta.Model,
				ResolvedPool:     resolvedPool,
				ServedNode:       node.NodeID,
				Transport:        contracts.TransportLAN,
				ServedModel:      targetModel,
				Status:           res.StatusCode,
				Failovers:        failovers,
				TTFTMs:           res.TTFTMs,
				TotalMs:          time.Since(start).Milliseconds(),
				PromptTokens:     res.PromptTokens,
				CompletionTokens: res.CompletionTokens,
				ErrorCode:        res.ErrorCode,
				Timestamp:        n.now().UTC(),
			})
			return res, contracts.TransportLAN, failovers, true
		}
		if !res.Retryable {
			return res, contracts.TransportLAN, failovers, true
		}
		// If the node explicitly rejected admission (503 guard busy or concurrency full),
		// do NOT relay to the same busy node via VPS; fail over immediately to the next node.
		if res.StatusCode == http.StatusServiceUnavailable {
			return res, contracts.TransportLAN, failovers, false
		}
		// Direct LAN connect failed: fall back to VPS hub relay if configured.
		if !res.ConnectError || strings.TrimSpace(n.cfg.HubURL) == "" {
			return res, contracts.TransportLAN, failovers, false
		}
		failovers++
	}

	if strings.TrimSpace(n.cfg.HubURL) == "" {
		return hub.AttemptResult{
			StatusCode: http.StatusServiceUnavailable,
			Retryable:  true,
			ErrorCode:  "hub_relay_unconfigured",
		}, contracts.TransportRelay, failovers, false
	}
	if !n.cfg.AllowInsecureLANHTTP && !hub.IsSecureOrLoopbackHTTP(n.cfg.HubURL) {
		return hub.AttemptResult{StatusCode: http.StatusBadGateway, Retryable: true, ErrorCode: "insecure_hub_url"}, contracts.TransportRelay, failovers, true
	}

	relayModel := node.NodeID + "/" + targetModel
	body, err := hub.RewriteModelBody(meta.Fields, relayModel)
	if err != nil {
		return hub.AttemptResult{StatusCode: http.StatusInternalServerError, ErrorCode: "rewrite_failed"}, contracts.TransportRelay, failovers, false
	}
	extraHeaders := map[string]string{
		"X-Request-ID":  reqID,
		"X-Served-Node": node.NodeID,
		"X-Transport":   string(contracts.TransportRelay),
	}
	res := hub.ForwardOpenAIRequest(
		r.Context(),
		n.hubClient,
		n.cfg.IdleStreamTimeout(),
		n.cfg.HubURL,
		apiPath,
		n.clusterTokens.Primary(),
		body,
		meta.Stream,
		w,
		extraHeaders,
		start,
	)
	if res.Committed {
		hub.EmitAuditRecord(n.logger, n.redactor, contracts.AuditRecord{
			RequestID:        reqID,
			CallerID:         callerID,
			RequestedModel:   meta.Model,
			ResolvedPool:     resolvedPool,
			ServedNode:       node.NodeID,
			Transport:        contracts.TransportRelay,
			ServedModel:      targetModel,
			Status:           res.StatusCode,
			Failovers:        failovers,
			TTFTMs:           res.TTFTMs,
			TotalMs:          time.Since(start).Milliseconds(),
			PromptTokens:     res.PromptTokens,
			CompletionTokens: res.CompletionTokens,
			ErrorCode:        res.ErrorCode,
			Timestamp:        n.now().UTC(),
		})
		return res, contracts.TransportRelay, failovers, true
	}
	if !res.Retryable {
		return res, contracts.TransportRelay, failovers, true
	}
	return res, contracts.TransportRelay, failovers, false
}

func (n *Node) forwardToHub(
	w http.ResponseWriter,
	r *http.Request,
	apiPath string,
	meta hub.OpenAIRequestMeta,
	hubModel string,
	resolvedPool string,
	transport contracts.TransportKind,
	reqID, callerID string,
	start time.Time,
	failovers int,
) {
	if strings.TrimSpace(n.cfg.HubURL) == "" {
		hub.WriteOpenAIError(w, http.StatusServiceUnavailable, "service_unavailable", "hub_relay_unconfigured", "", "hub_url is not configured")
		return
	}
	if !n.cfg.AllowInsecureLANHTTP && !hub.IsSecureOrLoopbackHTTP(n.cfg.HubURL) {
		hub.WriteOpenAIError(w, http.StatusBadGateway, "service_unavailable", "insecure_hub_url", "", "hub_url requires https or loopback http")
		return
	}
	body, err := hub.RewriteModelBody(meta.Fields, hubModel)
	if err != nil {
		hub.WriteOpenAIError(w, http.StatusInternalServerError, "server_error", "rewrite_failed", "", "failed to serialize request")
		return
	}
	extraHeaders := map[string]string{
		"X-Request-ID": reqID,
		"X-Transport":  string(transport),
	}
	res := hub.ForwardOpenAIRequest(
		r.Context(),
		n.hubClient,
		n.cfg.IdleStreamTimeout(),
		n.cfg.HubURL,
		apiPath,
		n.clusterTokens.Primary(),
		body,
		meta.Stream,
		w,
		extraHeaders,
		start,
	)
	if !res.Committed {
		status := res.StatusCode
		if status == 0 {
			status = http.StatusServiceUnavailable
		}
		hub.WriteOpenAIError(w, status, "service_unavailable", res.ErrorCode, res.ErrorReason, "hub relay request failed")
	}
	hub.EmitAuditRecord(n.logger, n.redactor, contracts.AuditRecord{
		RequestID:        reqID,
		CallerID:         callerID,
		RequestedModel:   meta.Model,
		ResolvedPool:     resolvedPool,
		Transport:        transport,
		ServedModel:      hubModel,
		Status:           res.StatusCode,
		Failovers:        failovers,
		TTFTMs:           res.TTFTMs,
		TotalMs:          time.Since(start).Milliseconds(),
		PromptTokens:     res.PromptTokens,
		CompletionTokens: res.CompletionTokens,
		ErrorCode:        res.ErrorCode,
		Timestamp:        n.now().UTC(),
	})
}

func (n *Node) resolveCachedPoolCandidates(targets []hub.PoolTarget) ([]edgeLocalCandidate, string) {
	usable := n.cache.UsableNodes(n.now(), n.cfg.CacheGrace())
	reachable := n.cache.HubReachable()
	byID := make(map[string]contracts.NodeRecord, len(usable))
	for _, node := range usable {
		byID[node.NodeID] = node
	}

	cands := make([]edgeLocalCandidate, 0, len(targets))
	seen := make(map[string]struct{})
	var lastBusyReason string

	for prio, target := range targets {
		if target.NodeID != "" {
			node, ok := byID[target.NodeID]
			if !ok {
				continue
			}
			if reachable && node.GuardState != contracts.GuardReady {
				if node.GuardReason != "" {
					lastBusyReason = node.GuardReason
				} else {
					lastBusyReason = string(node.GuardState)
				}
				continue
			}
			found, hot := node.HasModel(target.Model)
			if len(node.Models) > 0 && !found {
				continue
			}
			key := node.NodeID + "/" + target.Model
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			cands = append(cands, edgeLocalCandidate{
				node:      node,
				model:     target.Model,
				hotLoaded: hot,
				priority:  prio,
			})
			continue
		}

		for _, node := range usable {
			if reachable && node.GuardState != contracts.GuardReady {
				if node.GuardReason != "" {
					lastBusyReason = node.GuardReason
				}
				continue
			}
			found, hot := node.HasModel(target.Model)
			if !found {
				continue
			}
			key := node.NodeID + "/" + target.Model
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			cands = append(cands, edgeLocalCandidate{
				node:      node,
				model:     target.Model,
				hotLoaded: hot,
				priority:  prio,
			})
		}
	}

	sort.SliceStable(cands, func(i, j int) bool {
		if cands[i].hotLoaded != cands[j].hotLoaded {
			return cands[i].hotLoaded
		}
		if cands[i].priority != cands[j].priority {
			return cands[i].priority < cands[j].priority
		}
		return cands[i].node.ActiveInflight < cands[j].node.ActiveInflight
	})

	return cands, lastBusyReason
}
