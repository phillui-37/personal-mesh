package hub

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
	"github.com/open-personal-ai/framework/pkg/logging"
)

// Server implements the VPS Discovery Hub & Fallback Relay HTTP service.
type Server struct {
	cfg      Config
	secrets  ResolvedSecrets
	logger        *slog.Logger
	redactor      *logging.Redactor
	registry      *Registry
	sem           *Semaphore
	client        *http.Client
	cloudClient   *http.Client
	clusterTokens *ClusterTokenRing
	now           func() time.Time
	mux           *http.ServeMux
}

// Option customizes a hub Server (e.g. clock injection for tests).
type Option func(*Server)

func noRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// WithRelayTransport overrides the cluster relay transport without enabling redirects.
func WithRelayTransport(rt http.RoundTripper) Option {
	return func(s *Server) {
		if rt != nil {
			s.client.Transport = rt
			s.client.CheckRedirect = noRedirect
		}
	}
}

// WithCloudTransport overrides the cloud transport without enabling redirects.
func WithCloudTransport(rt http.RoundTripper) Option {
	return func(s *Server) {
		if rt != nil {
			s.cloudClient.Transport = rt
			s.cloudClient.CheckRedirect = noRedirect
		}
	}
}

// WithClock overrides the clock used for TTL freshness and audit timestamps.
func WithClock(now func() time.Time) Option {
	return func(s *Server) {
		if now != nil {
			s.now = now
		}
	}
}

// NewServer constructs a validated Discovery Hub & Fallback Relay HTTP server.
func NewServer(cfg Config, secrets ResolvedSecrets, logger *slog.Logger, opts ...Option) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	clientTLS, err := cfg.ClientTLS.BuildClientTLSConfig()
	if err != nil {
		return nil, err
	}
	sem := NewSemaphore()
	s := &Server{
		cfg:           cfg,
		secrets:       secrets,
		logger:        logger,
		redactor:      logging.NewRedactor(secrets.All()...),
		sem:           sem,
		client: &http.Client{
			Transport: NewHTTPTransportWithTLS(cfg.ConnectTimeout(), cfg.TTFTTimeout(), clientTLS),
			CheckRedirect: noRedirect,
		},
		cloudClient: &http.Client{
			Transport: NewHTTPTransport(cfg.ConnectTimeout(), cfg.TTFTTimeout()),
			CheckRedirect: noRedirect,
		},
		clusterTokens: NewClusterTokenRing(secrets.ClusterToken, secrets.PreviousClusterToken),
		now:           time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	s.registry = NewRegistry(cfg.NodeTTLSeconds, s.now, sem)
	s.mux = http.NewServeMux()
	s.registerRoutes()
	return s, nil
}

// Handler returns the root http.Handler for the hub server.
func (s *Server) Handler() http.Handler {
	return s.mux
}

// Registry exposes the node directory for inspection in tests.
func (s *Server) Registry() *Registry {
	return s.registry
}

func (s *Server) RotateClusterToken(newToken string, keepPrevious bool) error {
	if err := ValidateClusterToken(newToken); err != nil {
		return err
	}
	s.redactor.AddSecrets(newToken)
	logging.AddSecrets(s.logger, newToken)
	return s.clusterTokens.Rotate(newToken, keepPrevious)
}

func (s *Server) DropPreviousClusterToken() {
	s.clusterTokens.DropPrevious()
}

func (s *Server) ReloadClusterTokenFile(path string, keepPrevious bool) error {
	active, err := ReadClusterTokenFile(path)
	if err != nil {
		return err
	}
	s.redactor.AddSecrets(active)
	logging.AddSecrets(s.logger, active)
	return s.clusterTokens.Rotate(active, keepPrevious)
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("POST /v1/nodes/heartbeat", s.requireClusterAuth(s.handleHeartbeat))
	s.mux.HandleFunc("GET /v1/nodes", s.requireAnyAuth(s.handleListNodes))
	s.mux.HandleFunc("GET /v1/models", s.requireAnyAuth(s.handleListModels))
	s.mux.HandleFunc("POST /v1/chat/completions", s.requireAnyAuth(s.handleInference("/v1/chat/completions")))
	s.mux.HandleFunc("POST /v1/embeddings", s.requireAnyAuth(s.handleInference("/v1/embeddings")))
}

func (s *Server) requireClusterAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AuthRequired() {
			if _, ok := ValidateBearerToken(r, s.clusterTokens.Accepted()...); !ok {
				WriteOpenAIError(w, http.StatusUnauthorized, "authentication_error", "unauthorized", "", "invalid or missing cluster bearer token")
				return
			}
		}
		next(w, r)
	}
}

func (s *Server) requireAnyAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AuthRequired() {
			accepted := append([]string{s.secrets.ClientToken}, s.clusterTokens.Accepted()...)
			if _, ok := ValidateBearerToken(r, accepted...); !ok {
				WriteOpenAIError(w, http.StatusUnauthorized, "authentication_error", "unauthorized", "", "invalid or missing bearer token")
				return
			}
		}
		next(w, r)
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var rec contracts.NodeRecord
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rec); err != nil {
		WriteOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_heartbeat", "", err.Error())
		return
	}
	if strings.TrimSpace(rec.RelayEndpoint) != "" && !s.cfg.AllowInsecureRelayHTTP && !IsSecureOrLoopbackHTTP(rec.RelayEndpoint) {
		WriteOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_heartbeat", "", "relay_endpoint requires https or loopback http unless allow_insecure_relay_http is true")
		return
	}
	stored, err := s.registry.UpsertHeartbeat(rec)
	if err != nil {
		WriteOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_heartbeat", "", err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, stored)
}

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	includeStale := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("include_stale")), "true")
	nodes := s.registry.List(includeStale)
	WriteJSON(w, http.StatusOK, map[string]any{
		"nodes": nodes,
	})
}

func (s *Server) handleListModels(w http.ResponseWriter, _ *http.Request) {
	WriteJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   s.registry.ListModels(s.cfg.Pools),
	})
}

func (s *Server) handleInference(apiPath string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := s.now()
		reqID := NewRequestID(r)
		callerID := CallerIDFromRequest(r, "client")

		meta, err := ParseOpenAIRequest(r.Body)
		if err != nil {
			WriteOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", "", err.Error())
			EmitAuditRecord(s.logger, s.redactor, contracts.AuditRecord{
				RequestID: reqID,
				CallerID:  callerID,
				Status:    http.StatusBadRequest,
				TotalMs:   time.Since(start).Milliseconds(),
				ErrorCode: "invalid_request",
				Timestamp: s.now().UTC(),
			})
			return
		}

		// Snapshot registry state for routing.
		freshNodes := s.registry.List(false)
		allLookups := make(map[string]NodeLookup)
		for _, n := range s.registry.List(true) {
			_, fresh, _ := s.registry.Get(n.NodeID)
			allLookups[n.NodeID] = NodeLookup{Record: n, Fresh: fresh}
		}

		plan, routeErr := ResolveRoute(
			meta.Model,
			s.cfg.Pools,
			s.cfg.CloudProviders,
			s.secrets.CloudAPIKeys,
			freshNodes,
			allLookups,
		)
		if routeErr != nil {
			WriteOpenAIError(w, routeErr.Status, routeErr.Type, routeErr.Code, routeErr.Reason, routeErr.Message)
			EmitAuditRecord(s.logger, s.redactor, contracts.AuditRecord{
				RequestID:      reqID,
				CallerID:       callerID,
				RequestedModel: meta.Model,
				Status:         routeErr.Status,
				TotalMs:        time.Since(start).Milliseconds(),
				ErrorCode:      routeErr.Code,
				Timestamp:      s.now().UTC(),
			})
			return
		}

		failovers := 0
		lastStatus := http.StatusServiceUnavailable
		lastCode := "all_candidates_unavailable"
		lastReason := ""

		for _, cand := range plan.Candidates {
			// Defense-in-depth: pool/local-* must NEVER dispatch to a cloud transport.
			if plan.LocalOnly && cand.Transport == contracts.TransportCloud {
				continue
			}
			if cand.Transport == contracts.TransportCloud && !IsSecureOrLoopbackHTTP(cand.Endpoint) {
				lastStatus = http.StatusBadGateway
				lastCode = "insecure_cloud_endpoint"
				failovers++
				continue
			}
			if cand.Transport != contracts.TransportCloud && !s.cfg.AllowInsecureRelayHTTP && !IsSecureOrLoopbackHTTP(cand.Endpoint) {
				lastStatus = http.StatusBadGateway
				lastCode = "insecure_relay_endpoint"
				failovers++
				continue
			}

			var release func()
			if cand.Transport != contracts.TransportCloud {
				var ok bool
				release, ok = s.sem.TryAcquire(cand.NodeID, cand.MaxInflight)
				if !ok {
					failovers++
					lastStatus = http.StatusServiceUnavailable
					lastCode = "node_concurrency_full"
					lastReason = "max_inflight_reached"
					continue
				}
			}

			rewritten, err := RewriteModelBody(meta.Fields, cand.Model)
			if err != nil {
				if release != nil {
					release()
				}
				WriteOpenAIError(w, http.StatusInternalServerError, "server_error", "rewrite_failed", "", "failed to encode upstream request")
				return
			}

			httpClient := s.client
			token := s.clusterTokens.Primary()
			servedNode := cand.NodeID
			if cand.Transport == contracts.TransportCloud {
				token = cand.APIKey
				httpClient = s.cloudClient
				servedNode = "cloud:" + cand.Provider
			}

			extraHeaders := map[string]string{
				"X-Request-ID":  reqID,
				"X-Served-Node": servedNode,
				"X-Transport":   string(cand.Transport),
			}

			res := ForwardOpenAIRequest(
				r.Context(),
				httpClient,
				s.cfg.IdleStreamTimeout(),
				cand.Endpoint,
				apiPath,
				token,
				rewritten,
				meta.Stream,
				w,
				extraHeaders,
				start,
			)
			if release != nil {
				release()
			}

			if res.Committed {
				EmitAuditRecord(s.logger, s.redactor, contracts.AuditRecord{
					RequestID:        reqID,
					CallerID:         callerID,
					RequestedModel:   meta.Model,
					ResolvedPool:     plan.ResolvedPool,
					ServedNode:       servedNode,
					Transport:        cand.Transport,
					ServedModel:      cand.Model,
					Status:           res.StatusCode,
					Failovers:        failovers,
					TTFTMs:           res.TTFTMs,
					TotalMs:          time.Since(start).Milliseconds(),
					PromptTokens:     res.PromptTokens,
					CompletionTokens: res.CompletionTokens,
					ErrorCode:        res.ErrorCode,
					Timestamp:        s.now().UTC(),
				})
				return
			}

			if !res.Retryable {
				WriteOpenAIError(w, http.StatusRequestTimeout, "client_error", res.ErrorCode, res.ErrorReason, "request cancelled by client")
				EmitAuditRecord(s.logger, s.redactor, contracts.AuditRecord{
					RequestID:      reqID,
					CallerID:       callerID,
					RequestedModel: meta.Model,
					ResolvedPool:   plan.ResolvedPool,
					Status:         res.StatusCode,
					Failovers:      failovers,
					TotalMs:        time.Since(start).Milliseconds(),
					ErrorCode:      res.ErrorCode,
					Timestamp:      s.now().UTC(),
				})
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

		WriteOpenAIError(w, lastStatus, "service_unavailable", lastCode, lastReason, "all eligible inference candidates failed")
		EmitAuditRecord(s.logger, s.redactor, contracts.AuditRecord{
			RequestID:      reqID,
			CallerID:       callerID,
			RequestedModel: meta.Model,
			ResolvedPool:   plan.ResolvedPool,
			Status:         lastStatus,
			Failovers:      failovers,
			TotalMs:        time.Since(start).Milliseconds(),
			ErrorCode:      lastCode,
			Timestamp:      s.now().UTC(),
		})
	}
}
