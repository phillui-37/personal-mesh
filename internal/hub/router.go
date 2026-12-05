package hub

import (
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// Candidate represents one ordered backend target resolved by the namespace router.
type Candidate struct {
	NodeID      string
	Provider    string
	Model       string
	Endpoint    string
	APIKey      string
	Transport   contracts.TransportKind
	HotLoaded   bool
	MaxInflight int
	Priority    int
	Active      int
}

// RoutePlan holds the resolved pool name (if any) and ordered candidate list for a request.
type RoutePlan struct {
	RequestedModel string
	ResolvedPool   string
	LocalOnly      bool
	Candidates     []Candidate
}

// RouteError carries HTTP status and OpenAI error fields when route resolution fails upfront.
type RouteError struct {
	Status  int
	Code    string
	Type    string
	Reason  string
	Message string
}

func (e *RouteError) Error() string {
	return e.Message
}

// ResolveRoute resolves an explicit model namespace (<node_id>/<model>, pool/local-*, pool/cloud-*, pool/hybrid-*)
// into an ordered list of candidates.
// HARD INVARIANT: pool/local-* NEVER produces cloud candidates.
func ResolveRoute(
	requestedModel string,
	pools map[string]PoolConfig,
	cloudProviders map[string]CloudProvider,
	cloudKeys map[string]string,
	nodes []contracts.NodeRecord,
	allNodes map[string]NodeLookup,
) (RoutePlan, *RouteError) {
	req := strings.TrimSpace(requestedModel)
	if req == "" {
		return RoutePlan{}, &RouteError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_model_namespace",
			Type:    "invalid_request_error",
			Message: "model is required",
		}
	}

	switch {
	case strings.HasPrefix(req, contracts.PoolLocalPrefix):
		pool, ok := pools[req]
		if !ok {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusNotFound,
				Code:    "pool_not_found",
				Type:    "invalid_request_error",
				Message: fmt.Sprintf("local pool %q is not configured", req),
			}
		}
		// HARD INVARIANT: never consult pool.CloudTargets or cloudProviders for pool/local-*.
		localCands, lastBusyReason := resolveLocalPoolCandidates(pool.Nodes, nodes)
		if len(localCands) == 0 {
			code := "no_local_nodes_available"
			if lastBusyReason != "" {
				code = "node_guard_busy"
			}
			return RoutePlan{}, &RouteError{
				Status:  http.StatusServiceUnavailable,
				Code:    code,
				Type:    "service_unavailable",
				Reason:  lastBusyReason,
				Message: fmt.Sprintf("no ready local nodes available for %q", req),
			}
		}
		return RoutePlan{
			RequestedModel: req,
			ResolvedPool:   req,
			LocalOnly:      true,
			Candidates:     localCands,
		}, nil

	case strings.HasPrefix(req, contracts.PoolCloudPrefix):
		pool, ok := pools[req]
		if !ok {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusNotFound,
				Code:    "pool_not_found",
				Type:    "invalid_request_error",
				Message: fmt.Sprintf("cloud pool %q is not configured", req),
			}
		}
		cloudCands := resolveCloudCandidates(pool.CloudTargets, cloudProviders, cloudKeys)
		if len(cloudCands) == 0 {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusServiceUnavailable,
				Code:    "no_cloud_targets_available",
				Type:    "service_unavailable",
				Message: fmt.Sprintf("no cloud targets configured for %q", req),
			}
		}
		return RoutePlan{
			RequestedModel: req,
			ResolvedPool:   req,
			Candidates:     cloudCands,
		}, nil

	case strings.HasPrefix(req, contracts.PoolHybridPrefix):
		pool, ok := pools[req]
		if !ok {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusNotFound,
				Code:    "pool_not_found",
				Type:    "invalid_request_error",
				Message: fmt.Sprintf("hybrid pool %q is not configured", req),
			}
		}
		localCands, _ := resolveLocalPoolCandidates(pool.Nodes, nodes)
		cloudCands := resolveCloudCandidates(pool.CloudTargets, cloudProviders, cloudKeys)
		all := append(localCands, cloudCands...)
		if len(all) == 0 {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusServiceUnavailable,
				Code:    "no_candidates_available",
				Type:    "service_unavailable",
				Message: fmt.Sprintf("no local or cloud targets available for %q", req),
			}
		}
		return RoutePlan{
			RequestedModel: req,
			ResolvedPool:   req,
			Candidates:     all,
		}, nil

	case strings.HasPrefix(req, "pool/"):
		return RoutePlan{}, &RouteError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_model_namespace",
			Type:    "invalid_request_error",
			Message: fmt.Sprintf("unsupported pool namespace %q; expected pool/local-*, pool/cloud-*, or pool/hybrid-*", req),
		}

	default:
		nodeID, modelID, ok := strings.Cut(req, "/")
		if !ok || strings.TrimSpace(nodeID) == "" || strings.TrimSpace(modelID) == "" {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusBadRequest,
				Code:    "invalid_model_namespace",
				Type:    "invalid_request_error",
				Message: fmt.Sprintf("model %q must use explicit namespace <node_id>/<model> or pool/<local|cloud|hybrid>-*", req),
			}
		}
		lookup, exists := allNodes[nodeID]
		if !exists {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusNotFound,
				Code:    "node_not_found",
				Type:    "invalid_request_error",
				Message: fmt.Sprintf("node %q is not registered", nodeID),
			}
		}
		if !lookup.Fresh {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusServiceUnavailable,
				Code:    "node_stale",
				Type:    "service_unavailable",
				Reason:  "heartbeat_stale",
				Message: fmt.Sprintf("node %q heartbeat is stale", nodeID),
			}
		}
		if lookup.Record.GuardState != contracts.GuardReady {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusServiceUnavailable,
				Code:    "node_guard_busy",
				Type:    "service_unavailable",
				Reason:  lookup.Record.GuardReason,
				Message: fmt.Sprintf("node %q admission guard is %s", nodeID, lookup.Record.GuardState),
			}
		}
		if strings.TrimSpace(lookup.Record.RelayEndpoint) == "" {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusServiceUnavailable,
				Code:    "node_relay_unavailable",
				Type:    "service_unavailable",
				Message: fmt.Sprintf("node %q has no relay_endpoint", nodeID),
			}
		}
		found, hot := lookup.Record.HasModel(modelID)
		if len(lookup.Record.Models) > 0 && !found {
			return RoutePlan{}, &RouteError{
				Status:  http.StatusNotFound,
				Code:    "model_not_found",
				Type:    "invalid_request_error",
				Message: fmt.Sprintf("node %q does not advertise model %q", nodeID, modelID),
			}
		}
		return RoutePlan{
			RequestedModel: req,
			LocalOnly:      true,
			Candidates: []Candidate{
				{
					NodeID:      lookup.Record.NodeID,
					Model:       modelID,
					Endpoint:    lookup.Record.RelayEndpoint,
					Transport:   contracts.TransportRelay,
					HotLoaded:   hot,
					MaxInflight: maxInt(lookup.Record.MaxInflight, 1),
					Active:      lookup.Record.ActiveInflight,
				},
			},
		}, nil
	}
}

// NodeLookup pairs a node record with its current TTL freshness status.
type NodeLookup struct {
	Record contracts.NodeRecord
	Fresh  bool
}

func resolveLocalPoolCandidates(targets []PoolTarget, freshNodes []contracts.NodeRecord) ([]Candidate, string) {
	byID := make(map[string]contracts.NodeRecord, len(freshNodes))
	for _, n := range freshNodes {
		byID[n.NodeID] = n
	}

	cands := make([]Candidate, 0, len(targets))
	seen := make(map[string]struct{})
	var lastBusyReason string

	for prio, target := range targets {
		if target.NodeID != "" {
			node, ok := byID[target.NodeID]
			if !ok {
				continue
			}
			if node.GuardState != contracts.GuardReady {
				if node.GuardReason != "" {
					lastBusyReason = node.GuardReason
				} else {
					lastBusyReason = string(node.GuardState)
				}
				continue
			}
			if strings.TrimSpace(node.RelayEndpoint) == "" {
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
			cands = append(cands, Candidate{
				NodeID:      node.NodeID,
				Model:       target.Model,
				Endpoint:    node.RelayEndpoint,
				Transport:   contracts.TransportRelay,
				HotLoaded:   hot,
				MaxInflight: maxInt(node.MaxInflight, 1),
				Priority:    prio,
				Active:      node.ActiveInflight,
			})
			continue
		}

		// Wildcard node_id: match any fresh ready node advertising target.Model.
		for _, node := range freshNodes {
			if node.GuardState != contracts.GuardReady {
				if node.GuardReason != "" {
					lastBusyReason = node.GuardReason
				}
				continue
			}
			if strings.TrimSpace(node.RelayEndpoint) == "" {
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
			cands = append(cands, Candidate{
				NodeID:      node.NodeID,
				Model:       target.Model,
				Endpoint:    node.RelayEndpoint,
				Transport:   contracts.TransportRelay,
				HotLoaded:   hot,
				MaxInflight: maxInt(node.MaxInflight, 1),
				Priority:    prio,
				Active:      node.ActiveInflight,
			})
		}
	}

	SortCandidatesPreferHot(cands)
	return cands, lastBusyReason
}

// SortCandidatesPreferHot orders hot-loaded candidates first, preserving configured priority order within each tier.
func SortCandidatesPreferHot(cands []Candidate) {
	sort.SliceStable(cands, func(i, j int) bool {
		if cands[i].HotLoaded != cands[j].HotLoaded {
			return cands[i].HotLoaded
		}
		if cands[i].Priority != cands[j].Priority {
			return cands[i].Priority < cands[j].Priority
		}
		return cands[i].Active < cands[j].Active
	})
}

func resolveCloudCandidates(targets []PoolTarget, providers map[string]CloudProvider, keys map[string]string) []Candidate {
	cands := make([]Candidate, 0, len(targets))
	for prio, t := range targets {
		prov, ok := providers[t.Provider]
		if !ok {
			continue
		}
		cands = append(cands, Candidate{
			Provider:  t.Provider,
			Model:     t.Model,
			Endpoint:  prov.BaseURL,
			APIKey:    keys[t.Provider],
			Transport: contracts.TransportCloud,
			Priority:  prio,
		})
	}
	return cands
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
