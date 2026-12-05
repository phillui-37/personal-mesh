package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/pkg/config"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

var (
	snapshotRolePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
	tokenEnvPattern     = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

func runInspection(args []string, stdout, stderr io.Writer) error {
	if len(args) == 1 {
		printUsage(stderr)
		return fmt.Errorf("%s subcommand is required", args[0])
	}
	command := args[0] + " " + args[1]
	if isSnapshotGovernanceCommand(command) {
		return runGovernance(command, args[2:], stdout, stderr)
	}
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	service, urlFlag, defaultURL := "Companion", "companion-url", defaultCompanionURL
	var endpoint, defaultTokenEnv, role, tags, tokenEnv, turnID string
	switch command {
	case "snapshot get":
		endpoint = "/local/snapshot"
		fs.StringVar(&role, "role", "", "snapshot aspect")
		fs.StringVar(&tags, "task-tags", "", "comma-separated task tags")
	case "snapshot digests":
		endpoint = "/local/snapshot/digests"
	case "trace get":
	case "hub status":
		service, urlFlag, defaultURL = "Hub", "hub-url", "http://127.0.0.1:14100"
		endpoint, defaultTokenEnv = "/v1/nodes", "HUB_CLIENT_TOKEN"
	case "guard status":
		service, urlFlag, defaultURL = "Edge", "edge-url", "http://127.0.0.1:14200"
		endpoint, defaultTokenEnv = "/guard/status", "HUB_CLUSTER_TOKEN"
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown %s subcommand", args[0])
	}
	baseURL := fs.String(urlFlag, defaultURL, "loopback "+service+" HTTP(S) URL")
	if defaultTokenEnv != "" {
		fs.StringVar(&tokenEnv, "token-env", defaultTokenEnv, "environment variable name for Bearer authentication")
	}
	if err := fs.Parse(args[2:]); err != nil {
		printUsage(stderr)
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return fmt.Errorf("invalid flags for %s", command)
	}
	if command == "trace get" {
		turnID = fs.Arg(0)
		if fs.NArg() != 1 || !contracts.IsSafeHandoffIdentifier(turnID) || strings.Contains(turnID, "..") {
			return errors.New("trace get requires one valid turn ID")
		}
		endpoint = "/local/turns/" + turnID + "/trace"
	} else if fs.NArg() != 0 {
		return fmt.Errorf("%s does not accept positional arguments", command)
	}
	query := url.Values{}
	if role != "" {
		if !snapshotRolePattern.MatchString(role) {
			return errors.New("invalid --role")
		}
		query.Set("aspect", role)
	}
	if tags != "" {
		if !validSnapshotFilter(tags, 1024) {
			return errors.New("invalid --task-tags")
		}
		for _, tag := range strings.Split(tags, ",") {
			if strings.TrimSpace(tag) == "" {
				return errors.New("invalid --task-tags")
			}
		}
		query.Set("task_tags", tags)
	}
	if len(query) != 0 {
		endpoint += "?" + query.Encode()
	}

	base, err := parseLoopbackURL(*baseURL, urlFlag)
	if err != nil {
		return err
	}
	var token string
	if defaultTokenEnv != "" {
		if !tokenEnvPattern.MatchString(tokenEnv) {
			return errors.New("--token-env requires an environment variable name")
		}
		token, err = config.ResolveSecret(tokenEnv, false)
		if err != nil {
			return errors.New("could not read Bearer token file configured by --token-env")
		}
	}

	raw, status, err := callLoopback(http.MethodGet, base+endpoint, nil, service+" "+command, token, false, true)
	if err != nil {
		return err
	}
	if !validInspectionResponse(command, turnID, raw) {
		return fmt.Errorf("%s returned unexpected JSON for %s (HTTP %s)", service, command, status)
	}
	if command == "hub status" {
		return writeHubStatus(stdout, base, token, raw)
	}
	_, err = stdout.Write(raw)
	return err
}

func validSnapshotFilter(value string, maxBytes int) bool {
	return len(value) <= maxBytes && utf8.ValidString(value) &&
		strings.TrimSpace(value) == value && !strings.ContainsFunc(value, unicode.IsControl)
}

func validInspectionResponse(command, turnID string, raw []byte) bool {
	if !rejectDuplicateJSONKeys(raw) {
		return false
	}
	switch command {
	case "snapshot get":
		return validInspectionSnapshot(raw)
	case "snapshot digests":
		return validInspectionDigests(raw)
	case "trace get":
		return validInspectionTrace(raw, turnID)
	case "hub status":
		return validInspectionNodes(raw)
	case "guard status":
		var guard contracts.GuardStatus
		return decodeInspectionObject(raw, &guard, "state checked_at", "reason") &&
			validGuardState(guard.State) && !guard.CheckedAt.IsZero()
	}
	return false
}

func rejectDuplicateJSONKeys(raw []byte) bool {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()

	var walk func() bool
	walk = func() bool {
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		switch token {
		case json.Delim('{'):
			seen := make(map[string]bool)
			for decoder.More() {
				token, err := decoder.Token()
				key, ok := token.(string)
				if err != nil || !ok || seen[key] {
					return false
				}
				seen[key] = true
				if !walk() {
					return false
				}
			}
			end, err := decoder.Token()
			return err == nil && end == json.Delim('}')
		case json.Delim('['):
			for decoder.More() {
				if !walk() {
					return false
				}
			}
			end, err := decoder.Token()
			return err == nil && end == json.Delim(']')
		default:
			return true
		}
	}
	if !walk() {
		return false
	}
	_, err := decoder.Token()
	return err == io.EOF
}

// Allow additive fields while rejecting case aliases of known wire keys.
func decodeInspectionObject(raw []byte, dest any, required string, optional ...string) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return false
	}
	keys := strings.Fields(required)
	for _, key := range keys {
		if _, ok := fields[key]; !ok {
			return false
		}
	}
	for _, canonical := range append(keys, optional...) {
		for key := range fields {
			if key != canonical && strings.EqualFold(key, canonical) {
				return false
			}
		}
	}
	return json.Unmarshal(raw, dest) == nil
}

func validInspectionSnapshot(raw []byte) bool {
	var snapshot struct {
		contracts.UserSnapshot
		Version      *int64            `json:"snapshot_version"`
		BaseRevision *int64            `json:"base_revision"`
		Slots        []json.RawMessage `json:"slots"`
	}
	if !decodeInspectionObject(raw, &snapshot, "owner_id ledger_epoch snapshot_version base_revision slots",
		"parent_version", "compiled_by_model", "created_at") ||
		snapshot.OwnerID == "" || snapshot.LedgerEpoch == "" || snapshot.Version == nil ||
		*snapshot.Version < 0 || snapshot.ParentVersion < 0 ||
		snapshot.BaseRevision == nil || *snapshot.BaseRevision < 0 || snapshot.Slots == nil {
		return false
	}
	for _, rawSlot := range snapshot.Slots {
		var slot struct {
			contracts.SnapshotSlot
			Sources []json.RawMessage `json:"sources"`
		}
		if !decodeInspectionObject(rawSlot, &slot, "slot_id key aspect",
			"value_code", "scope", "kind", "tag", "tier", "state", "sensitivity_class",
			"sources", "evidence_count", "last_reinforced_at", "expires_at") ||
			slot.SlotID == "" || slot.Key == "" || slot.Aspect == "" || !validInspectionSources(slot.Sources) {
			return false
		}
	}
	return true
}

func validInspectionSources(sources []json.RawMessage) bool {
	// SQL snapshots can emit null for a slot's empty source list.
	for _, raw := range sources {
		var source contracts.SnapshotSource
		if !decodeInspectionObject(raw, &source, "memory_id server_revision") ||
			source.MemoryID == "" || source.ServerRevision < 1 {
			return false
		}
	}
	return true
}

func validInspectionDigests(raw []byte) bool {
	var result struct {
		Digests []json.RawMessage `json:"digests"`
	}
	if !decodeInspectionObject(raw, &result, "digests") || result.Digests == nil {
		return false
	}
	for _, rawDigest := range result.Digests {
		var digest struct {
			contracts.SnapshotDigest
			From    *int64            `json:"from_version"`
			To      *int64            `json:"to_version"`
			Changes []json.RawMessage `json:"changes"`
		}
		if !decodeInspectionObject(rawDigest, &digest, "digest_id ledger_epoch from_version to_version changes") ||
			digest.DigestID == "" || digest.LedgerEpoch == "" || digest.From == nil || digest.To == nil ||
			*digest.From < 0 || *digest.To < *digest.From || digest.Changes == nil {
			return false
		}
		for _, rawChange := range digest.Changes {
			var change contracts.SnapshotChange
			if !decodeInspectionObject(rawChange, &change, "slot_id change", "source_memory_ids") ||
				change.SlotID == "" || change.Change == "" {
				return false
			}
			for _, id := range change.SourceMemoryIDs {
				if id == "" {
					return false
				}
			}
		}
	}
	return true
}

func validInspectionTrace(raw []byte, turnID string) bool {
	var trace struct {
		contracts.TurnContextTraceResponse
		Version               *int64            `json:"snapshot_version"`
		SuppliedContext       []json.RawMessage `json:"supplied_context"`
		BestEffortAttribution []json.RawMessage `json:"best_effort_attribution"`
	}
	if !decodeInspectionObject(raw, &trace,
		"turn_id request_id ledger_epoch model_route purpose snapshot_version loaded_aspects supplied_context best_effort_attribution") ||
		trace.TurnID != turnID || trace.RequestID == "" || trace.LedgerEpoch == "" || trace.ModelRoute == "" ||
		trace.Purpose == "" || trace.Version == nil || *trace.Version < 0 ||
		trace.SuppliedContext == nil || trace.BestEffortAttribution == nil {
		return false
	}
	// The SQL ledger can emit null when no aspects were loaded.
	for _, aspect := range trace.LoadedAspects {
		if aspect == "" {
			return false
		}
	}
	visible := make(map[string]bool)
	for _, rawEntry := range trace.SuppliedContext {
		var entry struct {
			contracts.TraceMaterial
			Material *json.RawMessage `json:"material"`
		}
		if !decodeInspectionObject(rawEntry, &entry, "material_id kind display", "material") ||
			entry.MaterialID == "" || entry.Kind == "" {
			return false
		}
		switch entry.Display {
		case "[forgotten]", "[superseded]":
			if entry.Material != nil {
				return false
			}
		case "supplied":
			var material struct {
				contracts.TurnMaterial
				Sources []json.RawMessage `json:"sources"`
			}
			if entry.Material == nil ||
				!decodeInspectionObject(*entry.Material, &material, "material_id kind", "ref_id", "sha256", "scope", "aspect", "sources") ||
				material.MaterialID != entry.MaterialID || material.Kind != entry.Kind ||
				!validInspectionSources(material.Sources) {
				return false
			}
			visible[entry.MaterialID] = true
		default:
			return false
		}
	}
	for _, rawAttribution := range trace.BestEffortAttribution {
		var attribution contracts.TurnAttribution
		if !decodeInspectionObject(rawAttribution, &attribution, "passage material_ids") ||
			attribution.Passage == "" || len(attribution.MaterialIDs) == 0 {
			return false
		}
		for _, id := range attribution.MaterialIDs {
			if !visible[id] {
				return false
			}
		}
	}
	return true
}

func validInspectionNodes(raw []byte) bool {
	var result struct {
		Nodes []json.RawMessage `json:"nodes"`
	}
	if !decodeInspectionObject(raw, &result, "nodes") || result.Nodes == nil {
		return false
	}
	for _, rawNode := range result.Nodes {
		var node struct {
			contracts.NodeRecord
			Active *int              `json:"active_inflight"`
			Models []json.RawMessage `json:"models"`
		}
		if !decodeInspectionObject(rawNode, &node, "node_id guard_state max_inflight active_inflight models last_seen_at ttl_seconds",
			"lan_group", "lan_endpoint", "relay_endpoint", "guard_reason") ||
			strings.TrimSpace(node.NodeID) == "" || !validGuardState(node.GuardState) ||
			node.MaxInflight < 1 || node.TTLSeconds < 1 || node.LastSeenAt.IsZero() ||
			node.Active == nil || *node.Active < 0 {
			return false
		}
		// The registry emits null when a node has no advertised models.
		for _, rawModel := range node.Models {
			if !validInspectionNodeModel(rawModel) {
				return false
			}
		}
	}
	return true
}

func validInspectionNodeModel(raw []byte) bool {
	var model struct {
		contracts.ModelInfo
		HotLoaded    *bool           `json:"hot_loaded"`
		Capabilities json.RawMessage `json:"capabilities"`
	}
	if !decodeInspectionObject(raw, &model, "id hot_loaded", "capabilities") ||
		strings.TrimSpace(model.ID) == "" || model.HotLoaded == nil {
		return false
	}
	if model.Capabilities == nil {
		return true
	}
	var capabilities []string
	if json.Unmarshal(model.Capabilities, &capabilities) != nil || capabilities == nil {
		return false
	}
	seen := make(map[string]bool)
	for _, capability := range capabilities {
		if capability == "" || seen[capability] {
			return false
		}
		seen[capability] = true
	}
	return true
}

func validGuardState(state contracts.GuardState) bool {
	switch state {
	case contracts.GuardReady, contracts.GuardBusy, contracts.GuardDraining, contracts.GuardOffline:
		return true
	}
	return false
}

func writeHubStatus(stdout io.Writer, base, token string, nodes []byte) error {
	raw, status, err := callLoopback(http.MethodGet, base+"/v1/models", nil, "Hub /v1/models", token, false, true)
	if err != nil {
		return err
	}
	var models struct {
		Object string            `json:"object"`
		Data   []json.RawMessage `json:"data"`
	}
	invalid := fmt.Errorf("Hub returned unexpected JSON for /v1/models (HTTP %s)", status)
	if !rejectDuplicateJSONKeys(raw) ||
		!decodeInspectionObject(raw, &models, "object data") || models.Object != "list" || models.Data == nil {
		return invalid
	}
	for _, rawModel := range models.Data {
		var model hub.OpenAIModelObject
		if !decodeInspectionObject(rawModel, &model, "id object owned_by") ||
			strings.TrimSpace(model.ID) == "" || model.Object != "model" || model.OwnedBy == "" {
			return invalid
		}
	}

	// Preserve the node envelope and the raw model objects, including additive fields.
	var result, modelEnvelope map[string]json.RawMessage
	if err := json.Unmarshal(nodes, &result); err != nil {
		return err
	}
	if err := json.Unmarshal(raw, &modelEnvelope); err != nil {
		return err
	}
	result["models"] = modelEnvelope["data"]
	return writeJSON(stdout, result)
}
