package assistant

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"regexp"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

var (
	ErrSnapshotUnavailable = errors.New("assistant: snapshot unavailable")
	ErrSnapshotVersionMismatch = errors.New("assistant: snapshot version mismatch")
	ErrSnapshotNotFound = errors.New("assistant: snapshot not found")
	ErrSnapshotInvalid = errors.New("assistant: invalid snapshot request")
	ErrManifestConflict = errors.New("assistant: manifest conflict")
)

type SnapshotStore interface {
	ReadSnapshot(context.Context, contracts.SnapshotQuery) (contracts.UserSnapshot, error)
	Compile(context.Context, contracts.CompileRequest) (contracts.UserSnapshot, error)
	ListProposals(context.Context, contracts.Identity) (contracts.ProposalList, error)
	DecideAspect(context.Context, contracts.AspectDecision) (contracts.UserSnapshot, error)
	DecideSlot(context.Context, contracts.SlotDecision) (contracts.UserSnapshot, error)
	Rollback(context.Context, contracts.RollbackRequest) (contracts.UserSnapshot, error)
	ListDigests(context.Context, contracts.DigestQuery) (contracts.DigestList, error)
	RecordManifest(context.Context, contracts.TurnContextManifest) (contracts.TurnContextManifest, error)
	Trace(context.Context, contracts.TurnTraceQuery) (contracts.TurnContextTraceResponse, error)
}

func NormalizeTaskTags(raw []string) []string {
	var tags []string
	seen := make(map[string]bool)
	for _, value := range raw {
		for _, part := range strings.Split(value, ",") {
			tag := strings.ToLower(strings.TrimSpace(part))
			if tag != "" && !seen[tag] {
				tags = append(tags, tag)
				seen[tag] = true
			}
		}
	}
	return tags
}

func ResolveSnapshotAspect(registered map[contracts.AspectID]bool, explicit contracts.AspectID, taskTags []string) (contracts.AspectID, error) {
	if explicit != "" {
		if !registered[explicit] {
			return "", ErrSnapshotNotFound
		}
		return explicit, nil
	}
	selected := contracts.AspectCore
	for _, tag := range NormalizeTaskTags(taskTags) {
		id := contracts.AspectID(strings.ReplaceAll(strings.ReplaceAll(tag, "-", "_"), " ", "_"))
		if id == contracts.AspectCore || !registered[id] {
			continue
		}
		if selected != contracts.AspectCore && selected != id {
			return contracts.AspectCore, nil
		}
		selected = id
	}
	return selected, nil
}

func SelectAspects(registered []contracts.AspectID, scores []contracts.AspectCandidateScore) []contracts.AspectID {
	allowed := map[contracts.AspectID]bool{}
	for _, id := range registered { allowed[id] = true }
	candidates := make([]contracts.AspectCandidateScore, 0, len(scores))
	for _, score := range scores {
		if score.Aspect != contracts.AspectCore {
			candidates = append(candidates, score)
		}
	}
	if _, hasCore := allowed[contracts.AspectCore]; !hasCore {
		return []contracts.AspectID{contracts.AspectCore}
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].Confidence > candidates[j].Confidence
	})
	if len(candidates) > 0 && allowed[candidates[0].Aspect] && candidates[0].Confidence >= .80 &&
		(len(candidates) == 1 || candidates[0].Confidence-candidates[1].Confidence >= .20-1e-9) {
		return []contracts.AspectID{contracts.AspectCore, candidates[0].Aspect}
	}
	return []contracts.AspectID{contracts.AspectCore}
}

type preferenceDefinition struct { tier contracts.RiskTier; values map[string]bool }
var preferenceRegistry = map[string]preferenceDefinition{
	"layout": {contracts.Tier1, map[string]bool{"compact":true,"expanded":true}},
	"review_mode": {contracts.Tier2, map[string]bool{"strict":true,"rapid":true}},
	"external_send": {contracts.Tier3, map[string]bool{"ask":true,"allow":true}},
}
func validPreference(key,value string,tier contracts.RiskTier) bool {
	def, ok := preferenceRegistry[key]
	if !ok || !def.values[value] { return false }
	rank:=map[contracts.RiskTier]int{contracts.Tier1:1,contracts.Tier2:2,contracts.Tier3:3}
	return rank[tier] >= rank[def.tier]
}
var aspectSlug = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

func validAspect(a contracts.AspectID) bool {
	return aspectSlug.MatchString(string(a))
}
func snapshotIdentity(id contracts.Identity) error {
	if strings.TrimSpace(id.OwnerID)=="" || strings.TrimSpace(id.DeviceID)=="" { return fmt.Errorf("%w: owner and device are required",ErrSnapshotInvalid) }
	return nil
}
func uniqueSources(in []contracts.SnapshotSource) []contracts.SnapshotSource {
	seen:=map[contracts.SnapshotSource]bool{}; out:=make([]contracts.SnapshotSource,0,len(in))
	for _,v:=range in { if !seen[v] {seen[v]=true;out=append(out,v)} }
	sort.Slice(out,func(i,j int)bool{if out[i].MemoryID==out[j].MemoryID{return out[i].ServerRevision<out[j].ServerRevision};return out[i].MemoryID<out[j].MemoryID})
	return out
}
func isLiveAt(exp *time.Time, now time.Time) bool { return exp==nil || now.Before(*exp) }
