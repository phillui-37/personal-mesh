package assistant

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

var (
	routineSchedulePattern = regexp.MustCompile(`^daily ([01][0-9]|2[0-3]):([0-5][0-9])$`)
	handoffIDPattern = regexp.MustCompile(`^h_[0-9a-f]{32}$`)
	routineIDPattern = regexp.MustCompile(`^r_[0-9a-f]{32}$`)
)

func DueSlots(def contracts.RoutineDefinition, after, through time.Time) ([]time.Time, error) {
	match := routineSchedulePattern.FindStringSubmatch(def.Schedule)
	if match == nil {
		return nil, fmt.Errorf("%w: schedule must be daily HH:MM", ErrInvalidContract)
	}
	location, err := routineLocation(def.Timezone)
	if err != nil {
		return nil, err
	}
	if !after.Before(through) {
		return []time.Time{}, nil
	}
	slots := make([]time.Time, 0)
	hour, minute := atoi2(match[1]), atoi2(match[2])
	startLocal := after.In(location)
	endLocal := through.In(location)
	startUTC := time.Date(startLocal.Year(), startLocal.Month(), startLocal.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -1)
	endUTC := time.Date(endLocal.Year(), endLocal.Month(), endLocal.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, 1)
	for dayUTC := startUTC; !dayUTC.After(endUTC); dayUTC = dayUTC.AddDate(0, 0, 1) {
		y, m, d := dayUTC.Date()
		canonical, ok := canonicalLocalInstant(location, y, m, d, hour, minute)
		if !ok {
			continue
		}
		if canonical.After(after.UTC()) && !canonical.After(through.UTC()) {
			slots = append(slots, canonical.UTC())
		}
	}
	return slots, nil
}

func canonicalLocalInstant(location *time.Location, year int, month time.Month, day, hour, minute int) (time.Time, bool) {
	candidate := time.Date(year, month, day, hour, minute, 0, 0, location)
	start := candidate.Add(-2 * time.Hour)
	end := candidate.Add(2 * time.Hour)
	for instant := start; !instant.After(end); instant = instant.Add(time.Minute) {
		local := instant.In(location)
		if local.Year() == year && local.Month() == month && local.Day() == day &&
			local.Hour() == hour && local.Minute() == minute && local.Second() == 0 {
			return instant, true
		}
	}
	return time.Time{}, false
}

func atoi2(s string) int { return int(s[0]-'0')*10 + int(s[1]-'0') }

func routineLocation(name string) (*time.Location, error) {
	if name == "" || name == "Local" || strings.HasPrefix(name, "/") ||
		strings.HasPrefix(name, `\`) || (len(name) >= 3 && name[1] == ':' &&
			((name[0] >= 'A' && name[0] <= 'Z') || (name[0] >= 'a' && name[0] <= 'z'))) {
		return nil, fmt.Errorf("%w: timezone must be UTC or a named IANA location", ErrInvalidContract)
	}
	if name == "UTC" {
		return time.UTC, nil
	}
	if len(name) == 6 && (name[0] == '+' || name[0] == '-') && name[3] == ':' {
		return nil, fmt.Errorf("%w: numeric timezone offsets are not accepted", ErrInvalidContract)
	}
	location, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid timezone", ErrInvalidContract)
	}
	return location, nil
}

func ValidateRoutineDefinition(def contracts.RoutineDefinition) error {
	if _, err := routineLocation(def.Timezone); err != nil {
		return err
	}
	if !routineSchedulePattern.MatchString(def.Schedule) || def.DeadlineSeconds < 1 || def.DeadlineSeconds > 604800 {
		return ErrInvalidContract
	}
	switch def.OverlapPolicy {
	case "skip", "queue", "cancel_previous":
	default:
		return ErrInvalidContract
	}
	switch def.MissedRunPolicy {
	case "skip", "run_once", "catch_up":
	default:
		return ErrInvalidContract
	}
	switch def.WorkerUnavailablePolicy {
	case "defer", "fail":
		if def.PermittedFallback != nil {
			return ErrInvalidContract
		}
	case "fallback":
		if def.PermittedFallback == nil || !contracts.IsSafeHandoffIdentifier(*def.PermittedFallback) {
			return ErrInvalidContract
		}
	default:
		return ErrInvalidContract
	}
	return ValidateHandoffTemplate(def.HandoffTemplate)
}

func ValidateHandoffTemplate(template contracts.HandoffTemplate) error {
	if template.ContractVersion != "1" || !contracts.IsSafeHandoffIdentifier(template.DaguDAG) ||
		len(template.AllowedTools) > 64 || len(template.AllowedDestinations) > 64 ||
		len(template.AcceptanceChecks) == 0 || len(template.AcceptanceChecks) > 64 ||
		!uniqueIdentifiers(template.AllowedTools) || !uniqueIdentifiers(template.AllowedDestinations) ||
		!uniqueIdentifiers(template.AcceptanceChecks) {
		return ErrInvalidContract
	}
	return nil
}

func ValidateHandoffOffer(offer contracts.HandoffOffer) error {
	if err := ValidateHandoffTemplate(offer.HandoffTemplate); err != nil {
		return err
	}
	if !contracts.IsSafeHandoffIdentifier(offer.ClientRequestID) ||
		(offer.TaskID == "" && offer.PromiseID == "") ||
		(offer.TaskID != "" && !contracts.IsSafeHandoffIdentifier(offer.TaskID)) ||
		(offer.PromiseID != "" && !contracts.IsSafeHandoffIdentifier(offer.PromiseID)) ||
		len(offer.InputRefs) > 64 || len(offer.SuppliedMemoryRevisions) > 64 ||
		offer.Deadline.IsZero() || offer.Deadline.Nanosecond() != 0 {
		return ErrInvalidContract
	}
	if err := validateArtifactRefs(offer.InputRefs); err != nil {
		return err
	}
	seen := make(map[string]bool, len(offer.SuppliedMemoryRevisions))
	for _, source := range offer.SuppliedMemoryRevisions {
		if source.MemoryID == "" || source.ServerRevision <= 0 || seen[source.MemoryID] {
			return ErrInvalidContract
		}
		seen[source.MemoryID] = true
	}
	return nil
}

func validateArtifactRefs(refs []contracts.ArtifactHashRef) error {
	if len(refs) > 64 {
		return ErrInvalidContract
	}
	seen := map[string]bool{}
	for _, ref := range refs {
		if ref.URI == "" || len(ref.URI) > 2048 || !validSHA256(ref.SHA256) ||
			len(ref.MediaType) > 0 && strings.TrimSpace(ref.MediaType) == "" ||
			(ref.MediaType != "" && strings.TrimSpace(ref.MediaType) == "") ||
			ref.SizeBytes < 0 || seen[ref.URI] {
			return ErrInvalidContract
		}
		seen[ref.URI] = true
	}
	return nil
}

func validSHA256(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, char := range value {
		if !(char >= '0' && char <= '9') && !(char >= 'a' && char <= 'f') {
			return false
		}
	}
	return true
}

func uniqueIdentifiers(values []string) bool {
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		if !contracts.IsSafeHandoffIdentifier(value) || seen[value] {
			return false
		}
		seen[value] = true
	}
	return true
}

func CanonicalOfferHash(offer contracts.HandoffOffer) (string, error) {
	if err := ValidateHandoffOffer(offer); err != nil {
		return "", err
	}
	return contracts.CanonicalOfferHash(offer)
}

func sorted(values []string) []string {
	out := append([]string{}, values...)
	sort.Strings(out)
	return out
}
