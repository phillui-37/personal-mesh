package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"

	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func isSnapshotGovernanceCommand(command string) bool {
	return command == "snapshot decide" || command == "snapshot rollback"
}

func runEpochGovernance(args []string, stdout, stderr io.Writer) error {
	if len(args) == 1 {
		printUsage(stderr)
		return errors.New("epoch subcommand is required")
	}
	if args[1] == "-h" || args[1] == "--help" {
		printUsage(stderr)
		return flag.ErrHelp
	}
	command := args[0] + " " + args[1]
	if command != "epoch review" && command != "epoch discard" && command != "epoch reissue" {
		printUsage(stderr)
		return fmt.Errorf("unknown epoch subcommand")
	}
	return runGovernance(command, args[2:], stdout, stderr)
}

func runGovernance(command string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() { printUsage(stderr) }
	baseURL := fs.String("companion-url", defaultCompanionURL, "loopback Companion HTTP(S) URL")
	var endpoint, decision string
	var parentVersion int64
	var expectedEpoch string
	var body any
	switch command {
	case "snapshot decide":
		var slotID, proposalID, epoch, commandID string
		fs.StringVar(&slotID, "slot", "", "snapshot slot ID")
		fs.StringVar(&proposalID, "proposal", "", "aspect proposal ID")
		fs.StringVar(&decision, "decision", "", "slot or proposal decision")
		fs.Int64Var(&parentVersion, "parent-version", 0, "current snapshot version")
		fs.StringVar(&epoch, "expected-ledger-epoch", "", "expected ledger epoch")
		fs.StringVar(&commandID, "command-id", "", "idempotency command ID")
		if err := parseGovernanceFlags(fs, args, command); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return fmt.Errorf("%s does not accept positional arguments", command)
		}
		if flagPassed(fs, "slot") == flagPassed(fs, "proposal") {
			return errors.New("exactly one of --slot or --proposal is required")
		}
		if !flagPassed(fs, "parent-version") || parentVersion < 0 || parentVersion == math.MaxInt64 {
			return errors.New("--parent-version is required and must be non-negative")
		}
		if err := validateGovernanceWriteFlags(fs, epoch, commandID); err != nil {
			return err
		}
		write := contracts.Write{ExpectedLedgerEpoch: epoch, CommandID: commandID, ParentVersion: parentVersion}
		expectedEpoch = epoch
		if flagPassed(fs, "slot") {
			if !validGovernanceID(slotID) {
				return errors.New("invalid --slot")
			}
			if decision != "adopt" && decision != "reject" && decision != "pin" {
				return errors.New("--decision must be adopt, reject, or pin for --slot")
			}
			endpoint = "/local/snapshot/slots/" + slotID + "/decision"
			body = contracts.SlotDecision{Write: write, SlotID: slotID, Decision: decision}
		} else {
			if !validGovernanceID(proposalID) {
				return errors.New("invalid --proposal")
			}
			if decision != "confirm" && decision != "reject" {
				return errors.New("--decision must be confirm or reject for --proposal")
			}
			endpoint = "/local/snapshot/aspect-proposals/" + proposalID
			body = contracts.AspectDecision{Write: write, ProposalID: proposalID, Decision: decision}
		}
	case "snapshot rollback":
		var targetVersion int64
		var epoch, commandID string
		fs.Int64Var(&targetVersion, "target-version", 0, "snapshot version to restore")
		fs.Int64Var(&parentVersion, "parent-version", 0, "current snapshot version")
		fs.StringVar(&epoch, "expected-ledger-epoch", "", "expected ledger epoch")
		fs.StringVar(&commandID, "command-id", "", "idempotency command ID")
		if err := parseGovernanceFlags(fs, args, command); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return fmt.Errorf("%s does not accept positional arguments", command)
		}
		if !flagPassed(fs, "target-version") || targetVersion < 0 {
			return errors.New("--target-version is required and must be non-negative")
		}
		if !flagPassed(fs, "parent-version") || parentVersion < 1 || parentVersion == math.MaxInt64 || targetVersion >= parentVersion {
			return errors.New("--parent-version is required, must be positive, and exceed --target-version")
		}
		if err := validateGovernanceWriteFlags(fs, epoch, commandID); err != nil {
			return err
		}
		endpoint = "/local/snapshot/rollback"
		body = contracts.RollbackRequest{Write: contracts.Write{ExpectedLedgerEpoch: epoch, CommandID: commandID, ParentVersion: parentVersion}, TargetVersion: targetVersion}
		expectedEpoch = epoch
	case "epoch review", "epoch discard", "epoch reissue":
		var baseRevision int64
		if command != "epoch discard" {
			fs.Int64Var(&baseRevision, "base-revision", 0, "current memory revision")
		}
		if command == "epoch review" {
			fs.StringVar(&decision, "decision", "", "discard or reissue")
		} else {
			decision = strings.TrimPrefix(command, "epoch ")
		}
		if err := parseGovernanceFlags(fs, args, command); err != nil {
			return err
		}
		if fs.NArg() != 1 || !validGovernanceID(fs.Arg(0)) {
			return fmt.Errorf("%s requires one valid mutation ID", command)
		}
		if decision != "discard" && decision != "reissue" {
			return errors.New("--decision must be discard or reissue")
		}
		if baseRevision < 0 {
			return errors.New("--base-revision must be non-negative")
		}
		if decision == "discard" && flagPassed(fs, "base-revision") {
			return errors.New("--base-revision is not allowed with discard")
		}
		endpoint = "/local/mutations/" + fs.Arg(0) + "/epoch-review"
		body = companion.EpochReviewRequest{Decision: decision, BaseRevision: baseRevision}
	default:
		return fmt.Errorf("unknown governance command %q", command)
	}

	base, err := parseLoopbackURL(*baseURL, "companion-url")
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return err
	}
	raw, status, err := callLoopback(http.MethodPost, base+endpoint, encoded, "Companion "+command, "", false, true)
	if err != nil {
		return err
	}
	if status != "200 OK" {
		return fmt.Errorf("Companion %s returned HTTP %s", command, status)
	}
	if !validGovernanceResponse(command, decision, raw) {
		return fmt.Errorf("Companion returned unexpected JSON for %s (HTTP %s)", command, status)
	}
	if isSnapshotGovernanceCommand(command) {
		var snapshot struct {
			ParentVersion   *int64 `json:"parent_version"`
			SnapshotVersion *int64 `json:"snapshot_version"`
			LedgerEpoch     string `json:"ledger_epoch"`
		}
		if !decodeInspectionObject(raw, &snapshot, "parent_version snapshot_version ledger_epoch") ||
			snapshot.ParentVersion == nil || *snapshot.ParentVersion != parentVersion ||
			snapshot.SnapshotVersion == nil || *snapshot.SnapshotVersion != parentVersion+1 ||
			expectedEpoch != "" && snapshot.LedgerEpoch != expectedEpoch {
			return fmt.Errorf("Companion returned unexpected JSON for %s (HTTP %s)", command, status)
		}
	}
	_, err = stdout.Write(raw)
	return err
}

func parseGovernanceFlags(fs *flag.FlagSet, args []string, command string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return fmt.Errorf("invalid flags for %s", command)
	}
	return nil
}

func flagPassed(fs *flag.FlagSet, name string) bool {
	passed := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			passed = true
		}
	})
	return passed
}

func validGovernanceID(id string) bool {
	return contracts.IsSafeHandoffIdentifier(id) && !strings.Contains(id, "..")
}

func validateGovernanceWriteFlags(fs *flag.FlagSet, epoch, commandID string) error {
	if flagPassed(fs, "expected-ledger-epoch") && (epoch == "" || !validSnapshotFilter(epoch, 256)) {
		return errors.New("invalid --expected-ledger-epoch")
	}
	if flagPassed(fs, "command-id") && !validGovernanceID(commandID) {
		return errors.New("invalid --command-id")
	}
	return nil
}

func validGovernanceResponse(command, decision string, raw []byte) bool {
	if !rejectDuplicateJSONKeys(raw) {
		return false
	}
	if command == "snapshot decide" || command == "snapshot rollback" {
		return validInspectionSnapshot(raw)
	}
	var response companion.EpochReviewResponse
	if !decodeInspectionObject(raw, &response, "state client_mutation_id") || strings.TrimSpace(response.ClientMutationID) == "" {
		return false
	}
	return decision == "discard" && response.State == "discarded" ||
		decision == "reissue" && response.State == "pending_sync"
}
