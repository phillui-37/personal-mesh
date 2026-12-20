package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/internal/dreaming"
	"github.com/phillui-37/personal-mesh/internal/memory"
	"github.com/phillui-37/personal-mesh/pkg/config"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"github.com/phillui-37/personal-mesh/pkg/logging"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func defaultDataDir() string {
	if v := strings.TrimSpace(os.Getenv("ASSISTANT_MEMORY_DIR")); v != "" {
		return v
	}
	return "./memory-data"
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}

	// Support optional top-level --data-dir before subcommand as well as on subcommands.
	globalDataDir := defaultDataDir()
	i := 0
	for i < len(args) && strings.HasPrefix(args[i], "-") {
		if args[i] == "-h" || args[i] == "--help" {
			printUsage(stdout)
			return 0
		}
		if args[i] == "--data-dir" && i+1 < len(args) {
			globalDataDir = args[i+1]
			i += 2
			continue
		}
		if strings.HasPrefix(args[i], "--data-dir=") {
			globalDataDir = strings.TrimPrefix(args[i], "--data-dir=")
			i++
			continue
		}
		fmt.Fprintf(stderr, "unknown global flag: %s\n", args[i])
		printUsage(stderr)
		return 2
	}
	args = args[i:]
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}

	var err error
	switch args[0] {
	case "memory":
		err = runMemory(args[1:], globalDataDir, stdout, stderr)
	case "dream":
		err = runDream(args[1:], globalDataDir, stdout, stderr)
	case "config":
		err = runConfig(args[1:], stdout, stderr)
	case "handoff", "routine":
		err = runCompanion(args, stdout, stderr)
	case "snapshot", "trace", "hub", "guard":
		err = runInspection(args, stdout, stderr)
	case "epoch":
		err = runEpochGovernance(args, stdout, stderr)
	case "log-worker":
		err = runLogWorker(args[1:], stdout, stderr)
	case "help", "-h", "--help":
		printUsage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		printUsage(stderr)
		return 2
	}

	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	return 0
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `Usage: assistantctl [--data-dir DIR] <command> <subcommand> [flags]

Commands:
  memory list        [--scope S] [--kind K] [--status S] [--keyword Q] [--json]
  memory add         --kind K --scope S --statement TEXT [--evidence a,b] [--source SRC] [--valid-until RFC3339]
  memory sync        [--json]
  memory materialize [--max-index-lines 200]
  dream run          [--force] [--signals-file PATH] [--hub-url URL] [--model pool/local-strong] [--min-interval 24h] [--min-signals 5] [--max-index-lines 200] [--run-id ID] [--json]
  dream rollback     --run-id ID [--max-index-lines 200]
  config validate    --file PATH [--kind assistant|hub|edge|companion|log-worker]
  handoff submit     [--companion-url URL] --file PATH
  handoff list       [--companion-url URL]
  handoff get        [--companion-url URL] ID
  routine create     [--companion-url URL] --file PATH
  routine list       [--companion-url URL]
  snapshot get       [--companion-url URL] [--role ROLE] [--task-tags TAGS]
  snapshot digests   [--companion-url URL]
  snapshot decide    [--companion-url URL] (--slot ID | --proposal ID) --decision DECISION --parent-version N [--expected-ledger-epoch EPOCH] [--command-id ID]
  snapshot rollback  [--companion-url URL] --target-version N --parent-version N [--expected-ledger-epoch EPOCH] [--command-id ID]
  epoch review       [--companion-url URL] --decision discard|reissue [--base-revision N] MUTATION-ID
  epoch discard      [--companion-url URL] MUTATION-ID
  epoch reissue      [--companion-url URL] [--base-revision N] MUTATION-ID
  trace get          [--companion-url URL] TURN-ID
  hub status         [--hub-url URL] [--token-env ENV]
  guard status       [--edge-url URL] [--token-env ENV]
  log-worker         --config PATH [--once]`)
}

func runMemory(args []string, defaultDir string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("memory subcommand required: list | add | sync | materialize")
	}
	ctx := context.Background()

	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("memory list", flag.ContinueOnError)
		fs.SetOutput(stderr)
		dataDir := fs.String("data-dir", defaultDir, "memory workspace directory")
		scope := fs.String("scope", "", "filter by scope")
		kind := fs.String("kind", "", "filter by kind (preference|fact|project|lesson)")
		status := fs.String("status", "", "filter by status (active|superseded|retracted)")
		keyword := fs.String("keyword", "", "filter by keyword")
		includeExpired := fs.Bool("include-expired", false, "include expired active entries")
		asJSON := fs.Bool("json", false, "output JSON")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}

		store, err := memory.NewHybridStore(*dataDir)
		if err != nil {
			return err
		}
		entries, err := store.Query(ctx, memory.QueryFilter{
			Scope:          *scope,
			Kind:           contracts.MemoryKind(*kind),
			Status:         contracts.MemoryStatus(*status),
			Keyword:        *keyword,
			IncludeExpired: *includeExpired,
		})
		if err != nil {
			return err
		}
		if *asJSON {
			return writeJSON(stdout, entries)
		}
		if len(entries) == 0 {
			fmt.Fprintln(stdout, "(no memory entries)")
			return nil
		}
		for _, e := range entries {
			fmt.Fprintf(stdout, "%s\t[%s/%s]\tstatus=%s\tsource=%s\trev=%d\t%s\n",
				e.ID, e.Scope, e.Kind, e.Status, e.Source, e.Revision, e.Statement)
		}
		return nil

	case "add":
		fs := flag.NewFlagSet("memory add", flag.ContinueOnError)
		fs.SetOutput(stderr)
		dataDir := fs.String("data-dir", defaultDir, "memory workspace directory")
		id := fs.String("id", "", "optional explicit entry ID")
		kind := fs.String("kind", "", "memory kind (preference|fact|project|lesson)")
		scope := fs.String("scope", "", "memory scope")
		statement := fs.String("statement", "", "memory statement")
		evidence := fs.String("evidence", "", "comma-separated evidence refs")
		source := fs.String("source", string(contracts.MemorySourceHumanEdit), "memory source (human_edit|assistant_inferred|dream_consolidated)")
		validUntilStr := fs.String("valid-until", "", "optional RFC3339 expiry timestamp")
		materialize := fs.Bool("materialize", true, "re-materialize Markdown workspace after add")
		maxIndexLines := fs.Int("max-index-lines", memory.DefaultMaxIndexLines, "max INDEX.md lines")
		asJSON := fs.Bool("json", false, "output JSON")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}

		var validUntil *time.Time
		if strings.TrimSpace(*validUntilStr) != "" {
			t, err := time.Parse(time.RFC3339, strings.TrimSpace(*validUntilStr))
			if err != nil {
				return fmt.Errorf("parse --valid-until: %w", err)
			}
			utc := t.UTC()
			validUntil = &utc
		}
		var refs []string
		if strings.TrimSpace(*evidence) != "" {
			for _, part := range strings.Split(*evidence, ",") {
				if p := strings.TrimSpace(part); p != "" {
					refs = append(refs, p)
				}
			}
		}

		store, err := memory.NewHybridStore(*dataDir)
		if err != nil {
			return err
		}
		entry, err := store.Upsert(ctx, contracts.MemoryEntry{
			ID:           *id,
			Kind:         contracts.MemoryKind(*kind),
			Scope:        *scope,
			Statement:    *statement,
			EvidenceRefs: refs,
			Source:       contracts.MemorySource(*source),
			Status:       contracts.MemoryActive,
			ValidUntil:   validUntil,
		})
		if err != nil {
			return err
		}
		if *materialize {
			if err := store.Materialize(ctx, *maxIndexLines); err != nil {
				return err
			}
		}
		if *asJSON {
			return writeJSON(stdout, entry)
		}
		fmt.Fprintf(stdout, "added %s (%s/%s rev=%d source=%s)\n", entry.ID, entry.Scope, entry.Kind, entry.Revision, entry.Source)
		return nil

	case "sync":
		fs := flag.NewFlagSet("memory sync", flag.ContinueOnError)
		fs.SetOutput(stderr)
		dataDir := fs.String("data-dir", defaultDir, "memory workspace directory")
		materialize := fs.Bool("materialize", true, "re-materialize Markdown after importing human edits")
		maxIndexLines := fs.Int("max-index-lines", memory.DefaultMaxIndexLines, "max INDEX.md lines")
		asJSON := fs.Bool("json", false, "output JSON")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}

		store, err := memory.NewHybridStore(*dataDir)
		if err != nil {
			return err
		}
		res, err := store.SyncFromMarkdown(ctx)
		if err != nil {
			return err
		}
		if *materialize && (len(res.UpdatedIDs) > 0 || len(res.AddedIDs) > 0) {
			if err := store.Materialize(ctx, *maxIndexLines); err != nil {
				return err
			}
		}
		if *asJSON {
			return writeJSON(stdout, res)
		}
		fmt.Fprintf(stdout, "synced markdown: updated=%d added=%d unchanged=%d\n",
			len(res.UpdatedIDs), len(res.AddedIDs), res.UnchangedCount)
		return nil

	case "materialize":
		fs := flag.NewFlagSet("memory materialize", flag.ContinueOnError)
		fs.SetOutput(stderr)
		dataDir := fs.String("data-dir", defaultDir, "memory workspace directory")
		maxIndexLines := fs.Int("max-index-lines", memory.DefaultMaxIndexLines, "max INDEX.md lines")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}

		store, err := memory.NewHybridStore(*dataDir)
		if err != nil {
			return err
		}
		if err := store.Materialize(ctx, *maxIndexLines); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "materialized workspace at %s (max_index_lines=%d)\n", store.IndexPath(), *maxIndexLines)
		return nil

	default:
		return fmt.Errorf("unknown memory subcommand %q (expected list|add|sync|materialize)", args[0])
	}
}

func runDream(args []string, defaultDir string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("dream subcommand required: run | rollback")
	}
	ctx := context.Background()

	switch args[0] {
	case "run":
		fs := flag.NewFlagSet("dream run", flag.ContinueOnError)
		fs.SetOutput(stderr)
		dataDir := fs.String("data-dir", defaultDir, "memory workspace directory")
		force := fs.Bool("force", false, "bypass min-interval and min-signals gating thresholds")
		signalsFile := fs.String("signals-file", "", "optional JSON file of read-only episodic signals")
		hubURL := fs.String("hub-url", "", "optional Model Hub base URL (uses deterministic rule consolidator if empty)")
		model := fs.String("model", dreaming.DefaultDreamModel, "model identifier when --hub-url is set")
		minInterval := fs.Duration("min-interval", dreaming.DefaultMinInterval, "minimum interval between dream runs")
		minSignals := fs.Int("min-signals", dreaming.DefaultMinSignals, "minimum new signals to trigger dreaming")
		maxIndexLines := fs.Int("max-index-lines", memory.DefaultMaxIndexLines, "max INDEX.md lines")
		runID := fs.String("run-id", "", "optional explicit dream run ID")
		asJSON := fs.Bool("json", false, "output JSON")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}

		store, err := memory.NewHybridStore(*dataDir)
		if err != nil {
			return err
		}

		events, err := loadEpisodicSignals(*dataDir, *signalsFile)
		if err != nil {
			return err
		}
		episodic := dreaming.NewStaticEpisodicSource(events...)

		var consolidator dreaming.Consolidator
		var secrets []string
		if strings.TrimSpace(*hubURL) != "" {
			// File-first secret injection: never accept tokens via CLI flags.
			apiKey, err := config.ResolveSecret("HUB_TOKEN", false)
			if err != nil {
				return err
			}
			if apiKey != "" {
				secrets = append(secrets, apiKey)
			}
			consolidator, err = dreaming.NewHTTPConsolidator(dreaming.HTTPConsolidatorConfig{
				BaseURL: *hubURL,
				Model:   *model,
				APIKey:  apiKey,
			})
			if err != nil {
				return err
			}
		} else {
			consolidator = dreaming.NewRuleConsolidator()
		}

		logger := logging.NewJSONLogger(io.Discard, slog.LevelInfo, secrets...)
		// The offline input has its own cursor, independent of daemon signal history.
		engine, err := dreaming.NewEngine(store, episodic, consolidator, dreaming.EngineConfig{
			MinInterval:     *minInterval,
			MinSignals:      *minSignals,
			MaxIndexLines:   *maxIndexLines,
			WatermarkSource: "assistantctl",
			Logger:          logger,
		})
		if err != nil {
			return err
		}

		res, err := engine.Run(ctx, dreaming.RunOptions{
			Force:      *force,
			DreamRunID: *runID,
		})
		if err != nil {
			return err
		}
		if *asJSON {
			return writeJSON(stdout, res)
		}
		fmt.Fprintf(stdout, "dream run %s: status=%s scanned=%d updated=%d pruned=%d proposals=%d\n",
			res.Run.ID, res.Run.Status, res.Run.SignalsScanned, res.Run.EntriesUpdated, res.Run.EntriesPruned, res.Run.ProposalsCount)
		return nil

	case "rollback":
		fs := flag.NewFlagSet("dream rollback", flag.ContinueOnError)
		fs.SetOutput(stderr)
		dataDir := fs.String("data-dir", defaultDir, "memory workspace directory")
		runID := fs.String("run-id", "", "dream run ID to roll back")
		maxIndexLines := fs.Int("max-index-lines", memory.DefaultMaxIndexLines, "max INDEX.md lines")
		asJSON := fs.Bool("json", false, "output JSON")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		targetRunID := strings.TrimSpace(*runID)
		if targetRunID == "" && fs.NArg() > 0 {
			targetRunID = strings.TrimSpace(fs.Arg(0))
		}
		if targetRunID == "" {
			return errors.New("--run-id is required for dream rollback")
		}

		store, err := memory.NewHybridStore(*dataDir)
		if err != nil {
			return err
		}
		engine, err := dreaming.NewEngine(store, dreaming.NewStaticEpisodicSource(), dreaming.NewRuleConsolidator(), dreaming.EngineConfig{
			MaxIndexLines: *maxIndexLines,
		})
		if err != nil {
			return err
		}
		snap, err := engine.Rollback(ctx, targetRunID)
		if err != nil {
			return err
		}
		if *asJSON {
			return writeJSON(stdout, snap)
		}
		fmt.Fprintf(stdout, "rolled back dream run %s: restored %d entries\n", targetRunID, len(snap.Entries))
		return nil

	default:
		return fmt.Errorf("unknown dream subcommand %q (expected run|rollback)", args[0])
	}
}

func runConfig(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("config subcommand required: validate")
	}
	switch args[0] {
	case "validate":
		fs := flag.NewFlagSet("config validate", flag.ContinueOnError)
		fs.SetOutput(stderr)
		filePath := fs.String("file", "", "path to JSON config file")
		kind := fs.String("kind", "assistant", "config schema kind (assistant|hub|edge|companion)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if strings.TrimSpace(*filePath) == "" {
			return errors.New("--file is required")
		}
		if err := validateConfigFile(*filePath, *kind); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "config valid (%s): %s\n", *kind, *filePath)
		return nil

	default:
		return fmt.Errorf("unknown config subcommand %q (expected validate)", args[0])
	}
}

func loadEpisodicSignals(dataDir, signalsFile string) ([]dreaming.EpisodicEvent, error) {
	path := strings.TrimSpace(signalsFile)
	if path == "" {
		candidate := filepath.Join(dataDir, "episodic.json")
		if _, err := os.Stat(candidate); err != nil {
			return nil, nil
		}
		path = candidate
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read signals file %q: %w", path, err)
	}
	var events []dreaming.EpisodicEvent
	if err := json.Unmarshal(raw, &events); err != nil {
		return nil, fmt.Errorf("decode signals file %q: %w", path, err)
	}
	return events, nil
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
