package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/phillui-37/personal-mesh/internal/logagent"
	"github.com/phillui-37/personal-mesh/pkg/config"
	"github.com/phillui-37/personal-mesh/pkg/logging"
)

func runLogWorker(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("assistantctl log-worker", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", strings.TrimSpace(os.Getenv("LOG_WORKER_CONFIG")), "strict JSON config path for per-device log worker")
	once := fs.Bool("once", false, "run one collect + flush tick and exit with JSON stats")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*configPath) == "" {
		return errors.New("--config (or LOG_WORKER_CONFIG) is required")
	}

	cfg, err := logagent.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	if !cfg.Enabled {
		fmt.Fprintln(stdout, "log-worker is disabled (enabled=false); opt in via config to collect and ship device logs")
		return nil
	}
	token, err := config.ResolveSecret(cfg.AuthTokenEnv, true)
	if err != nil {
		return err
	}
	logger := logging.NewJSONLogger(stderr, slog.LevelInfo, token)
	worker, err := logagent.NewWorker(cfg, token, []string{token}, logger)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *once {
		stats, err := worker.Tick(ctx)
		if err != nil {
			return err
		}
		return writeJSON(stdout, stats)
	}

	logger.Info("per-device log-worker starting",
		slog.String("device_id", cfg.DeviceID),
		slog.Int("sources", len(cfg.Sources)),
		slog.Int("poll_interval_ms", cfg.PollIntervalMS))
	worker.Run(ctx)
	return nil
}
