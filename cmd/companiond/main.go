package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/pkg/config"
	"github.com/open-personal-ai/framework/pkg/logging"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "companiond error:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("companiond", flag.ContinueOnError)
	configPath := flags.String(
		"config",
		strings.TrimSpace(os.Getenv("COMPANION_CONFIG")),
		"strict JSON config path",
	)
	adoptLegacy := flags.Bool(
		"adopt-legacy-state",
		false,
		"explicitly bind legacy unscoped memory state files in state_dir to this profile",
	)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *configPath == "" {
		return errors.New("-config (or COMPANION_CONFIG) is required")
	}

	cfg, err := companion.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	token, err := config.ResolveSecret(cfg.AuthTokenEnv, true)
	if err != nil {
		return err
	}
	level, err := loggingLevel(cfg.LogLevel)
	if err != nil {
		return err
	}
	logger := logging.NewJSONLogger(os.Stdout, level, token)
	profile := companion.StateProfile{
		ServerURL: cfg.ServerURL, OwnerID: cfg.OwnerID, DeviceID: cfg.DeviceID,
	}
	var store *companion.LocalStore
	if *adoptLegacy {
		store, err = companion.NewLocalStore(cfg.StateDir)
		if err == nil {
			err = store.AdoptLegacyProfile(profile)
		}
	} else {
		store, err = companion.NewScopedLocalStore(cfg.StateDir, profile)
	}
	if err != nil {
		return err
	}
	client := companion.NewClient(
		cfg.ServerURL,
		token,
		time.Duration(cfg.HTTPTimeoutMS)*time.Millisecond,
	)
	daemon := companion.NewDaemon(cfg, store, client)
	listener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return err
	}

	server := &http.Server{
		Handler:           companion.NewServer(daemon),
		ReadHeaderTimeout: 10 * time.Second,
	}
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	go daemon.Run(ctx)
	go func() {
		if err := server.Serve(listener); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "error", err.Error())
		}
	}()
	<-ctx.Done()

	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return server.Shutdown(shutdown)
}

func loggingLevel(value string) (slog.Level, error) {
	return assistant.ParseLogLevel(value)
}
