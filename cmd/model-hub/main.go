package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/pkg/logging"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "model-hub: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("model-hub", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to strict JSON hub config file")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := hub.LoadConfig(*configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	secrets, err := cfg.ResolveSecrets()
	if err != nil {
		return fmt.Errorf("resolve secrets: %w", err)
	}
	level, err := hub.ParseLogLevel(cfg.LogLevel)
	if err != nil {
		return err
	}

	logger := logging.NewJSONLogger(os.Stdout, level, secrets.All()...)
	srv, err := hub.NewServer(cfg, secrets, logger)
	if err != nil {
		return fmt.Errorf("init hub server: %w", err)
	}

	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.TLS.ServerEnabled() {
		tlsCfg, err := cfg.TLS.BuildServerTLSConfig()
		if err != nil {
			return fmt.Errorf("build server TLS config: %w", err)
		}
		httpServer.TLSConfig = tlsCfg
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("model-hub starting", slog.String("listen_addr", cfg.ListenAddr))
		var err error
		if cfg.TLS.ServerEnabled() {
			err = httpServer.ListenAndServeTLS("", "")
		} else {
			err = httpServer.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		logger.Info("model-hub shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdownCtx)
	}
}
