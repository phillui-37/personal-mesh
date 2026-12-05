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
	"strings"
	"syscall"
	"time"

	"github.com/open-personal-ai/framework/internal/edge"
	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/pkg/logging"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "model-edge: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("model-edge", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to strict JSON edge config file")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := edge.LoadConfig(*configPath)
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
	node, err := edge.NewNode(cfg, secrets, logger)
	if err != nil {
		return fmt.Errorf("init edge node: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	node.StartSyncLoop(ctx)

	routerServer := &http.Server{
		Addr:              cfg.EffectiveRouterAddr(),
		Handler:           node.RouterHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	var ingressServer *http.Server
	if strings.TrimSpace(cfg.IngressListenAddr) != "" {
		ingressServer = &http.Server{
			Addr:              cfg.IngressListenAddr,
			Handler:           node.IngressHandler(),
			ReadHeaderTimeout: 10 * time.Second,
		}
	}

	if ingressServer != nil && cfg.IngressTLS.ServerEnabled() {
		tlsCfg, err := cfg.IngressTLS.BuildServerTLSConfig()
		if err != nil {
			return fmt.Errorf("build ingress TLS config: %w", err)
		}
		ingressServer.TLSConfig = tlsCfg
	}

	errCh := make(chan error, 2)
	go func() {
		logger.Info("model-edge router starting", slog.String("listen_addr", routerServer.Addr), slog.String("node_id", cfg.NodeID))
		if err := routerServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("router server: %w", err)
		}
	}()
	if ingressServer != nil {
		go func() {
			logger.Info("model-edge ingress guard shim starting", slog.String("listen_addr", ingressServer.Addr), slog.String("node_id", cfg.NodeID))
			var err error
			if cfg.IngressTLS.ServerEnabled() {
				err = ingressServer.ListenAndServeTLS("", "")
			} else {
				err = ingressServer.ListenAndServe()
			}
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- fmt.Errorf("ingress server: %w", err)
			}
		}()
	}

	select {
	case err := <-errCh:
		stop()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = routerServer.Shutdown(shutdownCtx)
		if ingressServer != nil {
			_ = ingressServer.Shutdown(shutdownCtx)
		}
		return err
	case <-ctx.Done():
		logger.Info("model-edge shutting down", slog.String("node_id", cfg.NodeID))
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var errs []error
		if err := routerServer.Shutdown(shutdownCtx); err != nil {
			errs = append(errs, err)
		}
		if ingressServer != nil {
			if err := ingressServer.Shutdown(shutdownCtx); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
}
