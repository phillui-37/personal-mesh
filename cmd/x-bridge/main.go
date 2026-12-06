package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/phillui-37/personal-mesh/internal/xbridge"
)

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

func main() {
	listenAddr := flag.String("listen", envOr("X_BRIDGE_LISTEN", xbridge.DefaultListenAddr), "loopback listen address (e.g. 127.0.0.1:19830)")
	opencliBin := flag.String("opencli", envOr("OPENCLI_BIN", ""), "path to opencli binary (auto-detected when empty)")
	cacheTTL := flag.Duration("cache-ttl", envDuration("X_BRIDGE_CACHE_TTL", xbridge.DefaultCacheTTL), "in-memory RSS cache TTL per handle")
	timeout := flag.Duration("timeout", envDuration("X_BRIDGE_TIMEOUT", xbridge.DefaultTimeout), "per-request opencli execution timeout")
	flag.Parse()

	if err := xbridge.ValidateLoopbackListenAddr(*listenAddr); err != nil {
		log.Fatalf("x-bridge: %v", err)
	}

	bridge := xbridge.New(xbridge.Options{
		Runner:   xbridge.ExecRunner{Binary: *opencliBin},
		CacheTTL: *cacheTTL,
		Timeout:  *timeout,
	})

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           bridge,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("x-bridge listening on http://%s (opencli=%s, cache=%s)", *listenAddr, xbridge.ResolveOpenCLIBinary(*opencliBin), *cacheTTL)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "x-bridge failed: %v\n", err)
		os.Exit(1)
	}
}
