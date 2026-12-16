package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/phillui-37/personal-mesh/internal/mcp"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func main() {
	var (
		coreURL  string
		tokenEnv string
		agentID  string
		deviceID string
		roleStr  string
	)
	flag.StringVar(&coreURL, "core-url", envOrDefault("PM_CORE_URL", "http://127.0.0.1:8080"), "assistant-core base HTTP URL")
	flag.StringVar(&tokenEnv, "token-env", "PM_AUTH_TOKEN", "environment variable holding the Bearer token (never pass raw secrets as CLI flags)")
	flag.StringVar(&agentID, "agent-id", envOrDefault("PM_AGENT_ID", defaultAgentID()), "default A2A agent handle for this MCP session")
	flag.StringVar(&deviceID, "device-id", strings.TrimSpace(os.Getenv("PM_DEVICE_ID")), "optional device identifier")
	flag.StringVar(&roleStr, "role", envOrDefault("PM_AGENT_ROLE", string(contracts.A2ARoleWorker)), "default A2A member role (worker|reviewer|observer|super)")
	flag.Parse()

	token := strings.TrimSpace(os.Getenv(strings.TrimSpace(tokenEnv)))
	if token == "" {
		fmt.Fprintf(os.Stderr, "pm-mcp: environment variable %s is empty; refusing to start without authentication\n", tokenEnv)
		os.Exit(1)
	}
	role := contracts.A2AMemberRole(strings.ToLower(strings.TrimSpace(roleStr)))
	if !contracts.ValidA2AMemberRole(role) {
		fmt.Fprintf(os.Stderr, "pm-mcp: invalid --role %q (expected worker, reviewer, observer, or super)\n", roleStr)
		os.Exit(1)
	}

	client, err := mcp.NewCoreClient(coreURL, token, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pm-mcp: %v\n", err)
		os.Exit(1)
	}
	srv, err := mcp.NewServer(client, mcp.ServerConfig{
		AgentID:  agentID,
		DeviceID: deviceID,
		Role:     role,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "pm-mcp: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := srv.ServeStdio(ctx, os.Stdin, os.Stdout); err != nil && ctx.Err() == nil {
		fmt.Fprintf(os.Stderr, "pm-mcp: stdio loop error: %v\n", err)
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func defaultAgentID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		return "mcp-agent"
	}
	clean := strings.ToLower(strings.TrimSpace(host))
	var b strings.Builder
	for _, r := range clean {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "mcp-agent"
	}
	return "agent-" + b.String()
}
