package main

import (
	"fmt"
	"strings"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/internal/companion"
	"github.com/phillui-37/personal-mesh/internal/edge"
	"github.com/phillui-37/personal-mesh/internal/hub"
	"github.com/phillui-37/personal-mesh/internal/logagent"
)

func validateConfigFile(path string, kind string) error {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "", "assistant":
		_, err := assistant.LoadConfig(path)
		return err
	case "hub":
		_, err := hub.LoadConfig(path)
		return err
	case "edge":
		_, err := edge.LoadConfig(path)
		return err
	case "companion":
		_, err := companion.LoadConfig(path)
		return err
	case "log-worker":
		_, err := logagent.LoadConfig(path)
		return err
	default:
		return fmt.Errorf("unsupported config kind %q (expected assistant, hub, edge, companion, or log-worker)", kind)
	}
}
