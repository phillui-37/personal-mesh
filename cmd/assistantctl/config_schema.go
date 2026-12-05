package main

import (
	"fmt"
	"strings"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/internal/companion"
	"github.com/open-personal-ai/framework/internal/edge"
	"github.com/open-personal-ai/framework/internal/hub"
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
	default:
		return fmt.Errorf("unsupported config kind %q (expected assistant, hub, edge, or companion)", kind)
	}
}
