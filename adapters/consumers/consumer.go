package consumers

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// Consumer is the uniform execution interface implemented by all downstream adapters.
type Consumer interface {
	Name() string
	Dispatch(ctx context.Context, action contracts.OutboxAction) (*contracts.ConsumerResult, error)
}

// ParseWorkIntent decodes the canonical contracts.WorkIntent embedded in an OutboxAction.
func ParseWorkIntent(action contracts.OutboxAction) (contracts.WorkIntent, error) {
	var intent contracts.WorkIntent
	if err := json.Unmarshal(action.Payload, &intent); err != nil {
		return contracts.WorkIntent{}, fmt.Errorf("decode work intent for action %q: %w", action.ActionID, err)
	}
	if intent.ActionID == "" {
		intent.ActionID = action.ActionID
	}
	if intent.TaskID == "" {
		intent.TaskID = action.TaskID
	}
	if intent.Consumer == "" {
		intent.Consumer = action.Consumer
	}
	if intent.Operation == "" {
		intent.Operation = action.Operation
	}
	return intent, nil
}
