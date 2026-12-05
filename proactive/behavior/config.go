package behavior

import (
	"fmt"
	"strings"
	"time"
)

// Settings is the explicit configuration for the behavior pipeline. A nil
// duration or a nil limit means the field was not set. This package does not
// fill those from the discussion example of 20.
type Settings struct {
	Enabled                  bool           `json:"enabled"`
	BatchSize                *int           `json:"batch_size,omitempty"`
	EventTTL                 *time.Duration `json:"event_ttl,omitempty"`
	IntentValid              *time.Duration `json:"intent_valid,omitempty"`
	TaskValidity             *time.Duration `json:"task_validity,omitempty"`
	DailyTokenLimit          *int           `json:"daily_token_limit,omitempty"`
	BackgroundMaxConcurrency *int           `json:"background_max_concurrency,omitempty"`
}

// Validate reports every missing required field when Enabled is true. When
// Enabled is false, missing fields are not an error and the control loop must
// not run.
func (s Settings) Validate() error {
	if !s.Enabled {
		return nil
	}
	var missing []string
	if s.BatchSize == nil || *s.BatchSize <= 0 {
		missing = append(missing, "batch_size")
	}
	if s.EventTTL == nil || *s.EventTTL <= 0 {
		missing = append(missing, "event_ttl")
	}
	if s.IntentValid == nil || *s.IntentValid <= 0 {
		missing = append(missing, "intent_valid")
	}
	if s.TaskValidity == nil || *s.TaskValidity <= 0 {
		missing = append(missing, "task_validity")
	}
	if s.DailyTokenLimit == nil || *s.DailyTokenLimit <= 0 {
		missing = append(missing, "daily_token_limit")
	}
	if s.BackgroundMaxConcurrency == nil || *s.BackgroundMaxConcurrency <= 0 {
		missing = append(missing, "background_max_concurrency")
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("behavior: enabled but missing %s", strings.Join(missing, ", "))
}

// LoopRuns is false unless the pipeline is enabled and the required numbers
// are present. Callers use it to skip the control loop.
func (s Settings) LoopRuns() bool {
	return s.Enabled && s.Validate() == nil
}
