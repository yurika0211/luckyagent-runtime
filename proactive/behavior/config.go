package behavior

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// DefaultMaxBatchWindow is the hard deadline for sealing a partial batch when
// max_batch_window_seconds is omitted. Without a deadline, a low-frequency
// stream that never reaches batch_size stays unsealed forever.
const DefaultMaxBatchWindow = 15 * time.Minute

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
	MaxBatchWindow           *time.Duration `json:"max_batch_window,omitempty"`
	// MinActiveSec is retained for configuration compatibility. MaxBatchWindow
	// is a hard deadline for any non-empty batch, so activity duration no longer
	// gates sealing.
	MinActiveSec *int64 `json:"min_active_sec,omitempty"`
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
	if s.MaxBatchWindow != nil && *s.MaxBatchWindow <= 0 {
		missing = append(missing, "max_batch_window_seconds must be positive")
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("behavior: enabled but missing %s", strings.Join(missing, ", "))
}

// withDefaults resolves optional settings that have a safe runtime default.
// Explicit zero or negative values are preserved so Validate can reject them.
func (s Settings) withDefaults() Settings {
	if s.MaxBatchWindow == nil {
		window := DefaultMaxBatchWindow
		s.MaxBatchWindow = &window
	}
	return s
}

// LoopRuns is false unless the pipeline is enabled and the required numbers
// are present. Callers use it to skip the control loop.
func (s Settings) LoopRuns() bool {
	return s.Enabled && s.Validate() == nil
}

// SettingsFromJSON decodes a behavior object. Absent fields stay nil. A
// present zero or negative value stays set so Validate can name it.
func SettingsFromJSON(raw []byte) (Settings, error) {
	var wire struct {
		Enabled                  bool   `json:"enabled"`
		BatchSize                *int   `json:"batch_size"`
		EventTTL                 *int64 `json:"event_ttl_seconds"`
		IntentValid              *int64 `json:"intent_valid_seconds"`
		TaskValidity             *int64 `json:"task_validity_seconds"`
		DailyTokenLimit          *int   `json:"daily_token_limit"`
		BackgroundMaxConcurrency *int   `json:"background_max_concurrency"`
		MaxBatchWindow           *int64 `json:"max_batch_window_seconds"`
		MinActiveSec             *int64 `json:"min_active_seconds"`
	}
	if len(raw) == 0 {
		return Settings{}, nil
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return Settings{}, err
	}
	settings := Settings{
		Enabled:                  wire.Enabled,
		BatchSize:                wire.BatchSize,
		DailyTokenLimit:          wire.DailyTokenLimit,
		BackgroundMaxConcurrency: wire.BackgroundMaxConcurrency,
		MinActiveSec:             wire.MinActiveSec,
	}
	if wire.MaxBatchWindow != nil {
		d := time.Duration(*wire.MaxBatchWindow) * time.Second
		settings.MaxBatchWindow = &d
	}
	if wire.EventTTL != nil {
		ttl := time.Duration(*wire.EventTTL) * time.Second
		settings.EventTTL = &ttl
	}
	if wire.IntentValid != nil {
		valid := time.Duration(*wire.IntentValid) * time.Second
		settings.IntentValid = &valid
	}
	if wire.TaskValidity != nil {
		task := time.Duration(*wire.TaskValidity) * time.Second
		settings.TaskValidity = &task
	}
	return settings, nil
}
