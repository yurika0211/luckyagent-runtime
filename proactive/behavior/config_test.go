package behavior

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestEnabledWithoutRequiredFieldsNamesThem(t *testing.T) {
	err := (Settings{Enabled: true}).Validate()
	if err == nil {
		t.Fatal("expected a startup error")
	}
	for _, name := range []string{"batch_size", "event_ttl", "intent_valid", "task_validity", "daily_token_limit", "background_max_concurrency"} {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("error %q does not name %s", err, name)
		}
	}
	if (Settings{Enabled: true}).LoopRuns() {
		t.Fatal("incomplete enabled settings started the loop")
	}
}

func TestDisabledSettingsStartWithoutTheLoop(t *testing.T) {
	settings := Settings{Enabled: false}
	if err := settings.Validate(); err != nil {
		t.Fatal(err)
	}
	if settings.LoopRuns() {
		t.Fatal("disabled settings ran the control loop")
	}
}

func TestDefaultJSONDoesNotContainTheExampleBatchSize(t *testing.T) {
	encoded, err := json.Marshal(Settings{})
	if err != nil {
		t.Fatal(err)
	}
	text := string(encoded)
	if strings.Contains(text, "20") {
		t.Fatalf("default JSON contains the example batch size: %s", text)
	}
	if strings.Contains(text, "batch_size") {
		t.Fatalf("unset field was written into default JSON: %s", text)
	}
}

func TestExplicitMaxBatchWindowMustBePositive(t *testing.T) {
	size, tokens, conc := 7, 1000, 1
	ttl, valid, task := time.Minute, time.Minute, time.Hour
	settings := Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}
	for _, window := range []time.Duration{0, -time.Second} {
		settings.MaxBatchWindow = &window
		if err := settings.Validate(); err == nil || !strings.Contains(err.Error(), "max_batch_window_seconds") {
			t.Fatalf("window %v: %v", window, err)
		}
	}
	settings.MaxBatchWindow = nil
	if err := settings.Validate(); err != nil {
		t.Fatalf("omitted window should use runtime default: %v", err)
	}
}

func TestCompleteSettingsRunTheLoop(t *testing.T) {
	size, tokens, conc := 7, 1000, 1
	ttl, valid, task := time.Minute, time.Minute, time.Hour
	settings := Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}
	if err := settings.Validate(); err != nil {
		t.Fatal(err)
	}
	if !settings.LoopRuns() {
		t.Fatal("complete settings did not run")
	}
}
