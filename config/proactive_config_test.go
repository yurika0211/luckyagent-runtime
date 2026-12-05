package config

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDefaultProactiveJSONOmitsExampleBatchSize(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Proactive.Enabled {
		t.Fatal("enabled")
	}
	if cfg.Proactive.ControllerMode() != ProactiveControllerLegacyDryRun {
		t.Fatal(cfg.Proactive.Controller)
	}
	if cfg.Proactive.BatchSize != nil || cfg.Proactive.EventTTLSeconds != nil || cfg.Proactive.DailyTokenLimit != nil {
		t.Fatalf("example values filled: %+v", cfg.Proactive)
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"batch_size"`) || strings.Contains(string(raw), `"batch_size":20`) {
		t.Fatalf("default JSON contains batch_size: %s", raw)
	}
	if err := cfg.Proactive.ValidateProactiveEnablement(); err != nil {
		t.Fatal(err)
	}
}

func TestEnabledMissingFieldNamesTheField(t *testing.T) {
	cfg := DefaultConfig().Proactive
	cfg.Enabled = true
	err := cfg.ValidateProactiveEnablement()
	if err == nil {
		t.Fatal("accepted incomplete config")
	}
	for _, name := range []string{
		"proactive.batch_size",
		"proactive.event_ttl_seconds",
		"proactive.intent_valid_seconds",
		"proactive.task_validity_seconds",
		"proactive.daily_token_limit",
		"proactive.background_max_concurrency",
	} {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("missing %s in %v", name, err)
		}
	}
	n := 1
	cfg.BatchSize = &n
	cfg.EventTTLSeconds = &n
	cfg.IntentValidSeconds = &n
	cfg.TaskValiditySeconds = &n
	cfg.DailyTokenLimit = &n
	cfg.BackgroundMaxConcurrency = &n
	if err := cfg.ValidateProactiveEnablement(); err != nil {
		t.Fatal(err)
	}
	zero := 0
	cfg.BatchSize = &zero
	if err := cfg.ValidateProactiveEnablement(); err == nil || !strings.Contains(err.Error(), "proactive.batch_size") {
		t.Fatal(err)
	}
}

func TestSetProactiveControllerAndBatchSize(t *testing.T) {
	m := &Manager{config: DefaultConfig()}
	if err := m.Set("proactive.controller", "behavior_intent"); err != nil {
		t.Fatal(err)
	}
	if err := m.Set("proactive.batch_size", "7"); err != nil {
		t.Fatal(err)
	}
	if err := m.Set("proactive.upload_authorized", "false"); err != nil {
		t.Fatal(err)
	}
	cfg := m.Get()
	if cfg.Proactive.Controller != ProactiveControllerBehaviorIntent || cfg.Proactive.BatchSize == nil || *cfg.Proactive.BatchSize != 7 {
		t.Fatalf("%+v", cfg.Proactive)
	}
	if cfg.Proactive.UploadAuthorized == nil || *cfg.Proactive.UploadAuthorized {
		t.Fatal("upload authorized")
	}
	if err := m.Set("proactive.batch_size", "0"); err == nil {
		t.Fatal("zero accepted")
	}
}
