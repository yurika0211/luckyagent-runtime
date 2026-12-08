package config

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDefaultProactiveJSONOmitsExampleBatchSize(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Proactive.Enabled {
		t.Fatal("proactive should be disabled by default")
	}
	if cfg.Behavior.Enabled {
		t.Fatal("behavior should be disabled by default")
	}
	if cfg.Proactive.ControllerMode() != ProactiveControllerLegacyDryRun {
		t.Fatalf("controller = %q", cfg.Proactive.Controller)
	}
	if !cfg.Proactive.ControllerModeAllowsLegacyLoop() || cfg.Proactive.BehaviorIntentSelected() {
		t.Fatalf("default mode helpers inconsistent: %+v", cfg.Proactive)
	}
	if cfg.Behavior.BatchSize != nil || cfg.Behavior.EventTTLSeconds != nil || cfg.Behavior.DailyTokenLimit != nil ||
		cfg.Behavior.SummaryWindow != nil || cfg.Behavior.RecentContextWindow != nil ||
		cfg.Behavior.IntentCooldownSeconds != nil || cfg.Behavior.ForegroundReserve != nil {
		t.Fatalf("example values filled: %+v", cfg.Behavior)
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"batch_size"`) || strings.Contains(string(raw), `"batch_size":20`) {
		t.Fatalf("default JSON contains batch_size: %s", raw)
	}
	if err := cfg.ValidateProactive(); err != nil {
		t.Fatal(err)
	}
}

func TestLegacyDryRunEnabledRemainsValidWithoutBehaviorFields(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Proactive.Enabled = true
	cfg.Proactive.Controller = ""
	if err := cfg.ValidateProactive(); err != nil {
		t.Fatalf("legacy dry-run config rejected: %v", err)
	}
	cfg.Proactive.Controller = ProactiveControllerLegacyDryRun
	if err := cfg.ValidateProactive(); err != nil {
		t.Fatalf("explicit legacy_dry_run config rejected: %v", err)
	}
}

func TestValidateProactiveRejectsInvalidControllerAndDualActivation(t *testing.T) {
	size, tokens, conc := 4, 1000, 1
	ttl, valid, task := int64(3600), int64(1800), int64(86400)
	fullBehavior := BehaviorConfig{
		Enabled:                  true,
		BatchSize:                &size,
		EventTTLSeconds:          &ttl,
		IntentValidSeconds:       &valid,
		TaskValiditySeconds:      &task,
		DailyTokenLimit:          &tokens,
		BackgroundMaxConcurrency: &conc,
	}

	cases := []struct {
		name      string
		proactive ProactiveConfig
		behavior  BehaviorConfig
	}{
		{
			name:      "invalid controller",
			proactive: ProactiveConfig{Controller: "unknown_mode"},
		},
		{
			name:      "legacy controller with behavior enabled",
			proactive: ProactiveConfig{Controller: ProactiveControllerLegacyDryRun},
			behavior:  fullBehavior,
		},
		{
			name:      "empty controller with behavior enabled",
			proactive: ProactiveConfig{},
			behavior:  fullBehavior,
		},
		{
			name:      "proactive enabled and behavior enabled",
			proactive: ProactiveConfig{Enabled: true, Controller: ProactiveControllerBehaviorIntent},
			behavior:  fullBehavior,
		},
		{
			name:      "proactive enabled in legacy and behavior enabled",
			proactive: ProactiveConfig{Enabled: true},
			behavior:  fullBehavior,
		},
		{
			name:      "behavior_intent without behavior enabled",
			proactive: ProactiveConfig{Controller: ProactiveControllerBehaviorIntent},
			behavior:  BehaviorConfig{Enabled: false},
		},
		{
			name:      "behavior_intent with proactive enabled and behavior disabled",
			proactive: ProactiveConfig{Enabled: true, Controller: ProactiveControllerBehaviorIntent},
			behavior:  BehaviorConfig{Enabled: false},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateProactiveEnablement(tc.proactive, tc.behavior); err == nil {
				t.Fatalf("%s was accepted", tc.name)
			}
		})
	}
}

func TestBehaviorEnabledMissingFieldNamesTheField(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Proactive.Controller = ProactiveControllerBehaviorIntent
	cfg.Behavior.Enabled = true
	err := cfg.ValidateProactive()
	if err == nil {
		t.Fatal("accepted incomplete behavior config")
	}
	for _, name := range []string{
		"behavior.batch_size",
		"behavior.event_ttl_seconds",
		"behavior.intent_valid_seconds",
		"behavior.task_validity_seconds",
		"behavior.daily_token_limit",
		"behavior.background_max_concurrency",
	} {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("missing %s in %v", name, err)
		}
	}
	n := 1
	n64 := int64(1)
	cfg.Behavior.BatchSize = &n
	cfg.Behavior.EventTTLSeconds = &n64
	cfg.Behavior.IntentValidSeconds = &n64
	cfg.Behavior.TaskValiditySeconds = &n64
	cfg.Behavior.DailyTokenLimit = &n
	cfg.Behavior.BackgroundMaxConcurrency = &n
	if err := cfg.ValidateProactive(); err != nil {
		t.Fatal(err)
	}
	zero := 0
	cfg.Behavior.BatchSize = &zero
	if err := cfg.ValidateProactive(); err == nil || !strings.Contains(err.Error(), "behavior.batch_size") {
		t.Fatalf("zero batch_size error = %v", err)
	}
	cfg.Behavior.BatchSize = &n
	cfg.Behavior.SummaryWindow = &zero
	if err := cfg.ValidateProactive(); err == nil || !strings.Contains(err.Error(), "behavior.summary_window") {
		t.Fatalf("zero summary_window error = %v", err)
	}
	pos := 10
	cfg.Behavior.SummaryWindow = &pos
	cfg.Behavior.RecentContextWindow = &pos
	cfg.Behavior.IntentCooldownSeconds = &pos
	cfg.Behavior.ForegroundReserve = &pos
	if err := cfg.ValidateProactive(); err != nil {
		t.Fatalf("optional positive fields rejected: %v", err)
	}
}

func TestSetProactiveControllerAndBehaviorFields(t *testing.T) {
	m := &Manager{config: DefaultConfig()}
	if err := m.Set("proactive.controller", "behavior_intent"); err != nil {
		t.Fatal(err)
	}
	if err := m.Set("proactive.controller", "bogus"); err == nil {
		t.Fatal("invalid proactive.controller accepted")
	}
	sets := map[string]string{
		"behavior.enabled":                    "true",
		"behavior.batch_size":                 "7",
		"behavior.event_ttl_seconds":          "3600",
		"behavior.summary_window":             "12",
		"behavior.recent_context_window":      "8",
		"behavior.intent_cooldown_seconds":    "60",
		"behavior.intent_valid_seconds":       "1800",
		"behavior.task_validity_seconds":      "86400",
		"behavior.daily_token_limit":          "5000",
		"behavior.background_max_concurrency": "2",
		"behavior.foreground_reserve":         "1",
		"behavior.scope_id":                   "user-42",
		"behavior.upload_enabled":             "true",
		"behavior.max_output_tokens":          "256",
		"behavior.model":                      "gpt-4o-mini",
		"behavior.listen_addr":                "127.0.0.1:8767",
		"behavior.token":                      "tok-123",
	}
	for k, v := range sets {
		if err := m.Set(k, v); err != nil {
			t.Fatalf("Set(%q, %q): %v", k, v, err)
		}
	}
	cfg := m.Get()
	if cfg.Proactive.Controller != ProactiveControllerBehaviorIntent {
		t.Fatalf("controller = %q", cfg.Proactive.Controller)
	}
	if !cfg.Behavior.Enabled || cfg.Behavior.BatchSize == nil || *cfg.Behavior.BatchSize != 7 {
		t.Fatalf("behavior = %+v", cfg.Behavior)
	}
	if cfg.Behavior.SummaryWindow == nil || *cfg.Behavior.SummaryWindow != 12 ||
		cfg.Behavior.RecentContextWindow == nil || *cfg.Behavior.RecentContextWindow != 8 ||
		cfg.Behavior.IntentCooldownSeconds == nil || *cfg.Behavior.IntentCooldownSeconds != 60 ||
		cfg.Behavior.ForegroundReserve == nil || *cfg.Behavior.ForegroundReserve != 1 ||
		cfg.Behavior.MaxOutputTokens == nil || *cfg.Behavior.MaxOutputTokens != 256 {
		t.Fatalf("optional behavior pointers = %+v", cfg.Behavior)
	}
	if cfg.Behavior.ScopeID != "user-42" || !cfg.Behavior.UploadEnabled || cfg.Behavior.Model != "gpt-4o-mini" ||
		cfg.Behavior.ListenAddr != "127.0.0.1:8767" || cfg.Behavior.Token != "tok-123" {
		t.Fatalf("behavior scalar fields = %+v", cfg.Behavior)
	}
	if err := cfg.ValidateProactive(); err != nil {
		t.Fatalf("valid configured behavior rejected: %v", err)
	}
	if err := m.Set("behavior.batch_size", "0"); err == nil {
		t.Fatal("zero batch_size accepted")
	}
	if err := m.Set("behavior.event_ttl_seconds", "-5"); err == nil {
		t.Fatal("negative event_ttl_seconds accepted")
	}
}

func TestCloneConfigDeepCopiesBehaviorPointers(t *testing.T) {
	m := &Manager{config: DefaultConfig()}
	for k, v := range map[string]string{
		"behavior.batch_size":                 "5",
		"behavior.event_ttl_seconds":          "300",
		"behavior.summary_window":             "10",
		"behavior.recent_context_window":      "6",
		"behavior.intent_cooldown_seconds":    "30",
		"behavior.intent_valid_seconds":       "600",
		"behavior.task_validity_seconds":      "1200",
		"behavior.daily_token_limit":          "2000",
		"behavior.background_max_concurrency": "3",
		"behavior.foreground_reserve":         "2",
		"behavior.max_output_tokens":          "128",
	} {
		if err := m.Set(k, v); err != nil {
			t.Fatal(err)
		}
	}

	got := m.Get()
	*got.Behavior.BatchSize = 99
	*got.Behavior.EventTTLSeconds = 99
	*got.Behavior.SummaryWindow = 99
	*got.Behavior.RecentContextWindow = 99
	*got.Behavior.IntentCooldownSeconds = 99
	*got.Behavior.IntentValidSeconds = 99
	*got.Behavior.TaskValiditySeconds = 99
	*got.Behavior.DailyTokenLimit = 99
	*got.Behavior.BackgroundMaxConcurrency = 99
	*got.Behavior.ForegroundReserve = 99
	*got.Behavior.MaxOutputTokens = 99
	*got.Proactive.DryRun = false
	*got.Proactive.KernelLearning = false
	got.Proactive.AllowedActions[0] = "mutated"

	fresh := m.Get()
	if *fresh.Behavior.BatchSize != 5 ||
		*fresh.Behavior.EventTTLSeconds != 300 ||
		*fresh.Behavior.SummaryWindow != 10 ||
		*fresh.Behavior.RecentContextWindow != 6 ||
		*fresh.Behavior.IntentCooldownSeconds != 30 ||
		*fresh.Behavior.IntentValidSeconds != 600 ||
		*fresh.Behavior.TaskValiditySeconds != 1200 ||
		*fresh.Behavior.DailyTokenLimit != 2000 ||
		*fresh.Behavior.BackgroundMaxConcurrency != 3 ||
		*fresh.Behavior.ForegroundReserve != 2 ||
		*fresh.Behavior.MaxOutputTokens != 128 {
		t.Fatalf("cloneConfig leaked behavior pointer mutation: %+v", fresh.Behavior)
	}
	if !*fresh.Proactive.DryRun || !*fresh.Proactive.KernelLearning || fresh.Proactive.AllowedActions[0] == "mutated" {
		t.Fatalf("cloneConfig leaked proactive mutation: %+v", fresh.Proactive)
	}
}
