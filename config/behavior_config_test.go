package config

import (
	"testing"
)

func TestBehaviorConfigSurvivesSaveAndReload(t *testing.T) {
	home := t.TempDir()
	manager, err := NewManagerWithDir(home)
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	size := 4
	ttl := int64(3600)
	valid := int64(1800)
	task := int64(86400)
	tokens := 1000
	conc := 1
	output := 128
	window := int64(900)
	cfg.Behavior = BehaviorConfig{
		Enabled: true, BatchSize: &size, EventTTLSeconds: &ttl, IntentValidSeconds: &valid,
		TaskValiditySeconds: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
		MaxBatchWindowSeconds: &window,
		ScopeID:               "user-1", UploadEnabled: true, Model: "configured-model",
		MaxOutputTokens: &output, ListenAddr: "127.0.0.1:8766", Token: "desktop-bearer",
	}
	manager.SetConfig(cfg)
	if err := manager.Save(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := NewManagerWithDir(home)
	if err != nil {
		t.Fatal(err)
	}
	if err := reloaded.Load(); err != nil {
		t.Fatal(err)
	}
	got := reloaded.Get().Behavior
	if !got.Enabled || got.BatchSize == nil || *got.BatchSize != 4 || got.EventTTLSeconds == nil || *got.EventTTLSeconds != 3600 {
		t.Fatalf("reloaded behavior = %+v", got)
	}
	if got.ScopeID != "user-1" || !got.UploadEnabled || got.Model != "configured-model" {
		t.Fatalf("identity fields lost: %+v", got)
	}
	if got.IntentValidSeconds == nil || got.TaskValiditySeconds == nil || got.DailyTokenLimit == nil || got.BackgroundMaxConcurrency == nil {
		t.Fatalf("required fields lost: %+v", got)
	}
	if got.MaxOutputTokens == nil || *got.MaxOutputTokens != 128 || got.ListenAddr != "127.0.0.1:8766" || got.Token != "desktop-bearer" {
		t.Fatalf("reservation fields lost: %+v", got)
	}
	if got.MaxBatchWindowSeconds == nil || *got.MaxBatchWindowSeconds != 900 {
		t.Fatalf("batch window lost: %+v", got.MaxBatchWindowSeconds)
	}
}
