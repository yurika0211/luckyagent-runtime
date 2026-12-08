package bootstrap

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
	"github.com/yurika0211/luckyagent-runtime/provider"
)

func TestBehaviorPipelineRejectsMissingFields(t *testing.T) {
	home := t.TempDir()
	size := 4
	_, _, _, err := StartBehaviorPipeline(home, config.ProactiveConfig{Controller: config.ProactiveControllerBehaviorIntent}, config.BehaviorConfig{Enabled: true, BatchSize: &size, ScopeID: "user-1"}, fakeChat{}, nil)
	if err == nil || !strings.Contains(err.Error(), "event_ttl") {
		t.Fatalf("missing field error = %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(home, "runtime", "behavior.db")); !os.IsNotExist(statErr) {
		t.Fatal("incomplete settings created behavior.db")
	}
}

func TestBehaviorPipelineRejectsBothControllers(t *testing.T) {
	home := t.TempDir()
	writeBehaviorConfig(t, home, completeBehaviorJSON())
	_, _, _, err := StartBehaviorPipeline(home, config.ProactiveConfig{Enabled: true}, enabledBehaviorConfig(), fakeChat{}, nil)
	if err == nil || !strings.Contains(err.Error(), "both") {
		t.Fatalf("mutual exclusion error = %v", err)
	}
}

func TestBehaviorPipelineRequiresBehaviorIntentController(t *testing.T) {
	home := t.TempDir()
	_, _, _, err := StartBehaviorPipeline(home, config.ProactiveConfig{}, enabledBehaviorConfig(), fakeChat{}, nil)
	if err == nil || !strings.Contains(err.Error(), config.ProactiveControllerBehaviorIntent) {
		t.Fatalf("legacy controller with behavior enabled error = %v", err)
	}
}

func TestDisabledBehaviorLeavesOnlyTheLegacyController(t *testing.T) {
	home := t.TempDir()
	writeBehaviorConfig(t, home, `{"proactive":{"enabled":true}}`)
	store, collector, controller, err := StartBehaviorPipeline(home, config.ProactiveConfig{Enabled: true}, config.BehaviorConfig{}, fakeChat{}, nil)
	if err != nil || store != nil || collector != nil || controller != nil {
		t.Fatalf("disabled behavior started: store=%v collector=%v err=%v", store, collector, err)
	}
}

func TestEnabledBehaviorRecordsThroughTheStartupCollector(t *testing.T) {
	home := t.TempDir()
	writeBehaviorConfig(t, home, completeBehaviorJSON())
	store, collector, controller, err := StartBehaviorPipeline(home, config.ProactiveConfig{Controller: config.ProactiveControllerBehaviorIntent}, enabledBehaviorConfig(), fakeChat{}, nil)
	if err != nil || controller == nil || collector == nil {
		t.Fatalf("startup: controller=%v collector=%v err=%v", controller, collector, err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err := os.Stat(filepath.Join(home, "runtime", "proactive_state.db")); err == nil {
		t.Fatal("behavior startup created the estimator database")
	}
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)
	if _, err := collector.Authorize(ctx, "user-1", behavior.SourceOwnFocus, now); err != nil {
		t.Fatal(err)
	}
	inserted, err := collector.Record(ctx, behavior.Observation{
		EventID: "boot", Source: behavior.SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "window focused", GrantGeneration: 1, ObservedAt: now,
	}, now)
	if err != nil || !inserted {
		t.Fatalf("startup collector record: inserted=%v err=%v", inserted, err)
	}
	sensitive, err := collector.Record(ctx, behavior.Observation{
		EventID: "vault", Source: behavior.SourceOwnFocus, AppID: "KeePassXC",
		ScopeID: "user-1", Summary: "editing", GrantGeneration: 1, ObservedAt: now,
	}, now)
	if sensitive {
		t.Fatalf("startup filter stored a sensitive app")
	}
	if err == nil {
		t.Fatal("startup filter returned no drop error")
	}
}

func TestRevokedUploadStaysOffAcrossStartup(t *testing.T) {
	home := t.TempDir()
	cfg := enabledBehaviorConfig()
	cfg.UploadEnabled = true
	cfg.MaxOutputTokens = intPtr(128)
	proactiveCfg := config.ProactiveConfig{Controller: config.ProactiveControllerBehaviorIntent}
	store, _, controller, err := StartBehaviorPipeline(home, proactiveCfg, cfg, fakeChat{}, nil)
	if err != nil || controller == nil {
		t.Fatalf("first start: %v", err)
	}
	ctx := context.Background()
	if err := store.SetUpload(ctx, "user-1", false, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	_ = store.Close()
	store, _, controller, err = StartBehaviorPipeline(home, proactiveCfg, cfg, fakeChat{}, nil)
	if err != nil || controller == nil {
		t.Fatalf("restart: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	state, err := store.UploadState(ctx, "user-1")
	if err != nil || !state.Exists || state.Enabled {
		t.Fatalf("revoked upload was reopened: %+v err=%v", state, err)
	}
}

func intPtr(n int) *int { return &n }

func writeBehaviorConfig(t *testing.T, home, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(home, "config.json"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func enabledBehaviorConfig() config.BehaviorConfig {
	size, tokens, conc := 4, 1000, 1
	ttl, valid, task := int64(3600), int64(3600), int64(86400)
	return config.BehaviorConfig{
		Enabled: true, BatchSize: &size, EventTTLSeconds: &ttl, IntentValidSeconds: &valid,
		TaskValiditySeconds: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
		ScopeID: "user-1", UploadEnabled: false,
	}
}

type fakeChat struct{}

func (fakeChat) Name() string { return "fake" }
func (fakeChat) Chat(context.Context, []provider.Message) (*provider.Response, error) {
	return &provider.Response{Content: "{}"}, nil
}
func (fakeChat) ChatStream(context.Context, []provider.Message) (<-chan provider.StreamChunk, error) {
	return nil, nil
}
func (fakeChat) Validate() error { return nil }

func completeBehaviorJSON() string {
	return `{
		"behavior": {
			"enabled": true,
			"batch_size": 4,
			"event_ttl_seconds": 3600,
			"intent_valid_seconds": 3600,
			"task_validity_seconds": 86400,
			"daily_token_limit": 1000,
			"background_max_concurrency": 1
		}
	}`
}
