package bootstrap

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/proactive"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
	"github.com/yurika0211/luckyagent-runtime/provider"
)

func TestDisabledProactiveDoesNotStartControlLoop(t *testing.T) {
	cfg := config.DefaultConfig()
	if err := cfg.ValidateProactive(); err != nil {
		t.Fatal(err)
	}
	store, err := InitProactiveRuntime(t.TempDir(), cfg.Proactive)
	if err != nil || store != nil {
		t.Fatalf("disabled config opened proactive store: store=%v err=%v", store, err)
	}
	svc := InitProactiveRuntimeService(t.TempDir(), cfg.Proactive, &proactive.Store{})
	if svc != nil {
		t.Fatal("disabled config started a control loop")
	}
}

func TestBehaviorIntentDoesNotOpenLegacyStoreOrStartLegacyLoop(t *testing.T) {
	home := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.Proactive.Enabled = false
	cfg.Proactive.Controller = config.ProactiveControllerBehaviorIntent
	cfg.Proactive.ActionIntervalSecs = 30
	cfg.Behavior = enabledBehaviorConfig()
	if err := cfg.ValidateProactive(); err != nil {
		t.Fatal(err)
	}

	// Even if a caller passes proactive.Enabled=true directly to the legacy
	// initializers with controller=behavior_intent, both must stay off.
	proactiveCfg := cfg.Proactive
	proactiveCfg.Enabled = true
	pStore, err := InitProactiveRuntime(home, proactiveCfg)
	if err != nil || pStore != nil {
		t.Fatalf("behavior_intent opened legacy proactive store: store=%v err=%v", pStore, err)
	}
	if _, statErr := os.Stat(filepath.Join(home, "runtime", "proactive_state.db")); !os.IsNotExist(statErr) {
		t.Fatal("behavior_intent created proactive_state.db")
	}
	store, err := proactive.OpenStore(filepath.Join(t.TempDir(), "proactive.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	svc := InitProactiveRuntimeService(home, proactiveCfg, store)
	if svc != nil {
		t.Fatal("behavior_intent started the legacy loop")
	}
}

func TestLegacyEnabledStillBuildsStoreAndServiceWithoutBehaviorFields(t *testing.T) {
	home := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.Proactive.Enabled = true
	if err := cfg.ValidateProactive(); err != nil {
		t.Fatalf("legacy proactive config rejected: %v", err)
	}
	store, err := InitProactiveRuntime(home, cfg.Proactive)
	if err != nil || store == nil {
		t.Fatalf("legacy proactive store: store=%v err=%v", store, err)
	}
	t.Cleanup(func() { _ = store.Close() })
	svc := InitProactiveRuntimeService(home, cfg.Proactive, store)
	if svc == nil || svc.Interval != 300*time.Second {
		t.Fatalf("legacy service: %+v", svc)
	}
}

func TestBootstrapOpenRejectsInvalidProactiveConfigBeforeCreatingDBs(t *testing.T) {
	home := t.TempDir()
	mgr, err := config.NewManagerWithDir(home)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	cfg.Proactive.Controller = config.ProactiveControllerLegacyDryRun
	cfg.Behavior = enabledBehaviorConfig()
	mgr.SetConfig(cfg)

	if _, err := Open(mgr, nil); err == nil {
		t.Fatal("Open accepted legacy_dry_run with behavior.enabled=true")
	}
	if _, err := os.Stat(filepath.Join(home, "runtime", "proactive_state.db")); !os.IsNotExist(err) {
		t.Fatal("invalid proactive config created proactive_state.db")
	}
	if _, err := os.Stat(filepath.Join(home, "runtime", "behavior.db")); !os.IsNotExist(err) {
		t.Fatal("invalid proactive config created behavior.db")
	}
}

func TestSingleProcessNeverEmitsBothDryRunAndIntentSnapshot(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	// 1) In behavior_intent mode: behavior pipeline publishes an intent snapshot
	// while legacy ActionExecutor no-ops without executing any dry-run action.
	home := t.TempDir()
	bCfg := enabledBehaviorConfig()
	bCfg.BatchSize = intPtr(1)
	bCfg.UploadEnabled = true
	bCfg.MaxOutputTokens = intPtr(128)
	pCfg := config.ProactiveConfig{Controller: config.ProactiveControllerBehaviorIntent}
	store, collector, controller, err := StartBehaviorPipeline(home, pCfg, bCfg, intentChat{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	gen, err := collector.Authorize(ctx, "user-1", behavior.SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	if inserted, err := collector.Record(ctx, behavior.Observation{
		EventID: "dual-1", Source: behavior.SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "LuckyAgent window focused", GrantGeneration: gen, ObservedAt: now,
	}, now); err != nil || !inserted {
		t.Fatalf("record: inserted=%v err=%v", inserted, err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	_, publishedIntent, err := store.LatestSnapshot(ctx, "user-1", now)
	if err != nil || !publishedIntent {
		t.Fatalf("expected published intent snapshot: ok=%v err=%v", publishedIntent, err)
	}

	legacyExec := proactive.NewActionExecutor(proactive.ActionPolicy{
		Enabled:    true,
		DryRun:     true,
		Controller: pCfg.ControllerMode(),
	})
	execOut, err := legacyExec.Execute(ctx, proactive.Decision{
		Enabled: true,
		DryRun:  true,
		Actions: []proactive.DryRunAction{{ID: "d1", Action: "warm_memory_context", Allowed: true}},
	})
	if err != nil || len(execOut) != 1 || execOut[0].Status != proactive.ActionStatusSkipped || execOut[0].Reason != proactive.LegacyNoopReason {
		t.Fatalf("legacy executor was not no-oped: %+v err=%v", execOut, err)
	}
	wroteDryRun := execOut[0].Status == proactive.ActionStatusDryRun
	if err := proactive.GuardDualRun(proactive.Mode{Controller: pCfg.ControllerMode()}, wroteDryRun, publishedIntent); err != nil {
		t.Fatal(err)
	}

	// 2) Switching controller to legacy_dry_run stops behavior.Controller from
	// sealing or publishing while legacy ActionExecutor emits dry-run.
	controller.SetMode(proactive.Mode{Controller: proactive.ControllerLegacyDryRun})
	if inserted, err := collector.Record(ctx, behavior.Observation{
		EventID: "dual-2", Source: behavior.SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "LuckyAgent window focused", GrantGeneration: gen, ObservedAt: now.Add(time.Second),
	}, now.Add(time.Second)); err != nil || !inserted {
		t.Fatalf("record 2: inserted=%v err=%v", inserted, err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if controller.LastOutcome() != "legacy_controller_active" {
		t.Fatalf("legacy mode behavior outcome = %q", controller.LastOutcome())
	}
	openCount, err := store.OpenCount(ctx, "user-1", now.Add(time.Second))
	if err != nil || openCount != 1 {
		t.Fatalf("behavior controller sealed in legacy mode: open=%d err=%v", openCount, err)
	}
	legacyOnlyExec := proactive.NewActionExecutor(proactive.ActionPolicy{
		Enabled:    true,
		DryRun:     true,
		Controller: proactive.ControllerLegacyDryRun,
	})
	legacyOut, err := legacyOnlyExec.Execute(ctx, proactive.Decision{
		Enabled: true,
		DryRun:  true,
		Actions: []proactive.DryRunAction{{ID: "d2", Action: "warm_memory_context", Allowed: true}},
	})
	if err != nil || len(legacyOut) != 1 || legacyOut[0].Status != proactive.ActionStatusDryRun {
		t.Fatalf("legacy dry-run failed: %+v err=%v", legacyOut, err)
	}
	if err := proactive.GuardDualRun(proactive.Mode{Controller: proactive.ControllerLegacyDryRun}, true, false); err != nil {
		t.Fatal(err)
	}
}

type intentChat struct{}

func (intentChat) Name() string { return "intent-chat" }
func (intentChat) Chat(context.Context, []provider.Message) (*provider.Response, error) {
	return &provider.Response{
		Content: `{"project":"desktop","goal":"notice focus","question":"which window was focused","confidence":0.9,"evidence":["LuckyAgent window focused"],"acceptance_criteria":["proposal quotes summary"]}`,
		Usage:   &provider.UsageDetails{TotalTokens: 32},
	}, nil
}
func (intentChat) ChatStream(context.Context, []provider.Message) (<-chan provider.StreamChunk, error) {
	return nil, nil
}
func (intentChat) Validate() error { return nil }
