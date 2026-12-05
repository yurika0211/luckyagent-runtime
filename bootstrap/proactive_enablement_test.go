package bootstrap

import (
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/proactive"
)

func TestDisabledProactiveDoesNotStartControlLoop(t *testing.T) {
	cfg := config.DefaultConfig().Proactive
	if err := cfg.ValidateProactiveEnablement(); err != nil {
		t.Fatal(err)
	}
	svc := InitProactiveRuntimeService(t.TempDir(), cfg, &proactive.Store{})
	if svc != nil {
		t.Fatal("disabled config started a control loop")
	}
}

func TestBehaviorIntentDoesNotStartLegacyLoop(t *testing.T) {
	cfg := config.DefaultConfig().Proactive
	cfg.Enabled = true
	cfg.Controller = config.ProactiveControllerBehaviorIntent
	cfg.ActionIntervalSecs = 30
	n := 4
	cfg.BatchSize = &n
	cfg.EventTTLSeconds = &n
	cfg.IntentValidSeconds = &n
	cfg.TaskValiditySeconds = &n
	cfg.DailyTokenLimit = &n
	cfg.BackgroundMaxConcurrency = &n
	if err := cfg.ValidateProactiveEnablement(); err != nil {
		t.Fatal(err)
	}
	store, err := proactive.OpenStore(t.TempDir() + "/proactive.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	svc := InitProactiveRuntimeService(t.TempDir(), cfg, store)
	if svc != nil {
		t.Fatal("behavior_intent started the legacy loop")
	}
}

func TestLegacyEnabledStillBuildsService(t *testing.T) {
	cfg := config.DefaultConfig().Proactive
	cfg.Enabled = true
	n := 3
	cfg.BatchSize = &n
	cfg.EventTTLSeconds = &n
	cfg.IntentValidSeconds = &n
	cfg.TaskValiditySeconds = &n
	cfg.DailyTokenLimit = &n
	cfg.BackgroundMaxConcurrency = &n
	store, err := proactive.OpenStore(t.TempDir() + "/proactive.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	svc := InitProactiveRuntimeService(t.TempDir(), cfg, store)
	if svc == nil || svc.Interval != 300*time.Second {
		t.Fatalf("legacy service: %+v", svc)
	}
}
