package behavior

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/provider"
)

func TestLiveProviderReceivesSanitizedContext(t *testing.T) {
	if os.Getenv("BEHAVIOR_LIVE_MODEL") == "" {
		t.Skip("BEHAVIOR_LIVE_MODEL is unset")
	}
	cfgPath := os.Getenv("BEHAVIOR_CONFIG")
	if cfgPath == "" {
		t.Fatal("BEHAVIOR_CONFIG is required with BEHAVIOR_LIVE_MODEL")
	}
	llm, modelName, err := providerFromConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 21, 30, 0, 0, time.UTC)
	collector := newCollector(t, store)
	generation, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Record(ctx, Observation{
		EventID: "focus-live-1", Source: SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "LuckyAgent window focused",
		GrantGeneration: generation, ObservedAt: now,
	}, now); err != nil {
		t.Fatal(err)
	}
	model := &ProviderModel{
		Provider: llm, Store: store, IntentValid: time.Hour, ObservedUntil: now,
		Context: fixedContext{lines: []ContextLine{{Role: "user", Text: "the desktop shell is waiting on a build"}}},
	}
	size, tokens, conc := 1, 2000, 1
	ttl, valid, task := time.Hour, time.Hour, time.Hour
	controller, err := NewController(store, Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}, model, model.Context, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	controller.now = func() time.Time { return now }
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(model.LastInput, "LuckyAgent window focused") {
		t.Fatalf("live prompt lost the summary: %s", model.LastInput)
	}
	if strings.TrimSpace(model.LastRaw) == "" {
		t.Fatal("live model returned an empty body")
	}
	latest, ok, err := store.LatestSnapshot(ctx, "user-1", now)
	if err != nil || !ok {
		t.Fatalf("live snapshot: ok=%v err=%v raw=%s", ok, err, model.LastRaw)
	}
	var proposalID string
	err = store.db.QueryRow(`SELECT proposal_id FROM behavior_proposals WHERE scope_id = 'user-1'`).Scan(&proposalID)
	ok = err == nil && proposalID != ""
	t.Logf("model=%s event_id=focus-live-1 batch_id=%s seq=%d snapshot_id=%s proposal_ok=%v proposal_id=%s",
		modelName, latest.SourceBatchID, latest.Seq, latest.SnapshotID, ok, proposalID)
	t.Logf("model_input=%s", model.LastInput)
	t.Logf("model_output=%s", model.LastRaw)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("live model output did not become a proposal: %+v", latest.Intents)
	}
}

func providerFromConfig(path string) (provider.Provider, string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, "", err
	}
	var doc struct {
		Models struct {
			Active struct {
				Chat string `json:"chat"`
			} `json:"active"`
			Endpoints map[string]struct {
				Provider string `json:"provider"`
				APIBase  string `json:"api_base"`
				APIKey   string `json:"api_key"`
			} `json:"endpoints"`
		} `json:"models"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, "", err
	}
	ep := doc.Models.Endpoints["chat"]
	cfg := provider.Config{LlmProvider: provider.LlmProvider{
		Name: ep.Provider, APIKey: ep.APIKey, BaseURL: ep.APIBase, Model: doc.Models.Active.Chat,
	}}
	return provider.NewOpenAIProvider(cfg), doc.Models.Active.Chat, nil
}
