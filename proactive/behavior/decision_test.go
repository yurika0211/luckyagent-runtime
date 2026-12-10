package behavior

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/provider"
)

type stubDecisionProvider struct {
	reply string
	last  string
}

func (p *stubDecisionProvider) Chat(_ context.Context, msgs []provider.Message) (*provider.Response, error) {
	if len(msgs) > 0 {
		p.last = msgs[len(msgs)-1].Content
	}
	return &provider.Response{Content: p.reply, TokensUsed: 120}, nil
}

func (p *stubDecisionProvider) Name() string    { return "stub" }
func (p *stubDecisionProvider) Validate() error { return nil }

func (p *stubDecisionProvider) ChatStream(context.Context, []provider.Message) (<-chan provider.StreamChunk, error) {
	return nil, nil
}

func TestActionDecisionBranchesAndEvidenceValidation(t *testing.T) {
	ctx := context.Background()
	store, err := Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	t0 := time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC)
	col, err := NewCollector(store, &Filter{}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	gen, err := col.AuthorizeDevice(ctx, "user-1", SourceForegroundApp, "desk", t0)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(t0)); err != nil {
		t.Fatal(err)
	}

	// Helper to record one episode and seal it with BatchSize=1
	recordAndRun := func(evID, app, summary, modelJSON string) {
		t.Helper()
		if ok, err := col.Record(ctx, Observation{
			EventID: evID, DeviceID: "desk", Source: SourceForegroundApp, AppID: app,
			Summary: summary, ActivityState: ActivityForegroundDwell,
			StartedAt: t0, EndedAt: t0.Add(2 * time.Minute), DurationSec: 120,
			ScopeID: "user-1", GrantGeneration: gen, ObservedAt: t0,
		}, t0); err != nil || !ok {
			t.Fatalf("record %s: ok=%v err=%v", evID, ok, err)
		}
		prov := &stubDecisionProvider{reply: modelJSON}
		bs := 1
		ttl := time.Hour
		iv := 30 * time.Minute
		tv := time.Hour
		lim := 10000
		conc := 1
		settings := Settings{
			Enabled:                  true,
			BatchSize:                &bs,
			EventTTL:                 &ttl,
			IntentValid:              &iv,
			TaskValidity:             &tv,
			DailyTokenLimit:          &lim,
			BackgroundMaxConcurrency: &conc,
		}
		ctrl, err := NewController(store, settings, &ProviderModel{
			Provider:      prov,
			Store:         store,
			IntentValid:   iv,
			ObservedUntil: t0.Add(2 * time.Minute),
		}, nil, "user-1")
		if err != nil {
			t.Fatal(err)
		}
		ctrl.now = func() time.Time { return t0.Add(3 * time.Minute) }
		if err := ctrl.RunOnce(ctx); err != nil {
			t.Fatalf("RunOnce %s: %v", evID, err)
		}
		if !strings.Contains(prov.last, "<UNTRUSTED_BEHAVIOR_DATA>") || !strings.Contains(prov.last, "evidence_id="+evID) {
			t.Fatalf("expected fenced episode prompt for %s, got:\n%s", evID, prov.last)
		}
	}

	// 1. Pure entertainment -> no_action (no proposal, no recommendation, decision persisted)
	noActJSON, _ := json.Marshal(map[string]any{
		"action":       "no_action",
		"reason":       "pure entertainment video watching",
		"evidence_ids": []string{"ep-ent"},
		"confidence":   0.92,
	})
	recordAndRun("ep-ent", "firefox", "Active app firefox", string(noActJSON))

	// 2. Direct message -> staged as Recommendation without ResearchProposal
	dmJSON, _ := json.Marshal(map[string]any{
		"action":         "direct_message",
		"reason":         "User switched back to Obsidian after long Zed session",
		"evidence_ids":   []string{"ep-obs"},
		"confidence":     0.88,
		"expected_value": 0.8,
		"title":          "整理提醒",
		"message":        "你刚在 Zed 连续工作了一段时间，需要我帮你把改动摘要成 Obsidian 笔记吗？",
	})
	recordAndRun("ep-obs", "obsidian", "Active app obsidian", string(dmJSON))

	// 3. Investigate -> creates ResearchProposal with Mode=investigate
	invJSON, _ := json.Marshal(map[string]any{
		"action":              "investigate",
		"reason":              "Quick read-only check of Go build state",
		"evidence_ids":        []string{"ep-zed"},
		"confidence":          0.85,
		"expected_value":      0.75,
		"project":             "luckyagent",
		"goal":                "Check build status",
		"question":            "Are there failing tests in workspace?",
		"acceptance_criteria": []string{"Report failing test names"},
	})
	recordAndRun("ep-zed", "zed", "Active app zed", string(invJSON))

	// Verify decisions persisted (3 total)
	decs, err := store.DecisionsForScope(ctx, "user-1", 10)
	if err != nil || len(decs) != 3 {
		t.Fatalf("DecisionsForScope: len=%d err=%v", len(decs), err)
	}

	// Verify only 1 ResearchProposal created (for ep-zed, Mode == investigate)
	var propCount int
	var propBody string
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_proposals WHERE scope_id = 'user-1'`).Scan(&propCount); err != nil {
		t.Fatal(err)
	}
	if propCount != 1 {
		t.Fatalf("expected 1 ResearchProposal (no_action and direct_message must not create proposals), got %d", propCount)
	}
	if err := store.db.QueryRow(`SELECT body FROM behavior_proposals WHERE scope_id = 'user-1' LIMIT 1`).Scan(&propBody); err != nil {
		t.Fatal(err)
	}
	var prop ResearchProposal
	if err := json.Unmarshal([]byte(propBody), &prop); err != nil || prop.Mode != ActionInvestigate {
		t.Fatalf("expected Mode=investigate, got prop=%+v err=%v", prop, err)
	}

	// Verify direct_message staged 1 Recommendation
	var recCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM proactive_recommendations WHERE scope_id = 'user-1'`).Scan(&recCount); err != nil {
		t.Fatal(err)
	}
	if recCount != 1 {
		t.Fatalf("expected 1 staged recommendation from direct_message, got %d", recCount)
	}

	// 4. Reject fabricated evidence_id
	if validateModelEvidence([]Intent{{
		Action:      ActionInvestigate,
		Question:    "q",
		EvidenceIDs: []string{"ep-fabricated"},
	}}, []ActivityEpisode{{EvidenceID: "ep-zed"}}, nil) {
		t.Fatal("expected fabricated evidence_id to be rejected")
	}

	// 5. Unrecognized non-empty action must fail-closed to no_action
	for _, bad := range []string{"delete_all", "shell_exec", "invalid", "auto"} {
		if got := NormalizeAction(bad, false, true); got != ActionNoAction {
			t.Fatalf("NormalizeAction(%q) = %s, want no_action", bad, got)
		}
	}
	if got := NormalizeAction("", false, true); got != ActionResearch {
		t.Fatalf("NormalizeAction(empty, hasQuestion=true) = %s, want research", got)
	}
	if got := NormalizeAction("", true, true); got != ActionNoAction {
		t.Fatalf("NormalizeAction(empty, unknown=true) = %s, want no_action", got)
	}
}

func TestBuildEpisodePromptIncludesPositiveTriggersAndContracts(t *testing.T) {
	now := time.Date(2026, 12, 10, 15, 55, 0, 0, time.UTC)
	prompt := buildEpisodePrompt(
		BehaviorBatch{Source: string(SourceWindowTitle)},
		[]ActivityEpisode{{
			EvidenceID:    "ep-blog-term",
			Application:   "chrome",
			ActivityState: ActivityForegroundDwell,
			StartedAt:     now.Add(-65 * time.Second),
			EndedAt:       now,
			DurationSec:   65,
			Context:       "Active window chrome: ブログ記事編集 - はてなブログ - Google Chrome",
		}},
		nil,
		[]ContextLine{{Role: "user", Text: "看看我的工作进度"}},
	)

	required := []string{
		"SECURITY RULE:",
		"<UNTRUSTED_BEHAVIOR_DATA>",
		"</UNTRUSTED_BEHAVIOR_DATA>",
		`"investigate" (PREFERRED during active work):`,
		`"direct_message":`,
		`"research":`,
		`"no_action": ONLY for pure entertainment`,
		"do NOT require an explicit chat request to act",
		"unknown=false",
		"acceptance_criteria",
		"Simplified Chinese",
		"evidence_id=ep-blog-term",
		"recent context:",
	}
	for _, want := range required {
		if !strings.Contains(prompt, want) {
			t.Fatalf("prompt missing %q:\n%s", want, prompt)
		}
	}
}
