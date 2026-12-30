package metrics

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestOpenUsageLedgerValidationAndPersistence(t *testing.T) {
	if _, err := OpenUsageLedger("   ", 1024); err == nil {
		t.Fatal("expected error for empty ledger path")
	}

	path := filepath.Join(t.TempDir(), "nested", "metrics", "usage.jsonl")
	ledger, err := OpenUsageLedger(path, 0)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	err = ledger.Append(UsageRecord{
		Timestamp:        now,
		SessionID:        "sess-1",
		AgentRole:        "planner",
		Provider:         "openai",
		Model:            "gpt-5",
		PromptTokens:     100,
		CompletionTokens: 50,
		CachedTokens:     20,
		LatencyMS:        400,
		TTFTMS:           120,
		ToolCalls:        2,
		CostUSD:          0.015,
	})
	if err != nil {
		t.Fatal(err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 file perms, got %o", info.Mode().Perm())
	}

	// Reopen and verify records survive restart (including skipping corrupt/blank lines).
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("\n{corrupt_partial_line\n")
	_ = f.Close()

	reopened, err := OpenUsageLedger(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	report := reopened.QueryInsights(UsageInsightsQuery{})
	if report.Totals.Requests != 1 || report.Totals.TotalTokens != 150 || report.Totals.CachedTokens != 20 {
		t.Fatalf("unexpected reopened totals: %#v", report.Totals)
	}
	if report.Totals.AvgLatencyMS != 400 || report.Totals.AvgTTFTMS != 120 {
		t.Fatalf("unexpected reopened latency/ttft: %#v", report.Totals)
	}
}

func TestUsageLedgerRotationBoundsFileSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	const maxBytes int64 = 512

	ledger, err := OpenUsageLedger(path, maxBytes)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	for i := 0; i < 15; i++ {
		err := ledger.Append(UsageRecord{
			ID:               fmt.Sprintf("rec-%d", i),
			Timestamp:        now.Add(time.Duration(i) * time.Second),
			SessionID:        "sess-rot",
			Provider:         "anthropic",
			Model:            "claude-sonnet",
			PromptTokens:     10,
			CompletionTokens: 5,
			LatencyMS:        100,
			CostUSD:          0.001,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() > maxBytes {
		t.Fatalf("active ledger size %d exceeded maxFileBytes %d", info.Size(), maxBytes)
	}
	backupInfo, err := os.Stat(path + ".1")
	if err != nil {
		t.Fatalf("expected rotated backup file %s.1: %v", path, err)
	}
	if backupInfo.Size() > maxBytes {
		t.Fatalf("backup ledger size %d exceeded maxFileBytes %d", backupInfo.Size(), maxBytes)
	}

	// Reopening loads rotated backup + active file without error.
	reopened, err := OpenUsageLedger(path, maxBytes)
	if err != nil {
		t.Fatal(err)
	}
	report := reopened.QueryInsights(UsageInsightsQuery{})
	if report.Totals.Requests < 2 {
		t.Fatalf("expected records after reopen, got %d", report.Totals.Requests)
	}
}

func TestUsageLedgerQueryInsightsAggregationsAndWindows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	ledger, err := OpenUsageLedger(path, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	records := []UsageRecord{
		{
			Timestamp:        now.Add(-48 * time.Hour),
			SessionID:        "s-old",
			Provider:         "openai",
			Model:            "gpt-5",
			PromptTokens:     1000,
			CompletionTokens: 500,
			LatencyMS:        600,
			TTFTMS:           200,
			CostUSD:          0.10,
		},
		{
			Timestamp:        now.Add(-2 * time.Hour),
			SessionID:        "s-1",
			Provider:         "openai",
			Model:            "gpt-5",
			PromptTokens:     200,
			CompletionTokens: 100,
			CachedTokens:     50,
			LatencyMS:        300,
			TTFTMS:           100,
			CostUSD:          0.02,
		},
		{
			Timestamp:        now.Add(-1 * time.Hour),
			SessionID:        "s-1",
			Provider:         "anthropic",
			Model:            "claude-sonnet",
			PromptTokens:     400,
			CompletionTokens: 200,
			LatencyMS:        500,
			TTFTMS:           0,
			Error:            true,
			CostUSD:          0.04,
		},
		{
			Timestamp:        now.Add(-30 * time.Minute),
			SessionID:        "s-2",
			Provider:         "anthropic",
			Model:            "claude-sonnet",
			PromptTokens:     100,
			CompletionTokens: 50,
			LatencyMS:        200,
			TTFTMS:           80,
			CostUSD:          0.01,
		},
	}
	for _, rec := range records {
		if err := ledger.Append(rec); err != nil {
			t.Fatal(err)
		}
	}

	// 24h window excludes the 48h old record.
	rep24 := ledger.QueryInsights(UsageInsightsQuery{Window: "24h"})
	if rep24.Window != "24h" {
		t.Fatalf("Window = %q, want 24h", rep24.Window)
	}
	if rep24.Totals.Requests != 3 || rep24.Totals.Errors != 1 || rep24.Totals.TotalTokens != 1050 {
		t.Fatalf("unexpected 24h totals: %#v", rep24.Totals)
	}
	if len(rep24.ByModel) != 2 || len(rep24.ByProvider) != 2 || len(rep24.BySession) != 2 {
		t.Fatalf("unexpected group counts: models=%d providers=%d sessions=%d",
			len(rep24.ByModel), len(rep24.ByProvider), len(rep24.BySession))
	}
	if len(rep24.Timeline) == 0 {
		t.Fatal("expected non-empty timeline")
	}

	// Session filter
	repSess := ledger.QueryInsights(UsageInsightsQuery{Window: "7d", SessionID: "s-1", GroupBy: "day"})
	if repSess.Totals.Requests != 2 || repSess.Totals.Errors != 1 || repSess.Totals.TotalTokens != 900 {
		t.Fatalf("unexpected session totals: %#v", repSess.Totals)
	}
	if len(repSess.BySession) != 1 || repSess.BySession[0].Key != "s-1" {
		t.Fatalf("unexpected BySession: %#v", repSess.BySession)
	}
	if repSess.Totals.AvgLatencyMS != 400 || repSess.Totals.AvgTTFTMS != 100 {
		t.Fatalf("unexpected session averages: latency=%v ttft=%v", repSess.Totals.AvgLatencyMS, repSess.Totals.AvgTTFTMS)
	}

	// Since filter with no matches should marshal empty arrays cleanly
	future := now.Add(time.Hour)
	repEmpty := ledger.QueryInsights(UsageInsightsQuery{Since: &future})
	if repEmpty.Totals.Requests != 0 {
		t.Fatalf("expected 0 requests, got %d", repEmpty.Totals.Requests)
	}
	raw, err := json.Marshal(repEmpty)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"by_model", "by_provider", "timeline", "by_session"} {
		if _, ok := decoded[field].([]any); !ok {
			t.Fatalf("expected %s to serialize as JSON array, got %T", field, decoded[field])
		}
	}
}

func TestUsageLedgerConcurrentAppendAndQuery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent.jsonl")
	ledger, err := OpenUsageLedger(path, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if err := ledger.Append(UsageRecord{
					SessionID:        fmt.Sprintf("s-%d", worker),
					Provider:         "openai",
					Model:            "gpt-5-mini",
					PromptTokens:     10,
					CompletionTokens: 5,
					LatencyMS:        50,
				}); err != nil {
					t.Errorf("append error: %v", err)
				}
				_ = ledger.QueryInsights(UsageInsightsQuery{Window: "24h"})
			}
		}(g)
	}
	wg.Wait()

	rep := ledger.QueryInsights(UsageInsightsQuery{Window: "all"})
	if rep.Totals.Requests != 120 || rep.Totals.TotalTokens != 1800 {
		t.Fatalf("unexpected concurrent totals: %#v", rep.Totals)
	}
}

func TestOpenUsageLedgerRecoversBackupWhenActiveMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	ledger, err := OpenUsageLedger(path, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Append(UsageRecord{
		ID:               "backup-only-1",
		SessionID:        "s-rec",
		Provider:         "openai",
		Model:            "gpt-5",
		PromptTokens:     30,
		CompletionTokens: 20,
	}); err != nil {
		t.Fatal(err)
	}
	// Simulate crash right after os.Rename(path, path+".1") before new active file is created.
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}

	recovered, err := OpenUsageLedger(path, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	rep := recovered.QueryInsights(UsageInsightsQuery{})
	if rep.Totals.Requests != 1 || rep.Totals.TotalTokens != 50 {
		t.Fatalf("expected backup record recovery when active file missing, got %#v", rep.Totals)
	}
}

func TestUsageLedgerWindowQuarterWeeksAndInvalidFallback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	ledger, err := OpenUsageLedger(path, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	for _, rec := range []UsageRecord{
		{Timestamp: now.Add(-100 * 24 * time.Hour), Provider: "openai", Model: "m1", PromptTokens: 100, CompletionTokens: 0},
		{Timestamp: now.Add(-45 * 24 * time.Hour), Provider: "openai", Model: "m2", PromptTokens: 200, CompletionTokens: 0},
		{Timestamp: now.Add(-10 * 24 * time.Hour), Provider: "openai", Model: "m3", PromptTokens: 300, CompletionTokens: 0},
		{Timestamp: now.Add(-2 * 24 * time.Hour), Provider: "openai", Model: "m4", PromptTokens: 400, CompletionTokens: 0},
	} {
		if err := ledger.Append(rec); err != nil {
			t.Fatal(err)
		}
	}

	if err := ValidateUsageWindow("qtr"); err != nil {
		t.Fatalf("expected qtr to be valid: %v", err)
	}
	if err := ValidateUsageWindow("quarter"); err != nil {
		t.Fatalf("expected quarter to be valid: %v", err)
	}
	if err := ValidateUsageWindow("2w"); err != nil {
		t.Fatalf("expected 2w to be valid: %v", err)
	}
	if err := ValidateUsageWindow("bogus"); err == nil {
		t.Fatal("expected error for invalid window")
	}

	repQtr := ledger.QueryInsights(UsageInsightsQuery{Window: "qtr"})
	if repQtr.Window != "qtr" || repQtr.Totals.Requests != 3 || repQtr.Totals.TotalTokens != 900 {
		t.Fatalf("unexpected qtr report: window=%q totals=%#v", repQtr.Window, repQtr.Totals)
	}

	repQuarter := ledger.QueryInsights(UsageInsightsQuery{Window: "quarter"})
	if repQuarter.Window != "qtr" || repQuarter.Totals.Requests != 3 || repQuarter.Totals.TotalTokens != 900 {
		t.Fatalf("unexpected quarter report: window=%q totals=%#v", repQuarter.Window, repQuarter.Totals)
	}

	rep1w := ledger.QueryInsights(UsageInsightsQuery{Window: "1w"})
	if rep1w.Window != "1w" || rep1w.Totals.Requests != 1 || rep1w.Totals.TotalTokens != 400 {
		t.Fatalf("unexpected 1w report: window=%q totals=%#v", rep1w.Window, rep1w.Totals)
	}

	rep2w := ledger.QueryInsights(UsageInsightsQuery{Window: "2w"})
	if rep2w.Window != "2w" || rep2w.Totals.Requests != 2 || rep2w.Totals.TotalTokens != 700 {
		t.Fatalf("unexpected 2w report: window=%q totals=%#v", rep2w.Window, rep2w.Totals)
	}

	// Invalid non-empty window should normalize cleanly rather than echoing bogus label.
	repBogus := ledger.QueryInsights(UsageInsightsQuery{Window: "bogus"})
	if repBogus.Window != "all" || repBogus.Totals.Requests != 4 {
		t.Fatalf("unexpected fallback for invalid window: window=%q totals=%#v", repBogus.Window, repBogus.Totals)
	}
}
