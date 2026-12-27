package logger

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestInitLoggerDefaultAndCustomRingCapacity(t *testing.T) {
	InitLogger(Config{Level: "info", Format: "text", Output: "stderr"})
	count, capacity, latestSeq := RingStats()
	if count != 0 || capacity != 2000 || latestSeq != 0 {
		t.Fatalf("unexpected default ring stats: count=%d capacity=%d seq=%d", count, capacity, latestSeq)
	}

	InitLogger(Config{Level: "debug", Format: "json", Output: "stderr", RingCapacity: 5})
	count, capacity, latestSeq = RingStats()
	if count != 0 || capacity != 5 || latestSeq != 0 {
		t.Fatalf("unexpected custom ring stats: count=%d capacity=%d seq=%d", count, capacity, latestSeq)
	}
}

func TestRingBufferWraparoundAndTeeToFile(t *testing.T) {
	tmpFile, err := os.CreateTemp("", "ring_tee_*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpFile.Name())
	tmpFile.Close()

	InitLogger(Config{
		Level:        "debug",
		Format:       "json",
		Output:       tmpFile.Name(),
		RingCapacity: 3,
	})

	for i := 1; i <= 5; i++ {
		Info(fmt.Sprintf("msg-%d", i), "component", "gateway", "idx", i)
	}

	count, capacity, latestSeq := RingStats()
	if count != 3 || capacity != 3 || latestSeq != 5 {
		t.Fatalf("unexpected stats after wraparound: count=%d capacity=%d seq=%d", count, capacity, latestSeq)
	}

	entries, seq := QueryLogs(LogQuery{})
	if seq != 5 || len(entries) != 3 {
		t.Fatalf("expected 3 entries and seq 5, got len=%d seq=%d", len(entries), seq)
	}
	for i, wantSeq := range []uint64{3, 4, 5} {
		if entries[i].Seq != wantSeq {
			t.Fatalf("entry[%d].Seq = %d, want %d", i, entries[i].Seq, wantSeq)
		}
		if entries[i].Component != "gateway" {
			t.Fatalf("entry[%d].Component = %q, want gateway", i, entries[i].Component)
		}
	}

	// Verify output file still received all 5 log lines via multi-handler tee.
	data, err := os.ReadFile(tmpFile.Name())
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if !strings.Contains(string(data), fmt.Sprintf("msg-%d", i)) {
			t.Fatalf("file missing msg-%d: %s", i, string(data))
		}
	}
}

func TestRingQueryFiltering(t *testing.T) {
	InitLogger(Config{Level: "debug", Format: "text", Output: "stderr", RingCapacity: 50})
	l := GetLogger()

	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	l.Log(t.Context(), slog.LevelDebug, "booting", "component", "core")
	_ = l
	// Use ring directly for deterministic timestamps while also verifying slog handler below.
	ring := currentRing()
	ring.mu.Lock()
	ring.entries = make([]LogEntry, ring.capacity)
	ring.start, ring.count, ring.seq = 0, 0, 0
	ring.mu.Unlock()

	ring.append(LogEntry{Timestamp: t0, Level: "info", Component: "gateway", Message: "server listening", Attrs: map[string]any{"port": 8080}})
	ring.append(LogEntry{Timestamp: t0.Add(1 * time.Minute), Level: "warn", Component: "openui", Message: "slow delta", Attrs: map[string]any{"tree_id": "t1"}})
	ring.append(LogEntry{Timestamp: t0.Add(2 * time.Minute), Level: "error", Component: "gateway", Message: "request failed", Attrs: map[string]any{"status": 502}})
	ring.append(LogEntry{Timestamp: t0.Add(3 * time.Minute), Level: "error", Component: "memory", Message: "index timeout", Attrs: map[string]any{"retry": true}})
	ring.append(LogEntry{Timestamp: t0.Add(4 * time.Minute), Level: "info", Component: "gateway", Message: "recovered"})

	byLevel, _ := QueryLogs(LogQuery{Level: "ERROR"})
	if len(byLevel) != 2 {
		t.Fatalf("expected 2 error entries, got %d", len(byLevel))
	}

	byComp, _ := QueryLogs(LogQuery{Component: "gateway"})
	if len(byComp) != 3 {
		t.Fatalf("expected 3 gateway entries, got %d", len(byComp))
	}

	byContains, _ := QueryLogs(LogQuery{Contains: "502"})
	if len(byContains) != 1 || byContains[0].Seq != 3 {
		t.Fatalf("unexpected contains match: %#v", byContains)
	}

	since := t0.Add(1 * time.Minute)
	until := t0.Add(3 * time.Minute)
	byTime, _ := QueryLogs(LogQuery{Since: &since, Until: &until})
	if len(byTime) != 3 || byTime[0].Seq != 2 || byTime[2].Seq != 4 {
		t.Fatalf("unexpected time window match: %#v", byTime)
	}

	byAfterSeq, _ := QueryLogs(LogQuery{AfterSeq: 2, Limit: 2})
	if len(byAfterSeq) != 2 || byAfterSeq[0].Seq != 3 || byAfterSeq[1].Seq != 4 {
		t.Fatalf("unexpected AfterSeq+Limit result: %#v", byAfterSeq)
	}

	byTailLimit, _ := QueryLogs(LogQuery{Limit: 2})
	if len(byTailLimit) != 2 || byTailLimit[0].Seq != 4 || byTailLimit[1].Seq != 5 {
		t.Fatalf("unexpected tail Limit result: %#v", byTailLimit)
	}
}

func TestRingRedactsSensitiveKeysAndPatterns(t *testing.T) {
	InitLogger(Config{Level: "debug", Format: "text", Output: "stderr", RingCapacity: 20})

	With("component", "auth").WithGroup("http").With("headers", map[string]any{
		"Authorization": "Bearer super-secret-jwt",
		"Set-Cookie":    "sid=abc123",
	}).Info(
		"auth check Bearer tok123 Basic dXNlcjpwYXNz sk-proj-abcdef123456 ghp_abcdef123456 gho_abcdef123456 xoxb-12345-abcde AIzaSyTestKey123456 https://alice:mypass123@example.com/v1?key=AIzaFoo&token=tok999&api_key=k123&secret=s456",
		"api_key", "raw-api-key",
		"apikey", "raw-apikey",
		"authorization", "Bearer xyz",
		"auth", "basic-val",
		"token", "tok-secret",
		"secret", "top-secret",
		"password", "hunter2",
		"passwd", "hunter3",
		"cookie", "c=1",
		"set-cookie", "s=2",
		"credential", "cred-val",
		"private_key", "-----BEGIN KEY-----",
		"prompt_tokens", 120,
		"total_tokens", 250,
		"author", "alice",
	)

	entries, _ := QueryLogs(LogQuery{})
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	e := entries[0]

	// Sensitive secrets must not appear anywhere in message or attrs.
	rawJSON, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	serialized := string(rawJSON)
	forbidden := []string{
		"super-secret-jwt", "sid=abc123", "tok123", "dXNlcjpwYXNz",
		"sk-proj-abcdef123456", "ghp_abcdef123456", "gho_abcdef123456",
		"xoxb-12345-abcde", "AIzaSyTestKey123456", "mypass123",
		"AIzaFoo", "tok999", "k123", "s456",
		"raw-api-key", "raw-apikey", "Bearer xyz", "basic-val",
		"tok-secret", "top-secret", "hunter2", "hunter3",
		"c=1", "s=2", "cred-val", "BEGIN KEY",
	}
	for _, secret := range forbidden {
		if strings.Contains(serialized, secret) {
			t.Fatalf("secret %q leaked in stored LogEntry: %s", secret, serialized)
		}
	}

	// Non-sensitive fields with similar substrings must be preserved (both grouped and top-level).
	if e.Attrs["http.prompt_tokens"] != int64(120) || e.Attrs["http.total_tokens"] != int64(250) {
		t.Fatalf("token count metrics were wrongly redacted: %#v", e.Attrs)
	}
	if e.Attrs["http.author"] != "alice" {
		t.Fatalf("author field was wrongly redacted: %#v", e.Attrs)
	}
	Info("token usage", "component", "llm", "prompt_tokens", 42, "total_tokens", 84, "author", "bob")
	allEntries, _ := QueryLogs(LogQuery{Component: "llm"})
	if len(allEntries) != 1 || allEntries[0].Attrs["prompt_tokens"] != int64(42) || allEntries[0].Attrs["author"] != "bob" {
		t.Fatalf("top-level non-sensitive fields mismatch: %#v", allEntries)
	}
	if !strings.Contains(e.Message, "https://alice:[REDACTED]@example.com/v1?key=[REDACTED]&token=[REDACTED]&api_key=[REDACTED]&secret=[REDACTED]") {
		t.Fatalf("URL user:pass / query redaction mismatch: %s", e.Message)
	}
}

func TestExportLogsNDJSONAndJSON(t *testing.T) {
	InitLogger(Config{Level: "info", Format: "text", Output: "stderr", RingCapacity: 10})

	// Empty export cases
	emptyNDJSON, err := ExportLogs(LogQuery{}, "ndjson")
	if err != nil || len(emptyNDJSON) != 0 {
		t.Fatalf("expected empty ndjson, got %q err=%v", string(emptyNDJSON), err)
	}
	emptyJSON, err := ExportLogs(LogQuery{}, "json")
	if err != nil || string(emptyJSON) != "[]" {
		t.Fatalf("expected [] json, got %q err=%v", string(emptyJSON), err)
	}
	if _, err := ExportLogs(LogQuery{}, "csv"); err == nil {
		t.Fatal("expected error for unsupported export format")
	}

	Info("first", "component", "api", "token", "secret-tok")
	Warn("second", "component", "api", "note", "Bearer my-bearer")

	ndjsonBytes, err := ExportLogs(LogQuery{Component: "api"}, "ndjson")
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(ndjsonBytes), []byte("\n"))
	if len(lines) != 2 {
		t.Fatalf("expected 2 ndjson lines, got %d: %s", len(lines), string(ndjsonBytes))
	}
	for i, line := range lines {
		var entry LogEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			t.Fatalf("line %d invalid json: %v", i, err)
		}
	}
	if strings.Contains(string(ndjsonBytes), "secret-tok") || strings.Contains(string(ndjsonBytes), "my-bearer") {
		t.Fatalf("secret leaked in ndjson export: %s", string(ndjsonBytes))
	}

	jsonBytes, err := ExportLogs(LogQuery{Level: "warn"}, "json")
	if err != nil {
		t.Fatal(err)
	}
	var arr []LogEntry
	if err := json.Unmarshal(jsonBytes, &arr); err != nil {
		t.Fatal(err)
	}
	if len(arr) != 1 || arr[0].Message != "second" {
		t.Fatalf("unexpected json export: %#v", arr)
	}
}

func TestRingConcurrentWriteAndQuery(t *testing.T) {
	InitLogger(Config{Level: "info", Format: "text", Output: "stderr", RingCapacity: 50})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 30; i++ {
				Info("concurrent", "component", "worker", "g", id, "i", i)
				_, _ = QueryLogs(LogQuery{Limit: 10})
			}
		}(g)
	}
	wg.Wait()

	count, capVal, seq := RingStats()
	if count != 50 || capVal != 50 || seq != 240 {
		t.Fatalf("unexpected concurrent stats: count=%d cap=%d seq=%d", count, capVal, seq)
	}
}

func TestPrettyTextHandlerEnabledRespectsInfoLevel(t *testing.T) {
	var buf bytes.Buffer
	h := &prettyTextHandler{
		writer: &buf,
		opts:   &slog.HandlerOptions{Level: slog.LevelInfo},
	}
	if h.Enabled(t.Context(), slog.LevelDebug) {
		t.Fatal("expected prettyTextHandler at LevelInfo to disable LevelDebug")
	}
	if !h.Enabled(t.Context(), slog.LevelInfo) {
		t.Fatal("expected prettyTextHandler at LevelInfo to enable LevelInfo")
	}
	if !h.Enabled(t.Context(), slog.LevelWarn) {
		t.Fatal("expected prettyTextHandler at LevelInfo to enable LevelWarn")
	}
}

func TestRingRedactsHTTPHeadersURLValuesSlicesAndCamelCaseAndCompoundQueryParams(t *testing.T) {
	InitLogger(Config{Level: "debug", Format: "text", Output: "stderr", RingCapacity: 20})

	hdr := http.Header{
		"Authorization": {"Bearer header-secret"},
		"X-Trace":       {"trace-1 Bearer inline-tok"},
	}
	qp := url.Values{
		"access_token": {"q-access"},
		"tag":          {"ok", "sk-123456"},
	}
	events := []map[string]any{
		{"clientSecret": "ev-secret", "label": "safe"},
	}
	items := []map[string]string{
		{"dbPassword": "ev-password", "role": "reader"},
	}

	Info(
		"oauth https://app.example.com/cb?access_token=at123&refresh_token=rt456&client_secret=cs789&password=pw1&passwd=pw2&prompt_tokens=10&sort_key=asc",
		"component", "oauth",
		"headers", hdr,
		"query", qp,
		"events", events,
		"items", items,
		"accessToken", "camel-access",
		"clientSecret", "camel-secret",
		"privateKey", "camel-priv",
		"dbPassword", "camel-pw",
		"promptTokens", 99,
		"totalTokens", 199,
		"authorName", "carol",
	)

	// Mutate caller-owned structures after logging; ring entry must stay isolated.
	hdr.Set("X-Trace", "mutated-after-log")
	qp.Set("tag", "mutated-tag")
	events[0]["label"] = "mutated-label"

	entries, _ := QueryLogs(LogQuery{Component: "oauth"})
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	raw, err := json.Marshal(entries[0])
	if err != nil {
		t.Fatal(err)
	}
	serialized := string(raw)

	for _, secret := range []string{
		"header-secret", "inline-tok", "q-access", "sk-123456",
		"ev-secret", "ev-password", "at123", "rt456", "cs789", "pw1", "pw2",
		"camel-access", "camel-secret", "camel-priv", "camel-pw",
		"mutated-after-log", "mutated-tag", "mutated-label",
	} {
		if strings.Contains(serialized, secret) {
			t.Fatalf("secret or mutated value %q leaked in ring entry: %s", secret, serialized)
		}
	}

	// Non-sensitive camelCase & query params must remain intact.
	if entries[0].Attrs["promptTokens"] != int64(99) || entries[0].Attrs["totalTokens"] != int64(199) {
		t.Fatalf("camelCase token counts wrongly redacted: %#v", entries[0].Attrs)
	}
	if entries[0].Attrs["authorName"] != "carol" {
		t.Fatalf("authorName wrongly redacted: %#v", entries[0].Attrs)
	}
	if !strings.Contains(entries[0].Message, "prompt_tokens=10") || !strings.Contains(entries[0].Message, "sort_key=asc") {
		t.Fatalf("benign query params wrongly redacted: %s", entries[0].Message)
	}
}
