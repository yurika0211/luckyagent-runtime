package metrics

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func testLedger(t testing.TB, path string, limit int64) *UsageLedger {
	t.Helper()
	l, err := OpenUsageLedger(path, limit)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func appendUsage(t testing.TB, l *UsageLedger, id string, tokens int64) {
	t.Helper()
	err := l.Append(UsageRecord{
		ID: id, Timestamp: time.Unix(1700000000, 0), SessionID: "fixture", PromptTokens: tokens,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func checkUsage(t *testing.T, l *UsageLedger, count, tokens int64) {
	t.Helper()
	got := l.QueryInsights(UsageInsightsQuery{Window: "all", SessionID: "fixture"})
	if got.Stale {
		t.Error("unexpected stale snapshot")
	}
	if got.Totals.Requests != count || got.Totals.TotalTokens != tokens {
		t.Errorf("requests/tokens = %d/%d, want %d/%d", got.Totals.Requests, got.Totals.TotalTokens, count, tokens)
	}
}

func TestUsageLedgerLiveInstances(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	reader := testLedger(t, path, 0)
	writer := testLedger(t, path, 0)
	checkUsage(t, reader, 0, 0)
	appendUsage(t, writer, "first", 120)
	checkUsage(t, reader, 1, 120)
	appendUsage(t, writer, "second", 300)
	checkUsage(t, reader, 2, 420)
	checkUsage(t, reader, 2, 420)
	appendUsage(t, reader, "third", 30)
	checkUsage(t, writer, 3, 450)
	reopened := testLedger(t, path, 0)
	appendUsage(t, reopened, "second", 300)
	checkUsage(t, reopened, 3, 450)
}

func TestUsageLedgerLiveRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	a, b := testLedger(t, path, 1), testLedger(t, path, 1)
	appendUsage(t, a, "first", 1)
	appendUsage(t, b, "second", 2) // b opened before first append, but must rotate it.
	if _, err := os.Stat(path + ".1"); err != nil {
		t.Errorf("backup missing after second append: %v", err)
	}
	appendUsage(t, a, "third", 4)
	appendUsage(t, b, "second", 2) // replay from .1 must not trigger rotation
	for _, l := range []*UsageLedger{a, b, testLedger(t, path, 1)} {
		checkUsage(t, l, 2, 6)
	}
}

func TestUsageLedgerOtherProcess(t *testing.T) {
	const worker = "LUCKY_TEST_USAGE_PROCESS"
	const name = "fixture.jsonl"
	if os.Getenv(worker) == "writer" {
		l := testLedger(t, name, 0)
		for i := 0; i < 24; i++ {
			appendUsage(t, l, fmt.Sprintf("shared-%d", i), 10)
		}
		appendUsage(t, l, "", 1) // different events can have identical timestamps and usage
		return
	}
	dir := t.TempDir()
	path := filepath.Join(dir, name)
	reader := testLedger(t, path, 0)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var workers []*exec.Cmd
	for i := 0; i < 2; i++ {
		cmd := exec.Command(exe, "-test.run=^TestUsageLedgerOtherProcess$")
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), worker+"=writer")
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		workers = append(workers, cmd)
	}
	for _, cmd := range workers {
		if err := cmd.Wait(); err != nil {
			t.Fatal(err)
		}
	}
	checkUsage(t, reader, 26, 242)
	checkUsage(t, testLedger(t, path, 0), 26, 242)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if n := bytes.Count(raw, []byte("\n")); n != 26 {
		t.Errorf("persisted %d rows, want 26", n)
	}
}

func TestUsageLedgerReplayIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	a, b := testLedger(t, path, 0), testLedger(t, path, 0)
	key := "run-v1-" + strings.Repeat("a", 32)
	appendUsage(t, a, key+"-partial", 2)
	appendUsage(t, b, key, 3)
	appendUsage(t, a, "other-partial", 4)
	appendUsage(t, b, "other", 8)
	appendUsage(t, a, "", 16)
	appendUsage(t, b, "", 16)
	checkUsage(t, a, 5, 46)
	checkUsage(t, testLedger(t, path, 0), 5, 46)
}

func writeFixture(t testing.TB, path, data string, flags int) {
	t.Helper()
	f, err := os.OpenFile(path, flags|os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(data)
	if closeErr := f.Close(); closeErr != nil || err != nil {
		t.Fatalf("write=%v, close=%v", err, closeErr)
	}
}

func TestUsageLedgerDamagedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	const start = "{\"session_id\":\"fixture\",\"total_tokens\":"
	writeFixture(t, path, start+"1}\n"+start, os.O_TRUNC)
	r := testLedger(t, path, 0)
	checkUsage(t, r, 1, 1)
	if _, err := os.Stat(path + ".lock"); !os.IsNotExist(err) {
		t.Fatal("read-only access should not create lock files")
	}
	writeFixture(t, path, "2}\n{invalid}\n"+strings.Repeat("x", usageScannerMaxLineBytes+10)+"\n"+start+"4}", os.O_APPEND)
	checkUsage(t, r, 3, 7)
	appendUsage(t, r, "after-legacy", 8)
	writeFixture(t, path, start, os.O_APPEND) // crashed mid-write
	appendUsage(t, r, "after-crash", 16)
	checkUsage(t, r, 5, 31)
	checkUsage(t, testLedger(t, path, 0), 5, 31)
}

func TestUsageLedgerReplaceAndRecover(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	const start = "{\"session_id\":\"fixture\",\"total_tokens\":"
	writeFixture(t, path, start+"3}\n", os.O_TRUNC)
	l := testLedger(t, path, 0)
	old, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	writeFixture(t, path+".new", start+"4}\n", os.O_TRUNC)
	if err := os.Chtimes(path+".new", old.ModTime(), old.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
	checkUsage(t, l, 1, 4) // same size and mtime, new file identity
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	checkUsage(t, l, 1, 4) // interrupted rotation
	appendUsage(t, testLedger(t, path, 0), "new", 8)
	checkUsage(t, l, 2, 12)
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	checkUsage(t, l, 1, 4)
	if err := os.Rename(path+".1", path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path+".1", 0o700); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, path, start+"9}\n", os.O_APPEND)
	if got := l.QueryInsights(UsageInsightsQuery{Window: "all"}); !got.Stale || got.Totals.TotalTokens != 4 {
		t.Errorf("refresh failure: stale=%v, total=%d", got.Stale, got.Totals.TotalTokens)
	}
	if err := l.Append(UsageRecord{ID: "must-fail"}); err == nil {
		t.Fatal("append proceeded with stale snapshot")
	}
	if err := os.Remove(path + ".1"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".old", path+".1"); err != nil {
		t.Fatal(err)
	}
	checkUsage(t, l, 2, 13)
}

func TestUsageLedgerRacingWriters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	reader := testLedger(t, path, 0)
	const n = 40
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		w := testLedger(t, path, 0)
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < n; j++ {
				if err := w.Append(UsageRecord{ID: fmt.Sprint(j), SessionID: "fixture", TotalTokens: 2}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	close(start)
	var last int64
	for i := 0; i < n; i++ {
		got := reader.QueryInsights(UsageInsightsQuery{Window: "all"})
		if got.Stale || got.Totals.Requests < last || got.Totals.Requests > n || got.Totals.TotalTokens != 2*got.Totals.Requests {
			t.Errorf("inconsistent concurrent snapshot: stale=%v, requests=%d, tokens=%d", got.Stale, got.Totals.Requests, got.Totals.TotalTokens)
		}
		last = got.Totals.Requests
	}
	wg.Wait()
	checkUsage(t, reader, n, 2*n)
	checkUsage(t, testLedger(t, path, 0), n, 2*n)
}

func TestUsageLedgerIncrementalRefresh(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	w := testLedger(t, path, 0)
	appendUsage(t, w, "one", 1)
	r := testLedger(t, path, 0)
	if next, _, err := r.readChanges(); err != nil || next != nil {
		t.Fatalf("unchanged file required a reload: %v", err)
	}
	appendUsage(t, w, "two", 2)
	next, tail, err := r.readChanges()
	if err != nil || !tail || len(next.records) != 1 || next.records[0].ID != "two" {
		t.Fatalf("expected only the newly appended row, tail=%v err=%v", tail, err)
	}
	checkUsage(t, r, 2, 3)
}

// Measure just the disk refresh needed before aggregation, not the O(n)
// grouping of the matching rows that every QueryInsights must still do.
func BenchmarkUsageLedgerRefresh(b *testing.B) {
	for _, mode := range []string{"unchanged", "one-row", "reopen"} {
		b.Run(mode, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "usage.jsonl")
			var rows strings.Builder
			for i := 0; i < 10000; i++ {
				fmt.Fprintf(&rows, "{\"id\":\"r-%d\",\"session_id\":\"fixture\",\"total_tokens\":10}\n", i)
			}
			writeFixture(b, path, rows.String(), os.O_TRUNC)
			l := testLedger(b, path, 0)
			appendUsage(b, l, "initial", 1)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if mode == "reopen" {
					testLedger(b, path, 0)
					continue
				}
				if mode == "one-row" {
					writeFixture(b, path, "{\"total_tokens\":1}\n", os.O_APPEND)
				}
				if err := l.refreshForRead(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
