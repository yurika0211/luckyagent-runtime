package metrics

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultMaxLedgerFileBytes = 10 * 1024 * 1024 // 10 MiB
	maxInMemoryUsageRecords   = 100000
	usageScannerMaxLineBytes  = 1024 * 1024
)

// UsageRecord captures token, latency, tool, and cost telemetry for one model invocation.
type UsageRecord struct {
	ID               string    `json:"id"`
	Timestamp        time.Time `json:"timestamp"`
	SessionID        string    `json:"session_id,omitempty"`
	AgentRole        string    `json:"agent_role,omitempty"`
	Provider         string    `json:"provider,omitempty"`
	Model            string    `json:"model,omitempty"`
	PromptTokens     int64     `json:"prompt_tokens,omitempty"`
	CompletionTokens int64     `json:"completion_tokens,omitempty"`
	CachedTokens     int64     `json:"cached_tokens,omitempty"`
	TotalTokens      int64     `json:"total_tokens,omitempty"`
	LatencyMS        int64     `json:"latency_ms,omitempty"`
	TTFTMS           int64     `json:"ttft_ms,omitempty"`
	ToolCalls        int       `json:"tool_calls,omitempty"`
	Error            bool      `json:"error,omitempty"`
	CostUSD          float64   `json:"cost_usd,omitempty"`
}

// UsageInsightsQuery filters and shapes a UsageInsightsReport.
type UsageInsightsQuery struct {
	Window    string     `json:"window,omitempty"`
	Since     *time.Time `json:"since,omitempty"`
	SessionID string     `json:"session_id,omitempty"`
	GroupBy   string     `json:"group_by,omitempty"`
}

// UsageBucket holds aggregated usage metrics for a group key.
type UsageBucket struct {
	Key              string  `json:"key"`
	Requests         int64   `json:"requests"`
	Errors           int64   `json:"errors"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CachedTokens     int64   `json:"cached_tokens"`
	TotalTokens      int64   `json:"total_tokens"`
	AvgLatencyMS     float64 `json:"avg_latency_ms"`
	AvgTTFTMS        float64 `json:"avg_ttft_ms"`
	CostUSD          float64 `json:"cost_usd"`
}

// UsageInsightsReport summarizes usage across totals, models, providers, timeline, and sessions.
type UsageInsightsReport struct {
	Stale       bool          `json:"stale,omitempty"` // A refresh failed; totals use the last complete snapshot.
	Window      string        `json:"window"`
	GeneratedAt time.Time     `json:"generated_at"`
	Totals      UsageBucket   `json:"totals"`
	ByModel     []UsageBucket `json:"by_model"`
	ByProvider  []UsageBucket `json:"by_provider"`
	Timeline    []UsageBucket `json:"timeline"`
	BySession   []UsageBucket `json:"by_session"`
}

// UsageLedger persists UsageRecords as bounded JSONL with mutex-safe append and aggregation.
type UsageLedger struct {
	mu           sync.Mutex
	path         string
	maxFileBytes int64
	usageSnapshot
}

// OpenUsageLedger opens or initializes a durable JSONL UsageLedger at path.
func OpenUsageLedger(path string, maxFileBytes int64) (*UsageLedger, error) {
	resolved, err := resolveLedgerPath(path)
	if err != nil {
		return nil, err
	}
	if maxFileBytes <= 0 {
		maxFileBytes = defaultMaxLedgerFileBytes
	}
	if err := os.MkdirAll(filepath.Dir(resolved), 0o700); err != nil {
		return nil, fmt.Errorf("create usage ledger dir: %w", err)
	}

	ledger := &UsageLedger{
		path:         resolved,
		maxFileBytes: maxFileBytes,
	}

	if err := ledger.refreshForRead(); err != nil {
		return nil, fmt.Errorf("read usage ledger: %w", err)
	}
	return ledger, nil
}

func resolveLedgerPath(path string) (string, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return "", fmt.Errorf("usage ledger path is required")
	}
	if trimmed == "~" || strings.HasPrefix(trimmed, "~/") || strings.HasPrefix(trimmed, `~\`) {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve home directory: %w", err)
		}
		if trimmed == "~" {
			trimmed = home
		} else {
			trimmed = filepath.Join(home, trimmed[2:])
		}
	}
	return filepath.Clean(trimmed), nil
}

// Append persists one record. An explicit ID is first-write-wins while
// retained in the bounded active + backup snapshot. Omit ID for independent events.
func (l *UsageLedger) Append(rec UsageRecord) error {
	if l == nil {
		return fmt.Errorf("nil usage ledger")
	}
	if rec.Timestamp.IsZero() {
		rec.Timestamp = time.Now().UTC()
	} else {
		rec.Timestamp = rec.Timestamp.UTC()
	}
	if rec.TotalTokens == 0 && (rec.PromptTokens > 0 || rec.CompletionTokens > 0) {
		rec.TotalTokens = rec.PromptTokens + rec.CompletionTokens
	}
	if strings.TrimSpace(rec.ID) == "" {
		rec.ID = "u-" + rand.Text()
	}

	raw, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal usage record: %w", err)
	}
	line := append(raw, '\n')

	if len(line) > usageScannerMaxLineBytes {
		return fmt.Errorf("usage record exceeds %d bytes", usageScannerMaxLineBytes)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	lock, err := l.acquire(true)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := l.refreshLocked(); err != nil {
		return err
	}
	if l.ids[usageID(rec.ID)] != 0 {
		return nil
	}
	size := int64(len(line))
	if l.unterminated {
		size++
	}
	if l.active != nil && l.active.Size() > 0 && l.active.Size()+size > l.maxFileBytes {
		if err := os.Rename(l.path, l.path+".1"); err != nil {
			return fmt.Errorf("rotate usage ledger: %w", err)
		}
		if err := l.refreshLocked(); err != nil {
			return err
		}
	}
	if l.unterminated {
		line = append([]byte{'\n'}, line...)
	}

	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("open usage ledger for append: %w", err)
	}
	_, writeErr := f.Write(line)
	info, statErr := f.Stat()
	closeErr := f.Close()
	if writeErr != nil {
		return fmt.Errorf("write usage record: %w", writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close usage ledger: %w", closeErr)
	}

	if statErr != nil {
		return fmt.Errorf("stat appended usage ledger: %w", statErr)
	}
	l.active, l.unterminated = info, false
	l.appendRecord(rec)
	return nil
}

// QueryInsights aggregates matching UsageRecords into totals, model, provider, timeline, and session buckets.
func (l *UsageLedger) QueryInsights(q UsageInsightsQuery) UsageInsightsReport {
	now := time.Now().UTC()
	windowLabel, windowCutoff, err := resolveUsageWindow(q.Window, q.Since, now)
	if err != nil {
		if q.Since != nil {
			windowLabel = "custom"
		} else {
			windowLabel = "all"
		}
		windowCutoff = nil
	}
	cutoff := maxTimePtr(windowCutoff, q.Since)

	l.mu.Lock()
	stale := l.refreshForRead() != nil
	// Published records are immutable, including when the retention window slides.
	snapshot := l.records
	l.mu.Unlock()

	sessionFilter := strings.TrimSpace(q.SessionID)
	filtered := make([]UsageRecord, 0, len(snapshot))
	var minTS, maxTS time.Time
	for _, rec := range snapshot {
		ts := rec.Timestamp.UTC()
		if cutoff != nil && ts.Before(*cutoff) {
			continue
		}
		if sessionFilter != "" && rec.SessionID != sessionFilter {
			continue
		}
		if minTS.IsZero() || ts.Before(minTS) {
			minTS = ts
		}
		if maxTS.IsZero() || ts.After(maxTS) {
			maxTS = ts
		}
		filtered = append(filtered, rec)
	}

	hourlyTimeline := shouldUseHourlyTimeline(windowLabel, q.GroupBy, cutoff, now, minTS, maxTS)

	totals := newBucketAccumulator("total")
	byModel := make(map[string]*bucketAccumulator)
	byProvider := make(map[string]*bucketAccumulator)
	bySession := make(map[string]*bucketAccumulator)
	timeline := make(map[string]*bucketAccumulator)

	for _, rec := range filtered {
		totals.add(rec)

		modelKey := fallbackBucketKey(rec.Model, "unknown")
		getAcc(byModel, modelKey).add(rec)

		providerKey := fallbackBucketKey(rec.Provider, "unknown")
		getAcc(byProvider, providerKey).add(rec)

		sessionKey := fallbackBucketKey(rec.SessionID, "unknown")
		getAcc(bySession, sessionKey).add(rec)

		ts := rec.Timestamp.UTC()
		var timeKey string
		if hourlyTimeline {
			timeKey = ts.Truncate(time.Hour).Format("2006-01-02T15:00:00Z")
		} else {
			timeKey = ts.Format("2006-01-02")
		}
		getAcc(timeline, timeKey).add(rec)
	}

	return UsageInsightsReport{
		Stale:       stale,
		Window:      windowLabel,
		GeneratedAt: now,
		Totals:      totals.finalize(),
		ByModel:     finalizeSortedBuckets(byModel, false),
		ByProvider:  finalizeSortedBuckets(byProvider, false),
		Timeline:    finalizeSortedBuckets(timeline, true),
		BySession:   finalizeSortedBuckets(bySession, false),
	}
}

// ValidateUsageWindow validates a usage insights window string.
func ValidateUsageWindow(window string) error {
	_, _, err := resolveUsageWindow(window, nil, time.Now().UTC())
	return err
}

func resolveUsageWindow(window string, since *time.Time, now time.Time) (string, *time.Time, error) {
	w := strings.ToLower(strings.TrimSpace(window))
	switch w {
	case "":
		if since != nil {
			return "custom", nil, nil
		}
		return "all", nil, nil
	case "all":
		return "all", nil, nil
	case "qtr", "quarter":
		t := now.Add(-90 * 24 * time.Hour)
		return "qtr", &t, nil
	}
	if strings.HasSuffix(w, "w") {
		if weeks, err := strconv.Atoi(strings.TrimSuffix(w, "w")); err == nil && weeks > 0 {
			t := now.Add(-time.Duration(weeks) * 7 * 24 * time.Hour)
			return w, &t, nil
		}
	}
	if strings.HasSuffix(w, "d") {
		if days, err := strconv.Atoi(strings.TrimSuffix(w, "d")); err == nil && days > 0 {
			t := now.Add(-time.Duration(days) * 24 * time.Hour)
			return w, &t, nil
		}
	}
	if dur, err := time.ParseDuration(w); err == nil && dur > 0 {
		t := now.Add(-dur)
		return w, &t, nil
	}
	return "", nil, fmt.Errorf("invalid usage window %q", window)
}

func maxTimePtr(a, b *time.Time) *time.Time {
	if a == nil && b == nil {
		return nil
	}
	if a == nil {
		t := b.UTC()
		return &t
	}
	if b == nil {
		t := a.UTC()
		return &t
	}
	au, bu := a.UTC(), b.UTC()
	if bu.After(au) {
		return &bu
	}
	return &au
}

func shouldUseHourlyTimeline(window, groupBy string, cutoff *time.Time, now, minTS, maxTS time.Time) bool {
	switch strings.ToLower(strings.TrimSpace(groupBy)) {
	case "hour", "hourly":
		return true
	case "day", "daily":
		return false
	}
	switch window {
	case "1h", "24h", "1d":
		return true
	case "7d", "30d":
		return false
	}
	if cutoff != nil {
		return now.Sub(*cutoff) <= 48*time.Hour
	}
	if !minTS.IsZero() && !maxTS.IsZero() {
		return maxTS.Sub(minTS) <= 48*time.Hour
	}
	return false
}

func fallbackBucketKey(v, fallback string) string {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return fallback
	}
	return trimmed
}

type bucketAccumulator struct {
	bucket       UsageBucket
	latencySum   int64
	latencyCount int64
	ttftSum      int64
	ttftCount    int64
}

func newBucketAccumulator(key string) *bucketAccumulator {
	return &bucketAccumulator{
		bucket: UsageBucket{Key: key},
	}
}

func getAcc(m map[string]*bucketAccumulator, key string) *bucketAccumulator {
	if acc, ok := m[key]; ok {
		return acc
	}
	acc := newBucketAccumulator(key)
	m[key] = acc
	return acc
}

func (a *bucketAccumulator) add(rec UsageRecord) {
	a.bucket.Requests++
	if rec.Error {
		a.bucket.Errors++
	}
	a.bucket.PromptTokens += rec.PromptTokens
	a.bucket.CompletionTokens += rec.CompletionTokens
	a.bucket.CachedTokens += rec.CachedTokens
	total := rec.TotalTokens
	if total == 0 && (rec.PromptTokens > 0 || rec.CompletionTokens > 0) {
		total = rec.PromptTokens + rec.CompletionTokens
	}
	a.bucket.TotalTokens += total
	a.bucket.CostUSD += rec.CostUSD
	if rec.LatencyMS > 0 {
		a.latencySum += rec.LatencyMS
		a.latencyCount++
	}
	if rec.TTFTMS > 0 {
		a.ttftSum += rec.TTFTMS
		a.ttftCount++
	}
}

func (a *bucketAccumulator) finalize() UsageBucket {
	out := a.bucket
	if a.latencyCount > 0 {
		out.AvgLatencyMS = float64(a.latencySum) / float64(a.latencyCount)
	}
	if a.ttftCount > 0 {
		out.AvgTTFTMS = float64(a.ttftSum) / float64(a.ttftCount)
	}
	return out
}

func finalizeSortedBuckets(m map[string]*bucketAccumulator, sortChrono bool) []UsageBucket {
	out := make([]UsageBucket, 0, len(m))
	for _, acc := range m {
		out = append(out, acc.finalize())
	}
	if sortChrono {
		sort.Slice(out, func(i, j int) bool {
			return out[i].Key < out[j].Key
		})
	} else {
		sort.Slice(out, func(i, j int) bool {
			if out[i].TotalTokens != out[j].TotalTokens {
				return out[i].TotalTokens > out[j].TotalTokens
			}
			if out[i].Requests != out[j].Requests {
				return out[i].Requests > out[j].Requests
			}
			return out[i].Key < out[j].Key
		})
	}
	return out
}
