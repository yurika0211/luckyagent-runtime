package behavior

import (
	"context"
	"errors"
	"fmt"
	"github.com/yurika0211/luckyagent-runtime/middleware"
	"github.com/yurika0211/luckyagent-runtime/resilience"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/provider"
)

type publishProbeFunc func(context.Context, BehaviorBatch) (IntentSnapshot, error)

func (f publishProbeFunc) Recognize(ctx context.Context, b BehaviorBatch) (IntentSnapshot, error) {
	return f(ctx, b)
}
func gateController(t *testing.T, s *Store, scope string, m Model, now *time.Time, limit int) *Controller {
	t.Helper()
	size, conc := 1, 1
	ttl := time.Hour
	c, err := NewController(s, Settings{Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &ttl, TaskValidity: &ttl, DailyTokenLimit: &limit, BackgroundMaxConcurrency: &conc}, m, nil, scope)
	if err != nil {
		t.Fatal(err)
	}
	c.now = func() time.Time { return *now }
	c.SetReservation(3, 7)
	return c
}
func gateSeed(t *testing.T, s *Store, scope string, now time.Time, count int) {
	t.Helper()
	ctx := context.Background()
	if err := s.SetUpload(ctx, scope, true, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := s.SetDeviceGrant(ctx, scope, "own_focus", "local", 1, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < count; i++ {
		sealN(t, s, scope, 1, 1, now.Add(time.Duration(i-count)*time.Second))
	}
}
func gateTick(t *testing.T, c *Controller, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := c.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
func gateTokens(t *testing.T, s *Store, scope string) int {
	t.Helper()
	var v int
	if err := s.db.QueryRow("SELECT coalesce(sum(tokens),0) FROM behavior_budget WHERE scope_id=?", scope).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestPublishAdmissionHTTPRestart(t *testing.T) {
	file := filepath.Join(t.TempDir(), "gate.db")
	s, err := Open(file)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2030, 3, 4, 14, 0, 0, 0, time.UTC)
	gateSeed(t, s, "a", now, 5)
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(401)
		} else {
			w.Header().Set("Retry-After", "180")
			w.WriteHeader(429)
		}
		fmt.Fprint(w, "sensitive-test-marker")
	}))
	defer server.Close()
	chat := provider.NewOpenAIProvider(provider.Config{LlmProvider: provider.LlmProvider{BaseURL: server.URL, Model: "test", APIKey: "synthetic"}})
	c := gateController(t, s, "a", &ProviderModel{Provider: chat, Store: s, IntentValid: time.Hour}, &now, 1000)
	gateTick(t, c, 4)
	if calls.Load() != 1 {
		_ = s.Close()
		t.Fatalf("401 attempts: got %d want 1", calls.Load())
	}
	if st := c.PublishStats(); st.HTTPAttempts != 1 || st.ModelCalls != 1 || st.Backoffs != 1 || st.Skipped != 3 || !strings.Contains(c.LastError().Error(), "(auth)") {
		t.Fatalf("bad auth totals: %+v", st)
	}
	if gateTokens(t, s, "a") != 0 {
		t.Fatal("reservation leaked")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c = gateController(t, s, "a", &ProviderModel{Provider: chat, Store: s, IntentValid: time.Hour}, &now, 1000)
	gateTick(t, c, 2)
	if calls.Load() != 1 {
		t.Fatal("lost cooldown on restart")
	}
	now = now.Add(time.Minute)
	gateTick(t, c, 2)
	if calls.Load() != 2 {
		t.Fatalf("expected one probe: %d", calls.Load())
	}
	now = now.Add(179 * time.Second)
	gateTick(t, c, 2)
	if calls.Load() != 2 {
		t.Fatal("ignored Retry-After")
	}
	now = now.Add(time.Second)
	gateTick(t, c, 1)
	if calls.Load() != 3 {
		t.Fatalf("missing bounded recovery probe: %d", calls.Load())
	}
}

func TestPublishAdmissionBudgetAndIsolation(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2030, 3, 4, 23, 59, 50, 0, time.UTC)
	gateSeed(t, s, "limited", now, 3)
	gateSeed(t, s, "valid", now, 1)
	calls := 0
	m := publishProbeFunc(func(ctx context.Context, b BehaviorBatch) (IntentSnapshot, error) {
		calls++
		return freshSnap(fmt.Sprintf("snap-%d", calls), now), nil
	})
	a := gateController(t, s, "limited", m, &now, 50)
	b := gateController(t, s, "valid", m, &now, 50)
	ok, err := s.TryConsumeBudget(ctx, "limited", 50, 50, now)
	if !ok || err != nil {
		t.Fatal("seed", err)
	}
	gateTick(t, a, 6)
	if st := a.PublishStats(); st.ModelCalls != 0 || st.Skipped != 5 || st.Backoffs != 1 || st.Considered != 1 || st.HTTPAttempts != 0 || calls != 0 {
		t.Fatalf("expected a single refusal, %+v calls=%d", st, calls)
	}
	gateTick(t, b, 1)
	if calls != 1 || b.PublishStats().Published != 1 {
		t.Fatal("unrelated scope suppressed")
	}
	now = now.Add(11 * time.Second)
	gateTick(t, a, 1)
	if st := a.PublishStats(); st.Recoveries != 1 || st.Probes != 1 || st.Published != 1 || calls != 2 || gateTokens(t, s, "limited") != 60 {
		t.Fatalf("wrong budget after reset: %+v calls=%d", st, calls)
	}
	if items, err := s.SealedBatches(ctx, "limited"); err != nil || len(items) != 2 {
		t.Fatalf("lost backlog: %d %v", len(items), err)
	}
}

func TestPublishAdmissionLeaseAndCancel(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	a, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	now := time.Date(2030, 3, 4, 14, 0, 0, 0, time.UTC)
	gateSeed(t, a, "shared", now, 3)
	called := make(chan struct{})
	var n atomic.Int64
	m := publishProbeFunc(func(ctx context.Context, b BehaviorBatch) (IntentSnapshot, error) {
		if n.Add(1) != 1 {
			return IntentSnapshot{}, errors.New("duplicate")
		}
		close(called)
		<-ctx.Done()
		return IntentSnapshot{}, ctx.Err()
	})
	c1 := gateController(t, a, "shared", m, &now, 200)
	c2 := gateController(t, b, "shared", m, &now, 200)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c1.RunOnce(ctx) }()
	select {
	case <-called:
	case <-ctx.Done():
		t.Fatal("start timeout")
	}
	gateTick(t, c2, 1)
	if gateTokens(t, a, "shared") != 10 || n.Load() != 1 {
		t.Fatal("duplicate call or reservation")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation lost", err)
	}
	if gateTokens(t, a, "shared") != 0 || c1.PublishStats().Backoffs != 0 {
		t.Fatal("cancellation leaked reservation or caused cooldown")
	}
	if err := a.SetUpload(context.Background(), "shared", false, utc(now)); err != nil {
		t.Fatal(err)
	}
	gateTick(t, c2, 2)
	if n.Load() != 1 || gateTokens(t, a, "shared") != 0 {
		t.Fatal("upload disabled")
	}
}

func TestPublishAdmissionOpenCircuit(t *testing.T) {
	s := openTestStore(t)
	now := time.Date(2030, 3, 4, 14, 0, 0, 0, time.UTC)
	gateSeed(t, s, "open", now, 4)
	transport := &recordingProvider{}
	breaker := middleware.NewCircuitBreakerMiddleware(resilience.CircuitBreakerConfig{FailureThreshold: 1, Timeout: time.Hour, HalfOpenMaxReqs: 1})
	breaker.CircuitBreaker().RecordFailure()
	chain := middleware.NewChain()
	chain.Use(breaker)
	c := gateController(t, s, "open", &ProviderModel{Provider: middleware.NewMiddlewareProvider(transport, chain), Store: s}, &now, 1000)
	gateTick(t, c, 12)
	if st := c.PublishStats(); st.ModelCalls != 1 || st.HTTPAttempts != 0 || transport.calls != 0 || st.Skipped != 11 || gateTokens(t, s, "open") != 0 {
		t.Fatalf("open circuit for one pass: %+v calls %d", st, transport.calls)
	}
	if err := c.LastError(); err == nil || !strings.Contains(err.Error(), "circuit") {
		t.Fatal("not classified", err)
	}
}

func TestPublishAdmissionLongOutage(t *testing.T) {
	c := &Controller{}
	now := time.Date(2030, 3, 4, 14, 0, 0, 0, time.UTC)
	c.now = func() time.Time { return now }
	g := publishGate{}
	for i := 0; i < 20; i++ {
		c.block(&g, "auth", 0)
		if delay := time.Unix(0, g.next).Sub(now); delay != min(15*time.Minute, time.Minute<<i) {
			t.Fatalf("step %d delay %v", i, delay)
		}
		now = time.Unix(0, g.next)
	}
	if got := publishFailure(fmt.Errorf("wrapped: %w", errors.New("all providers in fallback chain are unavailable")), 0); got != "unavailable" {
		t.Fatal(got)
	}
}
