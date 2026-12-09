package behavior

import (
	"context"
	"sync"
	"testing"
	"time"
)

type stubFocusProvider struct {
	mu      sync.Mutex
	samples []FocusSample
	idx     int
	calls   int
}

func (p *stubFocusProvider) ActiveWindow(context.Context) (FocusSample, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if len(p.samples) == 0 {
		return FocusSample{}, false, nil
	}
	i := p.idx
	if i >= len(p.samples) {
		i = len(p.samples) - 1
	} else {
		p.idx++
	}
	return p.samples[i], true, nil
}

func TestLocalFocusCapturerGatingDedupAndFilter(t *testing.T) {
	store, err := Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	collector, err := NewCollector(store, &Filter{
		SensitiveApps: map[string]bool{"keepassxc": true},
	}, nil, time.Hour)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	provider := &stubFocusProvider{
		samples: []FocusSample{
			{AppID: "code", Window: "main.go"},
			{AppID: "code", Window: "main.go"}, // duplicate -> skipped
			{AppID: "keepassxc", Window: "vault"},
			{AppID: "firefox", Window: "LuckyAgent PR"},
		},
	}

	cap := NewLocalFocusCapturer(collector, store, provider, LocalCaptureConfig{
		ScopeID:  "user-1",
		DeviceID: "local",
		Source:   SourceOwnFocus,
		Interval: 10 * time.Millisecond,
	})

	ctx := context.Background()
	now := time.Now().UTC()

	// 1. Unauthorized: provider is not even called.
	ok, err := cap.Step(ctx, now)
	if err != nil || ok {
		t.Fatalf("unauthorized Step = (%v, %v), want (false, nil)", ok, err)
	}
	if provider.calls != 0 {
		t.Fatalf("provider called %d times while unauthorized", provider.calls)
	}

	// 2. Authorize -> first sample recorded, duplicate skipped, sensitive dropped, next recorded.
	if _, err := collector.AuthorizeDevice(ctx, "user-1", SourceOwnFocus, "local", now); err != nil {
		t.Fatalf("AuthorizeDevice: %v", err)
	}
	if ok, err := cap.Step(ctx, now.Add(time.Second)); err != nil || !ok {
		t.Fatalf("first Step = (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := cap.Step(ctx, now.Add(2*time.Second)); err != nil || ok {
		t.Fatalf("duplicate Step = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := cap.Step(ctx, now.Add(3*time.Second)); err != nil || ok {
		t.Fatalf("sensitive Step = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := cap.Step(ctx, now.Add(4*time.Second)); err != nil || !ok {
		t.Fatalf("fourth Step = (%v, %v), want (true, nil)", ok, err)
	}

	// 3. Pause -> stops sampling.
	if _, _, err := collector.PauseDevice(ctx, "user-1", SourceOwnFocus, "local", now.Add(5*time.Second)); err != nil {
		t.Fatalf("PauseDevice: %v", err)
	}
	callsBeforePause := provider.calls
	if ok, err := cap.Step(ctx, now.Add(6*time.Second)); err != nil || ok {
		t.Fatalf("paused Step = (%v, %v), want (false, nil)", ok, err)
	}
	if provider.calls != callsBeforePause {
		t.Fatalf("provider called while paused: before=%d after=%d", callsBeforePause, provider.calls)
	}

	// 4. Verify exactly 2 sanitized events persisted (code + firefox).
	batch, err := store.Seal(ctx, "user-1", 2, now.Add(7*time.Second))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if len(batch.EventIDs) != 2 {
		t.Fatalf("expected 2 sealed events, got %d (%+v)", len(batch.EventIDs), batch.EventIDs)
	}
}

func TestLocalFocusCapturerRunCancelRace(t *testing.T) {
	store, err := Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	collector, err := NewCollector(store, &Filter{}, nil, time.Hour)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	now := time.Now().UTC()
	if _, err := collector.AuthorizeDevice(context.Background(), "user-1", SourceOwnFocus, "local", now); err != nil {
		t.Fatalf("AuthorizeDevice: %v", err)
	}
	provider := &stubFocusProvider{
		samples: []FocusSample{{AppID: "terminal", Window: "bash"}},
	}
	cap := NewLocalFocusCapturer(collector, store, provider, LocalCaptureConfig{
		ScopeID:  "user-1",
		DeviceID: "local",
		Interval: 5 * time.Millisecond,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	cap.Run(ctx)

	if provider.calls == 0 {
		t.Fatal("expected Run to sample at least once")
	}
}
