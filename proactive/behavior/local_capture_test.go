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

func TestLocalFocusCapturerOwnFocusScopeBoundary(t *testing.T) {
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
			{AppID: "code", Window: "secret-repo/main.go"},       // third-party -> MUST NOT be captured under own_focus
			{AppID: "firefox", Window: "LuckyAgent PR #66"},       // third-party -> MUST NOT be captured under own_focus
			{AppID: "luckyagent-desktop", Window: "Chat"},         // own window -> MUST be captured under own_focus
		},
	}

	cap := NewLocalFocusCapturer(collector, store, provider, LocalCaptureConfig{
		ScopeID:  "user-1",
		DeviceID: "local",
		Interval: 10 * time.Millisecond,
	})

	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := collector.AuthorizeDevice(ctx, "user-1", SourceOwnFocus, "local", now); err != nil {
		t.Fatalf("AuthorizeDevice own_focus: %v", err)
	}

	if ok, err := cap.Step(ctx, now.Add(time.Second)); err != nil || ok {
		t.Fatalf("third-party code window under own_focus = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := cap.Step(ctx, now.Add(2*time.Second)); err != nil || ok {
		t.Fatalf("third-party firefox window under own_focus = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := cap.Step(ctx, now.Add(3*time.Second)); err != nil || !ok {
		t.Fatalf("own window under own_focus = (%v, %v), want (true, nil)", ok, err)
	}

	batch, err := store.Seal(ctx, "user-1", 1, now.Add(4*time.Second))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if len(batch.EventIDs) != 1 || batch.Source != string(SourceOwnFocus) {
		t.Fatalf("expected 1 own_focus event, got %+v", batch)
	}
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

	// 2. Authorize foreground_app + window_title -> third-party apps allowed, sensitive dropped, dedup applied.
	if _, err := collector.AuthorizeDevice(ctx, "user-1", SourceForegroundApp, "local", now); err != nil {
		t.Fatalf("AuthorizeDevice foreground_app: %v", err)
	}
	if _, err := collector.AuthorizeDevice(ctx, "user-1", SourceWindowTitle, "local", now); err != nil {
		t.Fatalf("AuthorizeDevice window_title: %v", err)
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

	// 3. Pause both sources -> stops sampling.
	if _, _, err := collector.PauseDevice(ctx, "user-1", SourceForegroundApp, "local", now.Add(5*time.Second)); err != nil {
		t.Fatalf("PauseDevice foreground_app: %v", err)
	}
	if _, _, err := collector.PauseDevice(ctx, "user-1", SourceWindowTitle, "local", now.Add(5*time.Second)); err != nil {
		t.Fatalf("PauseDevice window_title: %v", err)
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

func TestLocalFocusCapturerForegroundAppWithoutWindowTitle(t *testing.T) {
	store, err := Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	collector, err := NewCollector(store, &Filter{}, nil, time.Hour)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := collector.AuthorizeDevice(ctx, "user-1", SourceForegroundApp, "local", now); err != nil {
		t.Fatalf("AuthorizeDevice: %v", err)
	}

	provider := &stubFocusProvider{
		samples: []FocusSample{{AppID: "code", Window: "PRIVATE-TITLE.txt"}},
	}
	cap := NewLocalFocusCapturer(collector, store, provider, LocalCaptureConfig{
		ScopeID:  "user-1",
		DeviceID: "local",
	})

	if ok, err := cap.Step(ctx, now.Add(time.Second)); err != nil || !ok {
		t.Fatalf("Step = (%v, %v), want (true, nil)", ok, err)
	}

	var storedSource, storedSummary string
	err = store.db.QueryRowContext(ctx, `SELECT source, summary FROM behavior_events ORDER BY rowid DESC LIMIT 1`).Scan(&storedSource, &storedSummary)
	if err != nil {
		t.Fatalf("query event: %v", err)
	}
	if storedSource != string(SourceForegroundApp) || storedSummary != "Active app code" {
		t.Fatalf("window title leaked without grant: source=%q summary=%q", storedSource, storedSummary)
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
		samples: []FocusSample{{AppID: "luckyagent", Window: "Main"}},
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

func TestLocalFocusCapturerActivityEpisodeDwellAndSwitch(t *testing.T) {
	store, err := Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	collector, err := NewCollector(store, &Filter{}, nil, time.Hour)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	t0 := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	if _, err := collector.AuthorizeDevice(context.Background(), "user-1", SourceForegroundApp, "local", t0); err != nil {
		t.Fatalf("AuthorizeDevice: %v", err)
	}
	if _, err := collector.AuthorizeDevice(context.Background(), "user-1", SourceWindowTitle, "local", t0); err != nil {
		t.Fatalf("AuthorizeDevice title: %v", err)
	}

	provider := &stubFocusProvider{
		samples: []FocusSample{
			{AppID: "zed", Window: "main.go"},
			{AppID: "zed", Window: "main.go"},
			{AppID: "zed", Window: "main.go"},
			{AppID: "firefox", Window: "Video Stream"},
		},
	}
	cap := NewLocalFocusCapturer(collector, store, provider, LocalCaptureConfig{
		ScopeID:  "user-1",
		DeviceID: "local",
		Interval: 5 * time.Second,
	})

	// t0: starts Zed episode
	ok, err := cap.Step(context.Background(), t0)
	if err != nil || !ok {
		t.Fatalf("step 0: ok=%v err=%v", ok, err)
	}
	// t0+12s: dwelling on Zed updates duration without creating a duplicate row
	ok, err = cap.Step(context.Background(), t0.Add(12*time.Second))
	if err != nil || ok {
		t.Fatalf("step 1 dwell should not create new row: ok=%v err=%v", ok, err)
	}
	// t0+20s: still dwelling
	ok, err = cap.Step(context.Background(), t0.Add(20*time.Second))
	if err != nil || ok {
		t.Fatalf("step 2 dwell: ok=%v err=%v", ok, err)
	}
	// t0+25s: switches to firefox -> finalizes Zed at 25s and starts firefox
	ok, err = cap.Step(context.Background(), t0.Add(25*time.Second))
	if err != nil || !ok {
		t.Fatalf("step 3 switch: ok=%v err=%v", ok, err)
	}

	rows, err := store.db.Query(`
		SELECT app_id, activity_state, duration_sec FROM behavior_events
		WHERE scope_id = 'user-1' ORDER BY started_at ASC`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	type rec struct {
		app   string
		state string
		dur   int64
	}
	var got []rec
	for rows.Next() {
		var r rec
		if err := rows.Scan(&r.app, &r.state, &r.dur); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 episodes (no fake dwell duplicates), got %d: %+v", len(got), got)
	}
	if got[0].app != "zed" || got[0].state != ActivityForegroundDwell || got[0].dur != 25 {
		t.Fatalf("unexpected zed episode: %+v", got[0])
	}
	if got[1].app != "firefox" || got[1].state != ActivityActive || got[1].dur != 0 {
		t.Fatalf("unexpected firefox episode: %+v", got[1])
	}
}
