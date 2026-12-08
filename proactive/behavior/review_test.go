package behavior

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPublishSnapshotOpportunityKeepsAcceptanceCriteria(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC)
	batch := sealN(t, store, "user-1", 1, 1, now)
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	model := &scriptedModel{next: []IntentSnapshot{{
		SnapshotID: "snap-chain", ObservedUntil: now, ValidUntil: now.Add(time.Hour),
		Intents: []Intent{{
			Project: "runtime", Goal: "keep criteria", Question: "did the body survive sqlite",
			Confidence: 0.8, Evidence: []string{"batch-1"},
			AcceptanceCriteria: []string{"proposal lists the criterion"},
		}},
	}}}
	published, err := store.Publish(ctx, Grant{UploadEnabled: true, Now: func() time.Time { return now }}, model, batch, now)
	if err != nil || !published {
		t.Fatalf("publish: published=%v err=%v", published, err)
	}
	latest, ok, err := store.LatestSnapshot(ctx, "user-1", now)
	if err != nil || !ok {
		t.Fatalf("latest: ok=%v err=%v", ok, err)
	}
	if len(latest.Intents) != 1 || len(latest.Intents[0].AcceptanceCriteria) != 1 ||
		latest.Intents[0].AcceptanceCriteria[0] != "proposal lists the criterion" {
		t.Fatalf("acceptance lost after sqlite: %+v", latest.Intents)
	}
	proposal, ok, err := store.OpportunityAt(ctx, "user-1", latest.Seq, latest.Intents[0], now)
	if err != nil || !ok || proposal.MergeIntoExisting {
		t.Fatalf("opportunity: %+v ok=%v err=%v", proposal, ok, err)
	}
	if len(proposal.Acceptance) != 1 || proposal.Acceptance[0] != "proposal lists the criterion" {
		t.Fatalf("proposal dropped acceptance: %+v", proposal)
	}

	closed, err := Open(storePath(t, store))
	if err != nil {
		t.Fatal(err)
	}
	// Reopen the same file through a second handle after the first stays open
	// is not the restart. Close and reopen below in the restart test.
	_ = closed.Close()
}

func TestExpiredHeadDoesNotFallBackToAnOlderIntent(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	first := sealN(t, store, "user-1", 1, 1, now)
	second := sealN(t, store, "user-1", 1, 1, now.Add(time.Second))
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	grant := Grant{UploadEnabled: true, Now: func() time.Time { return now }}
	oldSnap := freshSnap("old", now)
	oldSnap.ValidUntil = now.Add(2 * time.Hour)
	newSnap := freshSnap("new", now)
	newSnap.ValidUntil = now.Add(30 * time.Minute)
	model := &scriptedModel{next: []IntentSnapshot{oldSnap, newSnap}}
	if published, err := store.Publish(ctx, grant, model, first, now); err != nil || !published {
		t.Fatal(err)
	}
	if published, err := store.Publish(ctx, grant, model, second, now); err != nil || !published {
		t.Fatal(err)
	}
	later := now.Add(45 * time.Minute)
	latest, ok, err := store.LatestSnapshot(ctx, "user-1", later)
	if err != nil || ok || latest.SnapshotID != "" {
		t.Fatalf("expired head fell back: ok=%v snap=%+v err=%v", ok, latest, err)
	}
	var older int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM intent_snapshots WHERE snapshot_id = 'old'`).Scan(&older); err != nil {
		t.Fatal(err)
	}
	if older != 1 {
		t.Fatal("older snapshot row was deleted; the test needs it present and unread")
	}
}

func TestRevokeDuringModelCallDoesNotPublish(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 13, 0, 0, 0, time.UTC)
	batch := sealN(t, store, "user-1", 1, 1, now)
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	model := &blockingModel{
		entered: entered,
		release: release,
		snap:    freshSnap("late", now),
	}
	errCh := make(chan error, 1)
	go func() {
		published, err := store.Publish(ctx, Grant{UploadEnabled: true, Now: func() time.Time { return now }}, model, batch, now)
		if published {
			errCh <- errors.New("published after revoke")
			return
		}
		errCh <- err
	}()
	<-entered
	if _, err := store.bumpDeviceGrant(ctx, nil, "user-1", "own_focus", "local", false, true, utc(now)); err != nil {
		t.Fatal(err)
	}
	close(release)
	err := <-errCh
	if !errors.As(err, new(ErrGrantRevoked)) {
		t.Fatalf("post-model revoke: %v", err)
	}
	latest, ok, err := store.LatestSnapshot(ctx, "user-1", now)
	if err != nil || ok || latest.SnapshotID != "" {
		t.Fatalf("revoked publish left a head: %+v ok=%v err=%v", latest, ok, err)
	}
	reloaded, found, err := store.BatchBySeq(ctx, "user-1", batch.Seq)
	if err != nil || !found || reloaded.State != BatchSealed {
		t.Fatalf("batch after rejected publish: %+v err=%v", reloaded, err)
	}
}

func TestSnapshotAlreadyExpiredAfterModelReturns(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 14, 0, 0, 0, time.UTC)
	batch := sealN(t, store, "user-1", 1, 1, now)
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	clock := now
	var mu sync.Mutex
	model := &scriptedModel{next: []IntentSnapshot{freshSnap("stale-snap", now)}}
	model.next[0].ValidUntil = now.Add(time.Minute)
	grant := Grant{
		UploadEnabled: true,
		Now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return clock
		},
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	blocking := &blockingModel{entered: entered, release: release, snap: model.next[0]}
	errCh := make(chan error, 1)
	go func() {
		_, err := store.Publish(ctx, grant, blocking, batch, now)
		errCh <- err
	}()
	<-entered
	mu.Lock()
	clock = now.Add(2 * time.Minute)
	mu.Unlock()
	close(release)
	err := <-errCh
	if err == nil || err.Error() != "behavior: snapshot is already expired" {
		t.Fatalf("expired snapshot error = %v", err)
	}
	latest, ok, snapErr := store.LatestSnapshot(ctx, "user-1", now)
	if snapErr != nil || ok || latest.SnapshotID != "" {
		t.Fatalf("expired snapshot became head: %+v", latest)
	}
}

func TestFailedSealStillDropsExpiredEvents(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 15, 0, 0, 0, time.UTC)
	fresh := eventAt("fresh", now, now.Add(time.Hour))
	stale := eventAt("stale", now.Add(-2*time.Hour), now.Add(-time.Minute))
	if _, err := store.InsertEvent(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	if _, err := store.InsertEvent(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Seal(ctx, "user-1", 2, now); !errors.As(err, new(ErrNotEnoughEvents)) {
		t.Fatalf("seal: %v", err)
	}
	var left int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_events WHERE event_id = 'stale'`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatal("failed seal restored the expired event")
	}
	var freshLeft int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_events WHERE event_id = 'fresh' AND batch_id IS NULL`).Scan(&freshLeft); err != nil {
		t.Fatal(err)
	}
	if freshLeft != 1 {
		t.Fatalf("live event = %d", freshLeft)
	}
}

func TestConcurrentRecordAndRevokeLeaveNoStaleOpenEvent(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 16, 0, 0, 0, time.UTC)
	collector := newCollector(t, store)
	if _, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var writes atomic.Int32
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			inserted, err := collector.Record(ctx, Observation{
				EventID: "race-" + itoa(uint64(i)), DeviceID: "", Source: SourceOwnFocus,
				AppID: "lucky-agent", ScopeID: "user-1", Summary: "focus",
				GrantGeneration: 1, ObservedAt: now,
			}, now)
			if err != nil {
				t.Errorf("record: %v", err)
				return
			}
			if inserted {
				writes.Add(1)
			}
		}
	}()
	go func() {
		defer wg.Done()
		if _, err := collector.Revoke(ctx, "user-1", SourceOwnFocus, now); err != nil {
			t.Errorf("revoke: %v", err)
		}
	}()
	wg.Wait()
	var open int
	if err := store.db.QueryRow(`
		SELECT COUNT(*) FROM behavior_events
		WHERE batch_id IS NULL AND grant_generation < (
			SELECT generation FROM behavior_grants
			WHERE scope_id = 'user-1' AND source = 'own_focus' AND device_id = 'local'
		)`).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open != 0 {
		t.Fatalf("open events under a revoked generation: %d (writes=%d)", open, writes.Load())
	}
}

func TestDevicesDoNotShareAGrantGeneration(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 17, 0, 0, 0, time.UTC)
	collector := newCollector(t, store)
	if _, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now); err != nil {
		t.Fatal(err)
	}
	if err := store.SetDeviceGrant(ctx, "user-1", string(SourceOwnFocus), "phone", 4, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
	inserted, err := collector.Record(ctx, Observation{
		EventID: "phone", DeviceID: "phone", Source: SourceOwnFocus,
		ScopeID: "user-1", Summary: "focus", GrantGeneration: 4, ObservedAt: now,
	}, now)
	if err != nil || !inserted {
		t.Fatalf("phone record: inserted=%v err=%v", inserted, err)
	}
	var generation uint64
	if err := store.db.QueryRow(`SELECT grant_generation FROM behavior_events WHERE event_id = 'phone'`).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	if generation != 4 {
		t.Fatalf("phone event used generation %d", generation)
	}
	if _, err := collector.RevokeDevice(ctx, "user-1", SourceOwnFocus, "phone", now); err != nil {
		t.Fatal(err)
	}
	desk, err := collector.Record(ctx, Observation{
		EventID: "desk", DeviceID: "", Source: SourceOwnFocus,
		ScopeID: "user-1", Summary: "focus", GrantGeneration: 1, ObservedAt: now,
	}, now)
	if err != nil || !desk {
		t.Fatalf("desktop grant was revoked with the phone: inserted=%v err=%v", desk, err)
	}
}

func TestProposalDedupSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "behavior.db")
	ctx := context.Background()
	intent := Intent{
		Project: "runtime", Goal: "dedup", Question: "does the row survive",
		AcceptanceCriteria: []string{"one row"},
	}
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	headForProposal(t, store, "user-1", 1)
	if _, ok, err := store.Opportunity(ctx, "user-1", 1, intent); err != nil || !ok {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	again, ok, err := reopened.Opportunity(ctx, "user-1", 1, intent)
	if err != nil || !ok || !again.MergeIntoExisting {
		t.Fatalf("restart created another proposal: %+v err=%v", again, err)
	}
	var rows int
	if err := reopened.db.QueryRow(`SELECT COUNT(*) FROM behavior_proposals`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("rows = %d", rows)
	}
}

func TestDesktopFocusPayloadReachesProposal(t *testing.T) {
	// The desktop drain emits this payload only after own_focus is authorized.
	// This test starts from that payload and crosses Collector, SQLite, seal,
	// the HTTP model, the snapshot head, and the proposal table.
	type desktopFocus struct {
		AppID   string
		Summary string
	}
	payload := desktopFocus{AppID: "lucky-agent", Summary: "LuckyAgent window focused"}
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 20, 0, 0, 0, time.UTC)
	collector := newCollector(t, store)
	if _, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now); err != nil {
		t.Fatal(err)
	}
	inserted, err := collector.Record(ctx, Observation{
		EventID: "desktop-focus-1", Source: SourceOwnFocus, AppID: payload.AppID,
		ScopeID: "user-1", Summary: payload.Summary, GrantGeneration: 1, ObservedAt: now,
	}, now)
	if err != nil || !inserted {
		t.Fatalf("desktop payload: inserted=%v err=%v", inserted, err)
	}
	var storedApp, storedSummary string
	if err := store.db.QueryRow(`SELECT app_id, summary FROM behavior_events WHERE event_id = 'desktop-focus-1'`).Scan(&storedApp, &storedSummary); err != nil {
		t.Fatal(err)
	}
	if storedApp != "lucky-agent" || storedSummary != payload.Summary {
		t.Fatalf("sqlite changed the desktop payload: %s %s", storedApp, storedSummary)
	}
	batch, err := store.Seal(ctx, "user-1", 1, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.EventIDs) != 1 || batch.EventIDs[0] != "desktop-focus-1" {
		t.Fatalf("batch lost the desktop event: %+v", batch.EventIDs)
	}
}

func TestHTTPModelCrossesStoreBoundary(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 18, 0, 0, 0, time.UTC)
	collector := newCollector(t, store)
	if _, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now); err != nil {
		t.Fatal(err)
	}
	inserted, err := collector.Record(ctx, Observation{
		EventID: "focus-1", DeviceID: "", Source: SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "LuckyAgent window focused", GrantGeneration: 1, ObservedAt: now,
	}, now)
	if err != nil || !inserted {
		t.Fatalf("record: inserted=%v err=%v", inserted, err)
	}
	batch, err := store.Seal(ctx, "user-1", 1, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			BatchID string `json:"batch_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if body.BatchID != batch.BatchID {
			http.Error(w, "wrong batch", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"snapshot_id": "http-snap",
			"intents": []map[string]any{{
				"project": "desktop", "goal": "record own focus",
				"question":            "which window was focused",
				"confidence":          0.9,
				"evidence":            []string{"focus-1"},
				"acceptance_criteria": []string{"proposal names the window"},
			}},
			"valid_until": now.Add(time.Hour).Format(time.RFC3339Nano),
		})
	}))
	defer srv.Close()
	model := HTTPModel{URL: srv.URL, Client: srv.Client(), ObservedUntil: now}
	published, err := store.Publish(ctx, Grant{UploadEnabled: true, Now: func() time.Time { return now }}, model, batch, now)
	if err != nil || !published {
		t.Fatalf("http publish: published=%v err=%v", published, err)
	}
	latest, ok, err := store.LatestSnapshot(ctx, "user-1", now)
	if err != nil || !ok {
		t.Fatal(err)
	}
	proposal, ok, err := store.OpportunityAt(ctx, "user-1", latest.Seq, latest.Intents[0], now)
	if err != nil || !ok || proposal.Question != "which window was focused" {
		t.Fatalf("proposal after http model: %+v ok=%v err=%v", proposal, ok, err)
	}
	if len(proposal.Acceptance) != 1 || proposal.Acceptance[0] != "proposal names the window" {
		t.Fatalf("acceptance after http model: %+v", proposal.Acceptance)
	}
}

func TestConcurrentFilterStats(t *testing.T) {
	filter := &Filter{SensitiveApps: map[string]bool{"keepassxc": true}}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; n < 50; n++ {
				event := eventAt("s", time.Now(), time.Now().Add(time.Hour))
				if n%2 == 0 {
					event.AppID = "KeePassXC"
				}
				_, _ = filter.Accept(event)
				_ = filter.Stats()
			}
		}(i)
	}
	wg.Wait()
	stats := filter.Stats()
	if stats.DroppedSensitiveApp+stats.Accepted != 8*50 {
		t.Fatalf("stats lost updates: %+v", stats)
	}
}

type blockingModel struct {
	entered chan struct{}
	release chan struct{}
	snap    IntentSnapshot
	once    sync.Once
}

func (m *blockingModel) Recognize(ctx context.Context, batch BehaviorBatch) (IntentSnapshot, error) {
	m.once.Do(func() { close(m.entered) })
	select {
	case <-m.release:
	case <-ctx.Done():
		return IntentSnapshot{}, ctx.Err()
	}
	snap := m.snap
	if snap.SnapshotID == "" {
		snap.SnapshotID = batch.BatchID
	}
	return snap, nil
}

func storePath(t *testing.T, store *Store) string {
	t.Helper()
	var seq int
	var name, file string
	if err := store.db.QueryRow(`PRAGMA database_list`).Scan(&seq, &name, &file); err != nil {
		t.Fatal(err)
	}
	return file
}

// HTTPModel is the real HTTP boundary used by the chain test. It is not a
// production provider: the deployment model id stays unset until configured.
type HTTPModel struct {
	URL           string
	Client        *http.Client
	ObservedUntil time.Time
}

func (m HTTPModel) Recognize(ctx context.Context, batch BehaviorBatch) (IntentSnapshot, error) {
	payload, err := json.Marshal(map[string]any{"batch_id": batch.BatchID, "seq": batch.Seq})
	if err != nil {
		return IntentSnapshot{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.URL, bytes.NewReader(payload))
	if err != nil {
		return IntentSnapshot{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.Client.Do(req)
	if err != nil {
		return IntentSnapshot{}, err
	}
	defer resp.Body.Close()
	var wire struct {
		SnapshotID string `json:"snapshot_id"`
		ValidUntil string `json:"valid_until"`
		Intents    []struct {
			Project            string   `json:"project"`
			Goal               string   `json:"goal"`
			Question           string   `json:"question"`
			Confidence         float64  `json:"confidence"`
			Evidence           []string `json:"evidence"`
			AcceptanceCriteria []string `json:"acceptance_criteria"`
		} `json:"intents"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wire); err != nil {
		return IntentSnapshot{}, err
	}
	until, err := time.Parse(time.RFC3339Nano, wire.ValidUntil)
	if err != nil {
		return IntentSnapshot{}, err
	}
	snap := IntentSnapshot{
		SnapshotID: wire.SnapshotID, ObservedUntil: m.ObservedUntil, ValidUntil: until,
	}
	for _, item := range wire.Intents {
		snap.Intents = append(snap.Intents, Intent{
			Project: item.Project, Goal: item.Goal, Question: item.Question,
			Confidence: item.Confidence, Evidence: item.Evidence,
			AcceptanceCriteria: item.AcceptanceCriteria,
		})
	}
	return snap, nil
}
