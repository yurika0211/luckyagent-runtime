package behavior

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type scriptedModel struct {
	mu    sync.Mutex
	calls int
	next  []IntentSnapshot
	fail  bool
}

func (m *scriptedModel) Recognize(_ context.Context, batch BehaviorBatch) (IntentSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.fail {
		return IntentSnapshot{}, errors.New("model result unknown")
	}
	if len(m.next) == 0 {
		return IntentSnapshot{}, errors.New("no scripted result")
	}
	snap := m.next[0]
	m.next = m.next[1:]
	snap.Seq = 0
	snap.SourceBatchID = ""
	if snap.SnapshotID == "" {
		snap.SnapshotID = batch.BatchID
	}
	return snap, nil
}

func (m *scriptedModel) Calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

func sealN(t *testing.T, store *Store, scope string, n int, generation uint64, now time.Time) BehaviorBatch {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		event := eventAt(scope+"-"+now.Format("150405.000")+"-"+string(rune('a'+i)), now.Add(time.Duration(i)*time.Millisecond), now.Add(time.Hour))
		event.ScopeID = scope
		event.GrantGeneration = generation
		event.EventID = event.EventID + string(rune('A'+i))
		if _, err := store.InsertEvent(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	batch, err := store.Seal(ctx, scope, n, now)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

func freshSnap(id string, now time.Time) IntentSnapshot {
	return IntentSnapshot{
		SnapshotID: id, ObservedUntil: now, ValidUntil: now.Add(time.Hour),
		AuthorizationScope: "collect",
		Intents:            []Intent{{Project: "p", Goal: "g", Question: "q", Confidence: 0.5, Evidence: []string{"e1"}}},
	}
}

func TestOlderSeqDoesNotReplaceThePublishedSnapshot(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 1, 0, 0, 0, time.UTC)
	first := sealN(t, store, "user-1", 1, 1, now)
	second := sealN(t, store, "user-1", 1, 1, now.Add(time.Second))
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	grant := Grant{UploadEnabled: true, Now: func() time.Time { return now }}
	model := &scriptedModel{next: []IntentSnapshot{freshSnap("snap-2", now), freshSnap("snap-1", now)}}

	published, err := store.Publish(ctx, grant, model, second, now)
	if err != nil || !published {
		t.Fatalf("seq 2 publish: published=%v err=%v", published, err)
	}
	published, err = store.Publish(ctx, grant, model, first, now)
	if err != nil || published {
		t.Fatalf("older seq must not publish: published=%v err=%v", published, err)
	}
	latest, ok, err := store.LatestSnapshot(ctx, "user-1", now)
	if err != nil || !ok || latest.Seq != second.Seq || latest.SnapshotID != "snap-2" {
		t.Fatalf("latest = %+v ok=%v err=%v", latest, ok, err)
	}
}

func TestRepeatingABatchPublishesOnce(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 2, 0, 0, 0, time.UTC)
	batch := sealN(t, store, "user-1", 1, 1, now)
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	grant := Grant{UploadEnabled: true, Now: func() time.Time { return now }}
	model := &scriptedModel{next: []IntentSnapshot{freshSnap("same", now), freshSnap("same", now)}}

	if published, err := store.Publish(ctx, grant, model, batch, now); err != nil || !published {
		t.Fatalf("first: published=%v err=%v", published, err)
	}
	if published, err := store.Publish(ctx, grant, model, batch, now); err != nil || published {
		t.Fatalf("repeat: published=%v err=%v", published, err)
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM intent_snapshot_head`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("heads = %d", rows)
	}
}

func TestRevokedGrantDoesNotPublish(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 3, 0, 0, 0, time.UTC)
	batch := sealN(t, store, "user-1", 1, 1, now)
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 2, false, true, now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	model := &scriptedModel{next: []IntentSnapshot{freshSnap("nope", now)}}
	published, err := store.Publish(ctx, Grant{UploadEnabled: true}, model, batch, now)
	if published || !errors.As(err, new(ErrGrantRevoked)) {
		t.Fatalf("revoked grant: published=%v err=%v", published, err)
	}
	if model.Calls() != 0 {
		t.Fatalf("revoked batch called the model %d times", model.Calls())
	}
}

func TestIdleLoopCallsTheModelOncePerSealedBatch(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 4, 0, 0, 0, time.UTC)
	var sealed []BehaviorBatch
	for i := 0; i < 2; i++ {
		sealed = append(sealed, sealN(t, store, "user-1", 1, 1, now.Add(time.Duration(i)*time.Second)))
	}
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	model := &scriptedModel{next: []IntentSnapshot{freshSnap("a", now), freshSnap("b", now)}}
	grant := Grant{UploadEnabled: true, Now: func() time.Time { return now }, BudgetAllow: func(string, uint64) error { return nil }}
	for tick := 0; tick < 5; tick++ {
		for _, batch := range sealed {
			if _, err := store.Publish(ctx, grant, model, batch, now); err != nil {
				t.Fatal(err)
			}
		}
	}
	if model.Calls() != len(sealed) {
		t.Fatalf("model calls = %d, want %d sealed batches", model.Calls(), len(sealed))
	}
}

func TestUploadOffSendsNothing(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 5, 0, 0, 0, time.UTC)
	batch := sealN(t, store, "user-1", 1, 1, now)
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	model := &scriptedModel{next: []IntentSnapshot{freshSnap("remote", now)}}
	published, err := store.Publish(ctx, Grant{UploadEnabled: false}, model, batch, now)
	if published || !errors.As(err, new(ErrUploadDisabled)) {
		t.Fatalf("upload off: published=%v err=%v", published, err)
	}
	if model.Calls() != 0 {
		t.Fatalf("model calls = %d, want 0", model.Calls())
	}
	reloaded, ok, err := store.BatchBySeq(ctx, "user-1", batch.Seq)
	if err != nil || !ok || reloaded.State != BatchSealed {
		t.Fatalf("batch should stay sealed: %+v %v", reloaded, err)
	}
}
