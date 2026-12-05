package behavior

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestBudgetReservationSettlesAndReleases(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 22, 0, 0, 0, time.UTC)
	ok, err := store.TryConsumeBudget(ctx, "user-1", 4, 6, now)
	if err != nil || !ok {
		t.Fatalf("reserve: ok=%v err=%v", ok, err)
	}
	if err := store.SettleBudget(ctx, "user-1", 4, 2, 6, now); err != nil {
		t.Fatal(err)
	}
	var used int
	if err := store.db.QueryRow(`SELECT tokens FROM behavior_budget WHERE scope_id = 'user-1'`).Scan(&used); err != nil || used != 2 {
		t.Fatalf("settled = %d err=%v", used, err)
	}
	ok, err = store.TryConsumeBudget(ctx, "user-1", 4, 6, now)
	if err != nil || !ok {
		t.Fatalf("second reserve: ok=%v err=%v", ok, err)
	}
	if err := store.ReleaseBudget(ctx, "user-1", 4, 6, now); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT tokens FROM behavior_budget WHERE scope_id = 'user-1'`).Scan(&used); err != nil || used != 2 {
		t.Fatalf("released = %d err=%v", used, err)
	}
	ok, err = store.TryConsumeBudget(ctx, "user-1", 5, 6, now)
	if err != nil || ok {
		t.Fatalf("exhausted reserve was allowed: ok=%v err=%v", ok, err)
	}
	ok, err = store.TryConsumeBudget(ctx, "user-1", 2, 6, now)
	if err != nil || !ok {
		t.Fatalf("room for the overage case: ok=%v err=%v", ok, err)
	}
	if err := store.SettleBudget(ctx, "user-1", 2, 9, 6, now); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT tokens FROM behavior_budget WHERE scope_id = 'user-1'`).Scan(&used); err != nil || used != 11 {
		t.Fatalf("overage was hidden: used=%d err=%v", used, err)
	}
	if err := store.SettleBudget(ctx, "user-1", 2, -1, 6, now); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT tokens FROM behavior_budget WHERE scope_id = 'user-1'`).Scan(&used); err != nil || used != 11 {
		t.Fatalf("unknown cost changed the total: used=%d err=%v", used, err)
	}
}

func TestConcurrentReservationsDoNotPassTheLimit(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 22, 10, 0, 0, time.UTC)
	var wg sync.WaitGroup
	var allowed int
	var mu sync.Mutex
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := store.TryConsumeBudget(ctx, "user-1", 3, 6, now)
			if err != nil {
				t.Errorf("reserve: %v", err)
				return
			}
			if ok {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if allowed != 2 {
		t.Fatalf("allowed reservations = %d, want 2", allowed)
	}
}
