package behavior

import (
	"database/sql"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

func openTest(t *testing.T) *Store {
	t.Helper()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "behavior.db")+"?_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func ev(id string, exp time.Time) Event {
	return Event{
		EventID: id, UserID: "u", ProfileID: "p", DeviceID: "d", Source: "focus",
		GrantGeneration: 1, Summary: "redacted " + id, ExpiresAt: exp, CreatedAt: time.Now().UTC(),
	}
}

func TestDuplicateEventIDIsOneRow(t *testing.T) {
	s := openTest(t)
	exp := time.Now().UTC().Add(time.Hour)
	if _, inserted, err := s.Put(ev("e1", exp), 3); err != nil || !inserted {
		t.Fatalf("insert: inserted=%v err=%v", inserted, err)
	}
	if _, inserted, err := s.Put(ev("e1", exp), 3); err != nil || inserted {
		t.Fatalf("duplicate: inserted=%v err=%v", inserted, err)
	}
	n, err := s.EventRows("u", "p", "e1")
	if err != nil || n != 1 {
		t.Fatalf("rows=%d err=%v", n, err)
	}
	open, err := s.OpenCount("u", "p")
	if err != nil || open != 1 {
		t.Fatalf("open=%d err=%v", open, err)
	}
}

func TestSealRequiresNInOneTransaction(t *testing.T) {
	s := openTest(t)
	exp := time.Now().UTC().Add(time.Hour)
	sealed, _, err := s.Put(ev("a", exp), 2)
	if err != nil || sealed != nil {
		t.Fatalf("partial seal=%v err=%v", sealed, err)
	}
	if n, err := s.BatchCount("u", "p"); err != nil || n != 0 {
		t.Fatalf("batches=%d err=%v", n, err)
	}
	sealed, _, err = s.Put(ev("b", exp), 2)
	if err != nil || sealed == nil || sealed.Seq != 1 || sealed.State != BatchSealed || len(sealed.EventIDs) != 2 {
		t.Fatalf("seal=%+v err=%v", sealed, err)
	}
	next, _, err := s.Put(ev("c", exp), 2)
	if err != nil || next != nil {
		t.Fatalf("new event joined sealed batch: %+v err=%v", next, err)
	}
	first, ok, err := s.Batch("u", "p", 1)
	if err != nil || !ok || len(first.EventIDs) != 2 {
		t.Fatalf("stored batch=%+v ok=%v err=%v", first, ok, err)
	}
}

func TestExpiredEventsDoNotCountTowardN(t *testing.T) {
	s := openTest(t)
	past := time.Now().UTC().Add(-time.Minute)
	future := time.Now().UTC().Add(time.Hour)
	if sealed, _, err := s.Put(ev("old", past), 1); err != nil || sealed != nil {
		t.Fatalf("expired sealed=%v err=%v", sealed, err)
	}
	if n, _ := s.OpenCount("u", "p"); n != 0 {
		t.Fatalf("expired counted: %d", n)
	}
	sealed, _, err := s.Put(ev("new", future), 1)
	if err != nil || sealed == nil || len(sealed.EventIDs) != 1 || sealed.EventIDs[0] != "new" {
		t.Fatalf("seal=%+v err=%v", sealed, err)
	}
}

func TestShortOfNWithDuplicatesDoesNotSeal(t *testing.T) {
	s := openTest(t)
	exp := time.Now().UTC().Add(time.Hour)
	calls := 0
	s.NoteModel(func(Batch) error { calls++; return nil })
	for i := 0; i < 5; i++ {
		if _, _, err := s.Put(ev("only", exp), 2); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := s.BatchCount("u", "p"); err != nil || n != 0 || calls != 0 {
		t.Fatalf("batches=%d calls=%d err=%v", n, calls, err)
	}
}

func TestConcurrentExactNSealsOnce(t *testing.T) {
	s := openTest(t)
	exp := time.Now().UTC().Add(time.Hour)
	const n = 8
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, _, err := s.Put(ev(string(rune('a'+i)), exp), n); err != nil {
				t.Errorf("put: %v", err)
			}
		}(i)
	}
	wg.Wait()
	count, err := s.BatchCount("u", "p")
	if err != nil || count != 1 {
		t.Fatalf("batches=%d err=%v", count, err)
	}
	b, ok, err := s.Batch("u", "p", 1)
	if err != nil || !ok || len(b.EventIDs) != n {
		t.Fatalf("batch=%+v ok=%v err=%v", b, ok, err)
	}
}

func TestRestartKeepsSealedBatch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "behavior.db")
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	exp := time.Now().UTC().Add(time.Hour)
	if _, _, err := s.Put(ev("a", exp), 1); err != nil {
		t.Fatal(err)
	}
	db.Close()

	db, err = sql.Open("sqlite3", path+"?_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	calls := 0
	s, err = New(db)
	if err != nil {
		t.Fatal(err)
	}
	s.NoteModel(func(Batch) error { calls++; return nil })
	b, ok, err := s.Batch("u", "p", 1)
	if err != nil || !ok || b.State != BatchSealed {
		t.Fatalf("recovered=%+v ok=%v err=%v", b, ok, err)
	}
	if _, _, err := s.Put(ev("a", exp), 1); err != nil {
		t.Fatal(err)
	}
	if n, err := s.BatchCount("u", "p"); err != nil || n != 1 || calls != 0 {
		t.Fatalf("resealed batches=%d calls=%d err=%v", n, calls, err)
	}
}

func TestAllExpiredRestartCountsZero(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "behavior.db")
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	past := time.Now().UTC().Add(-time.Second)
	if _, _, err := s.Put(ev("gone", past), 3); err != nil {
		t.Fatal(err)
	}
	db.Close()
	db, err = sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	calls := 0
	s, err = New(db)
	if err != nil {
		t.Fatal(err)
	}
	s.NoteModel(func(Batch) error { calls++; return nil })
	if n, err := s.OpenCount("u", "p"); err != nil || n != 0 || calls != 0 {
		t.Fatalf("open=%d calls=%d err=%v", n, calls, err)
	}
}

func TestFilterDropsSecretAndDoesNotPersist(t *testing.T) {
	s := openTest(t)
	f := Filter{SensitiveApps: map[string]bool{"keepass": true}, DeniedWindows: map[string]bool{"secret-term": true}}
	samples := []RawObservation{
		{Title: "api_key=sk-live-abcdefghijklmnop"},
		{Text: "password: hunter2hunter2"},
		{Text: "Authorization bearer sk-abcdefghij"},
		{App: "KeePass", Title: "vault"},
		{Window: "secret-term", Title: "shell"},
	}
	for _, sample := range samples {
		if !f.Apply(sample).Drop {
			t.Fatalf("kept %+v", sample)
		}
	}
	if f.Apply(RawObservation{Title: "editing main.go"}).Drop {
		t.Fatal("ordinary title dropped")
	}
	if err := s.RecordDiscard("u", "p", "secret_pattern"); err != nil {
		t.Fatal(err)
	}
	if n, err := s.DiscardCount("u", "p"); err != nil || n != 1 {
		t.Fatalf("discards=%d err=%v", n, err)
	}
	if open, err := s.OpenCount("u", "p"); err != nil || open != 0 {
		t.Fatalf("discard occupied N: %d err=%v", open, err)
	}
	if _, _, err := s.Put(ev("ok", time.Now().UTC().Add(time.Hour)), 3); err != nil {
		t.Fatal(err)
	}
	sums, err := s.Summaries()
	if err != nil {
		t.Fatal(err)
	}
	blob := strings.Join(sums, "\n")
	for _, needle := range []string{"sk-live", "hunter2", "api_key", "password"} {
		if strings.Contains(blob, needle) {
			t.Fatalf("sqlite contains %s", needle)
		}
	}
}

func TestUploadDisabledSendsNothing(t *testing.T) {
	gate := &UploadGate{Authorized: false}
	model := &countingModel{}
	if err := gate.Send(Batch{Seq: 1, State: BatchSealed}, model); err != nil {
		t.Fatal(err)
	}
	if model.calls != 0 || gate.Calls != 0 {
		t.Fatalf("model=%d gate=%d", model.calls, gate.Calls)
	}
	gate.Authorized = true
	if err := gate.Send(Batch{Seq: 1, State: BatchSealed}, model); err != nil {
		t.Fatal(err)
	}
	if model.calls != 1 {
		t.Fatalf("authorized calls=%d", model.calls)
	}
}

type countingModel struct{ calls int }

func (m *countingModel) Recognize(Batch) error {
	m.calls++
	return nil
}
