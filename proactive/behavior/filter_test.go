package behavior

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestSensitiveTextNeverReachesSQLiteOrTheLogFixture(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 6, 0, 0, 0, time.UTC)
	filter := &Filter{}
	samples := []string{
		"api_key=sk-live-abcdefghijklmnopqrst",
		"password: hunter2",
		"Authorization bearer: tok_secret_value",
		"token = abcdefghijklmnop",
	}
	var logFixture strings.Builder
	for i, summary := range samples {
		event := eventAt(string(rune('a'+i)), now, now.Add(time.Hour))
		event.Summary = summary
		inserted, reason, err := store.InsertFiltered(ctx, filter, event)
		if err != nil || inserted || reason != DropSensitiveText {
			t.Fatalf("%q: inserted=%v reason=%s err=%v", summary, inserted, reason, err)
		}
		logFixture.WriteString(reason.String() + "\n")
	}
	raw, err := readDBText(store)
	if err != nil {
		t.Fatal(err)
	}
	combined := raw + "\n" + logFixture.String()
	for _, secret := range []string{"sk-live-abcdefghijklmnopqrst", "hunter2", "tok_secret_value", "abcdefghijklmnop"} {
		if strings.Contains(combined, secret) {
			t.Fatalf("secret %q reached sqlite or the log fixture", secret)
		}
	}
	if filter.Stats().DroppedSensitiveText != len(samples) || filter.Stats().Accepted != 0 {
		t.Fatalf("stats = %+v", filter.Stats())
	}
	open, err := store.OpenCount(ctx, "user-1", now)
	if err != nil || open != 0 {
		t.Fatalf("drops occupied N: open=%d err=%v", open, err)
	}
}

func TestSensitiveAppIsDroppedWhole(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 7, 0, 0, 0, time.UTC)
	filter := &Filter{SensitiveApps: map[string]bool{"keepassxc": true}}
	event := eventAt("vault", now, now.Add(time.Hour))
	event.Source = "KeePassXC"
	event.Summary = "editing an entry"
	inserted, reason, err := store.InsertFiltered(ctx, filter, event)
	if err != nil || inserted || reason != DropSensitiveApp {
		t.Fatalf("inserted=%v reason=%s err=%v", inserted, reason, err)
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_events`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("sensitive app wrote %d rows", rows)
	}
}

func (r DropReason) String() string { return string(r) }

func readDBText(store *Store) (string, error) {
	rows, err := store.db.Query(`SELECT event_id, source, summary FROM behavior_events`)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var id, source, summary string
		if err := rows.Scan(&id, &source, &summary); err != nil {
			return "", err
		}
		b.WriteString(id + " " + source + " " + summary + "\n")
	}
	return b.String(), rows.Err()
}
