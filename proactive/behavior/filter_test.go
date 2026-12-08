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
	event.AppID = "KeePassXC"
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

func TestFilterDropsBearerSKAKIAAndGitHubSecretsAndRedactsContext(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)
	filter := &Filter{}
	cases := []struct {
		name   string
		text   string
		secret string
	}{
		{"space bearer", "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload", "eyJhbGciOiJIUzI1NiJ9.payload"},
		{"openai sk", "copied sk-proj1234567890abcdef into editor", "sk-proj1234567890abcdef"},
		{"aws akia", "export AWS=AKIAIOSFODNN7EXAMPLE in shell", "AKIAIOSFODNN7EXAMPLE"},
		{"github ghp", "using ghp_1234567890abcdefghij123456 for push", "ghp_1234567890abcdefghij123456"},
		{"xy token", "header xy12-abcdefghijklmnopqrstuvwx sent", "xy12-abcdefghijklmnopqrstuvwx"},
	}
	for i, tc := range cases {
		event := eventAt("sec-"+string(rune('a'+i)), now, now.Add(time.Hour))
		event.Summary = tc.text
		inserted, reason, err := store.InsertFiltered(ctx, filter, event)
		if err != nil || inserted || reason != DropSensitiveText {
			t.Fatalf("%s: inserted=%v reason=%s err=%v", tc.name, inserted, reason, err)
		}
		cleaned, ok := RedactContext(tc.text)
		if ok && strings.Contains(cleaned, tc.secret) {
			t.Fatalf("%s: RedactContext leaked secret: %q", tc.name, cleaned)
		}
	}
	raw, err := readDBText(store)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		if strings.Contains(raw, tc.secret) {
			t.Fatalf("%s secret reached sqlite", tc.name)
		}
	}
}

func TestFilterDropsDeniedWindows(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)
	filter := &Filter{DeniedWindows: map[string]bool{"Private Browsing": true}}
	event := eventAt("win-1", now, now.Add(time.Hour))
	event.Window = "Private Browsing"
	event.Summary = "browsing page"
	inserted, reason, err := store.InsertFiltered(ctx, filter, event)
	if err != nil || inserted || reason != DropUnauthorizedWindow {
		t.Fatalf("denied window: inserted=%v reason=%s err=%v", inserted, reason, err)
	}
	if filter.Stats().DroppedUnauthorizedWindow != 1 || filter.Stats().Accepted != 0 {
		t.Fatalf("stats = %+v", filter.Stats())
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_events`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("denied window wrote %d rows", rows)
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
