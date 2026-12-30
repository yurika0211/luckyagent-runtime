package credentials

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const mailFixtureCode = "TEST123456789012"
const mailFixtureAccount = "sample@163.com"

type mailAdapterFunc func(context.Context, string, mailArgs, *mailIdentity, func() bool) (any, error)

func (f mailAdapterFunc) Execute(ctx context.Context, op string, args mailArgs, c *mailIdentity, verify func() bool) (any, error) {
	return f(ctx, op, args, c, verify)
}

func netEaseFixture(t *testing.T) (*Store, PluginGrant) {
	t.Helper()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	raw := []byte(`{"account":"` + mailFixtureAccount + `","client_code":"` + mailFixtureCode + `"}`)
	ctx := context.Background()
	if err := store.PutConfirmed(ctx, "mail-fixture", NetEaseMailKind, NetEaseMailScope, raw); err != nil {
		t.Fatal(err)
	}
	if err := store.PutConfirmed(ctx, "mail-fixture", NetEaseMailKind, NetEaseMailScope, raw); err == nil {
		t.Fatal("replacement allowed")
	}
	if err := store.PutConfirmed(ctx, "invalid-scope", NetEaseMailKind, "work", raw); err == nil {
		t.Fatal("wrong scope")
	}
	if err := store.PutBytes(ctx, "legacy-forged", NetEaseMailKind, NetEaseMailScope, raw); err == nil {
		t.Fatal("raw legacy import")
	}
	var data []byte
	if err := store.WithCredential(ctx, "mail-fixture", func(b []byte) error { data = append(data, b...); return nil }); err == nil || len(data) != 0 {
		t.Fatal("legacy secret retrieval")
	}
	if err := store.WithScopedCredential(ctx, "mail-fixture", NetEaseMailScope, func(b []byte) error { data = append(data, b...); return nil }); err == nil || len(data) != 0 {
		t.Fatal("terminal secret retrieval")
	}
	request, _ := http.NewRequest("GET", "https://example.test/inbox", nil)
	if err := store.WithHTTP(ctx, "mail-fixture", request, &http.Client{}, "bearer", NetEaseMailScope, func(b []byte) error { data = append(data, b...); return nil }); err == nil || len(data) != 0 {
		t.Fatal("HTTP secret retrieval")
	}
	rows, err := store.List(ctx)
	if err != nil || len(rows) != 1 || rows[0].Kind != NetEaseMailKind || rows[0].State != "active" {
		t.Fatal("metadata incorrect", err, rows)
	}
	matches, err := store.FindMetadata(ctx, "netease", NetEaseMailScope, NetEaseMailKind)
	if err != nil || len(matches) != 1 || matches[0].Ref != "mail-fixture" {
		t.Fatal("mail metadata missing", err, matches)
	}
	public, _ := json.Marshal(matches)
	if bytes.Contains(public, []byte(mailFixtureAccount)) || bytes.Contains(public, []byte(mailFixtureCode)) {
		t.Fatal("secret in metadata")
	}
	g := PluginGrant{Trusted: true, Name: NetEaseMailPlugin, Version: "0.2.0", Digest: "mail-fixture", Installed: "first", Service: NetEaseMailPlugin, Scope: NetEaseMailScope, Purpose: neteaseMailPurpose, Field: "client_code", Permission: NetEaseMailPermission}.ForPrincipal("owner-a")
	if err := store.BindPlugin(ctx, g, "mail-fixture"); err != nil {
		t.Fatal(err)
	}
	g, err = store.PinPlugin(ctx, g)
	if err != nil {
		t.Fatal(err)
	}
	return store, g
}
func netEaseAction(t *testing.T, s *Store, g PluginGrant, op string, args map[string]any) Action {
	t.Helper()
	a, err := s.PinAction(context.Background(), Action{Principal: "owner-a", Session: "incarnation-a", Caller: "ws/netease-mail", Operation: op, Scope: NetEaseMailScope, Plugin: &g, Parameters: args})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestNetEaseMailBoundIMAPWire(t *testing.T) {
	s, g := netEaseFixture(t)
	headers := []byte("From: Alice <alice@example.test>\r\nSubject: Report " + mailFixtureCode + "\r\nDate: Tue, 29 Dec 2026 01:00:00 +0000\r\n\r\n")
	raw := append([]byte("From: Alice <alice@example.test>\r\nSubject: Report "+mailFixtureCode+"\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Transfer-Encoding: base64\r\n\r\n"),
		[]byte(base64.StdEncoding.EncodeToString([]byte("hello "+mailFixtureCode+"\nend")))...)
	type record struct {
		op   string
		cmds []string
	}
	var hits atomic.Int64
	var wire []record
	adapter := mailAdapterFunc(func(ctx context.Context, op string, args mailArgs, c *mailIdentity, verify func() bool) (any, error) {
		hits.Add(1)
		if c.Account != mailFixtureAccount || c.ClientCode != mailFixtureCode {
			t.Error("wrong bound identity")
		}
		provider, hostname := c.provider()
		if hostname != "imap.163.com" {
			t.Error("provider fixed endpoint mismatch")
		}
		server, client := net.Pipe()
		done := make(chan []string, 1)
		go func() {
			defer server.Close()
			defer func() { _ = recover() }()
			reader := bufio.NewReader(server)
			var commands []string
			defer func() { done <- commands }()
			_, _ = io.WriteString(server, "* OK NetEase fixture\r\n")
			for {
				line, err := reader.ReadString('\n')
				if err != nil {
					return
				}
				split := strings.SplitN(strings.TrimSuffix(line, "\r\n"), " ", 2)
				if len(split) != 2 {
					return
				}
				tag, command := split[0], split[1]
				commands = append(commands, command)
				switch {
				case command == `LOGIN "`+mailFixtureAccount+`" "`+mailFixtureCode+`"`:
				case command == "CAPABILITY":
					_, _ = io.WriteString(server, "* CAPABILITY IMAP4rev1 ID\r\n")
				case command == `ID ("name" "LuckyAgent" "version" "0.1")`:
				case command == "EXAMINE INBOX":
					_, _ = io.WriteString(server, "* 234 EXISTS\r\n* OK [UIDVALIDITY 777] stable\r\n")
				case command == "UID SEARCH 135:234 UNSEEN":
					_, _ = io.WriteString(server, "* SEARCH 10 20\r\n")
				case command == "UID FETCH 20 (UID BODY.PEEK[HEADER.FIELDS (SUBJECT FROM DATE)]<0.4096>)":
					_, _ = fmt.Fprintf(server, "* 234 FETCH (UID 20 BODY[HEADER.FIELDS (SUBJECT FROM DATE)]<0> {%d}\r\n", len(headers))
					_, _ = server.Write(headers)
					_, _ = io.WriteString(server, ")\r\n")
				case command == "UID FETCH 20 (UID RFC822.SIZE BODY.PEEK[]<0.65536>)":
					// UID after literal allowed, tests full response parser.
					_, _ = fmt.Fprintf(server, "* 234 FETCH (BODY[]<0> {%d}\r\n", len(raw))
					_, _ = server.Write(raw)
					_, _ = fmt.Fprintf(server, " UID 20 RFC822.SIZE %d)\r\n", len(raw))
				default:
					t.Error("unexpected synthetic IMAP command", command)
					_, _ = io.WriteString(server, tag+" BAD rejected\r\n")
					return
				}
				_, _ = io.WriteString(server, tag+" OK completed\r\n")
			}
		}()
		result, err := executeNetEaseIMAP(ctx, client, provider, op, args, c, verify)
		wire = append(wire, record{op, <-done})
		return result, err
	})
	bounds := map[string]any{"uid": float64(20), "uidvalidity": float64(777), "max_chars": float64(100)}
	for _, tt := range []struct {
		op       string
		args     map[string]any
		expected string
	}{
		{NetEaseMailStatus, map[string]any{}, `"connected":true`},
		{NetEaseMailSearch, map[string]any{"query": "Report", "unread_only": true, "limit": float64(1)}, `"uid":20`},
		{NetEaseMailRead, bounds, `"body":"hello [redacted]`},
	} {
		a := netEaseAction(t, s, g, tt.op, tt.args)
		live := func() bool { return true }
		ctx := WithApprovedAction(context.Background(), a, false, live)
		denied := []struct {
			ctx    context.Context
			g      PluginGrant
			op     string
			args   map[string]any
			verify func() bool
		}{
			{context.Background(), g, tt.op, tt.args, live},
			{ctx, g.ForPrincipal("owner-b"), tt.op, tt.args, live},
			{ctx, g, "netease_mail_send", tt.args, live},
			{ctx, g, tt.op, map[string]any{"host": "example.test"}, live},
			{ctx, g, tt.op, tt.args, func() bool { return false }},
		}
		before := hits.Load()
		for _, x := range denied {
			if _, err := s.neteaseMail(x.ctx, x.g, x.op, x.args, x.verify, adapter); !errors.Is(err, ErrRestricted) {
				t.Fatal("wrong authorization result", err)
			}
		}
		if hits.Load() != before {
			t.Fatal("denied calls contacted provider")
		}
		result, err := s.neteaseMail(ctx, g, tt.op, tt.args, live, adapter)
		if err != nil || !bytes.Contains(result, []byte(tt.expected)) || bytes.Contains(result, []byte(mailFixtureCode)) || bytes.Contains(result, []byte(base64.StdEncoding.EncodeToString([]byte(mailFixtureCode)))) {
			t.Fatal("expected safe data", err, string(result))
		}
	}
	if hits.Load() != 3 || len(wire) != 3 {
		t.Fatal("unexpected provider invocations")
	}
	if len(wire[0].cmds) != 4 || wire[0].cmds[3] != "EXAMINE INBOX" {
		t.Fatal("status performed unnecessary reads")
	}
	for _, rec := range wire {
		for _, cmd := range rec.cmds {
			if strings.Contains(cmd, "SELECT") || strings.Contains(cmd, " STORE ") || strings.Contains(cmd, "DELETE") || strings.Contains(cmd, "EXPUNGE") {
				t.Fatal("mutating IMAP command")
			}
		}
	}
	wrong := map[string]any{"uid": float64(20), "uidvalidity": float64(778), "max_chars": float64(100)}
	a := netEaseAction(t, s, g, NetEaseMailRead, wrong)
	ctx := WithApprovedAction(context.Background(), a, false, func() bool { return true })
	if _, err := s.neteaseMail(ctx, g, NetEaseMailRead, wrong, func() bool { return true }, adapter); err != ErrNetEaseMailMailboxChanged {
		t.Fatal("mailbox generation mismatch", err)
	}
}

func TestNetEaseMailRevocationAndMalformed(t *testing.T) {
	s, g := netEaseFixture(t)
	live := func() bool { return true }
	args := map[string]any{}
	a := netEaseAction(t, s, g, NetEaseMailStatus, args)
	ctx := WithApprovedAction(context.Background(), a, false, live)
	var calls int
	adapter := mailAdapterFunc(func(ctx context.Context, op string, parsed mailArgs, c *mailIdentity, verify func() bool) (any, error) {
		calls++
		if err := s.UnbindPluginFor(ctx, NetEaseMailPlugin, "owner-a"); err != nil {
			t.Fatal(err)
		}
		if verify() {
			t.Fatal("revoked operation still approved")
		}
		return map[string]any{"private": "never publish"}, nil
	})
	if out, err := s.neteaseMail(ctx, g, a.Operation, a.Parameters, live, adapter); !errors.Is(err, ErrRestricted) || out != nil || calls != 1 {
		t.Fatal("revocation published result", err)
	}
	if err := s.BindPlugin(context.Background(), g, "mail-fixture"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.neteaseMail(ctx, g, a.Operation, a.Parameters, live, adapter); !errors.Is(err, ErrRestricted) || calls != 1 {
		t.Fatal("old approval survived rebind", err)
	}
	g.revision = "" // New binding requires a fresh pin.
	g, err := s.PinPlugin(context.Background(), g)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.RevokeHTTP(context.Background(), "mail-fixture"); err != nil {
		t.Fatal(err)
	}
	if s.PluginBound(context.Background(), g) {
		t.Fatal("revoked credential bound")
	}
	for _, tt := range []struct {
		op   string
		args map[string]any
	}{
		{NetEaseMailStatus, map[string]any{"account": "other@example.test"}},
		{NetEaseMailSearch, map[string]any{"query": "\r\nLOGIN", "unread_only": true, "limit": float64(1)}},
		{NetEaseMailSearch, map[string]any{"query": "", "unread_only": true, "limit": true}},
		{NetEaseMailRead, map[string]any{"uid": float64(0), "uidvalidity": float64(777), "max_chars": float64(1)}},
		{"netease_mail_send", map[string]any{}},
	} {
		if NetEaseMailArguments(tt.op, tt.args) == nil {
			t.Fatal("unsupported parameters accepted")
		}
	}
	if _, err := openNetEaseIMAP(context.Background(), "localhost"); !errors.Is(err, ErrRestricted) {
		t.Fatal("arbitrary destination accepted")
	}
}
func TestNetEaseMailOversizedLiteralFailsClosed(t *testing.T) {
	srv, cli := net.Pipe()
	defer cli.Close()
	go func() {
		defer srv.Close()
		r := bufio.NewReader(srv)
		line, _ := r.ReadString('\n')
		tag := strings.SplitN(line, " ", 2)[0]
		_, _ = io.WriteString(srv, "* 1 FETCH (UID 1 BODY[] {99999999}\r\n")
		_ = tag
	}()
	_ = cli.SetDeadline(time.Now().Add(time.Second))
	c := fixedIMAP{conn: cli, reader: bufio.NewReaderSize(cli, 16384), allow: func() bool { return true }}
	if _, err := c.command("UID FETCH 1 (UID BODY.PEEK[]<0.65536>)"); !errors.Is(err, ErrNetEaseMailUnavailable) {
		t.Fatal("oversized literal accepted", err)
	}
}
