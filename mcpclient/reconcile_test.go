package mcpclient

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
)

func TestDiffServersLeavesIdenticalNamesOut(t *testing.T) {
	keep := ServerConfig{Command: "echo"}
	current := map[string]ServerConfig{"keep": keep, "gone": {Command: "old"}, "edited": {Command: "a"}}
	next := map[string]ServerConfig{"keep": keep, "edited": {Command: "b"}, "added": {Command: "c"}, "off": {Command: "d", Disabled: true}}
	diff := DiffServers(current, next)
	if len(diff.Disconnect) != 1 || diff.Disconnect[0] != "gone" {
		t.Fatalf("disconnect %#v", diff.Disconnect)
	}
	if len(diff.Connect) != 2 || diff.Connect[0] != "added" || diff.Connect[1] != "edited" {
		t.Fatalf("connect %#v", diff.Connect)
	}
}

func TestReconcileDialsOnlyChangedServers(t *testing.T) {
	var hits atomic.Int32
	keepURL := startHTTP(t, fixtureServer(), true, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			next.ServeHTTP(w, r)
		})
	})
	addedURL := startHTTP(t, fixtureServer(), true, nil)
	mgr := NewManager(Config{Servers: map[string]ServerConfig{"keep": {URL: keepURL}, "gone": {URL: addedURL}}}, nil)
	t.Cleanup(func() { _ = mgr.Close() })
	if err := mgr.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := hits.Load()
	keepRef := toolRefNamed(t, mgr, "keep", "echo")
	next := Config{Servers: map[string]ServerConfig{
		"keep":  {URL: keepURL},
		"added": {URL: addedURL},
	}}
	if err := mgr.Reconcile(context.Background(), next); err != nil {
		t.Fatal(err)
	}
	if hits.Load() != before {
		t.Fatalf("unchanged server was dialed again: hits %d -> %d", before, hits.Load())
	}
	if _, err := mgr.CallTool(context.Background(), keepRef, map[string]any{"value": "ok"}); err != nil {
		t.Fatalf("unchanged session lost: %v", err)
	}
	if toolRefNamed(t, mgr, "added", "echo").Server != "added" {
		t.Fatal("added server was not published")
	}
	if serverState(mgr, "gone") != "disconnected" {
		t.Fatalf("removed server state: %s", serverState(mgr, "gone"))
	}
	if mgr.Configured().Servers["gone"].URL != "" || mgr.Configured().Servers["keep"].URL != keepURL {
		t.Fatalf("catalog: %#v", mgr.Configured().Servers)
	}
}

func TestReconcileKeepsCatalogWhenConnectFails(t *testing.T) {
	url := startHTTP(t, fixtureServer(), true, nil)
	mgr := NewManager(Config{Servers: map[string]ServerConfig{"keep": {URL: url}}}, nil)
	t.Cleanup(func() { _ = mgr.Close() })
	if err := mgr.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ref := toolRefNamed(t, mgr, "keep", "echo")
	err := mgr.Reconcile(context.Background(), Config{Servers: map[string]ServerConfig{
		"keep": {URL: url},
		"bad":  {URL: "http://127.0.0.1:1"},
	}})
	if err == nil {
		t.Fatal("failed dial reported success")
	}
	if _, callErr := mgr.CallTool(context.Background(), ref, map[string]any{"value": "ok"}); callErr != nil {
		t.Fatalf("last-good session lost: %v", callErr)
	}
	if _, ok := mgr.Configured().Servers["bad"]; ok {
		t.Fatal("rejected server stayed in the reconnect catalog")
	}
}

func toolRefNamed(t *testing.T, mgr *Manager, server, name string) ToolRef {
	t.Helper()
	for _, tool := range mgr.Tools() {
		if tool.Ref.Server == server && tool.Ref.Name == name {
			return tool.Ref
		}
	}
	t.Fatalf("tool %s/%s missing in %#v", server, name, mgr.Tools())
	return ToolRef{}
}

func serverState(mgr *Manager, name string) string {
	for _, status := range mgr.Status() {
		if status.Name == name {
			return status.State
		}
	}
	return ""
}
