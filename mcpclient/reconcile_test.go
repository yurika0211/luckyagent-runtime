package mcpclient

import (
	"context"
	"errors"
	"net/http"
	"reflect"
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

func TestReconcileRestoresConnectionsWhenConnectFails(t *testing.T) {
	keepURL := startHTTP(t, fixtureServer(), true, nil)
	goneURL := startHTTP(t, fixtureServer(), true, nil)
	editedURL := startHTTP(t, fixtureServer(), true, nil)
	mgr := NewManager(Config{Servers: map[string]ServerConfig{
		"keep":   {URL: keepURL},
		"gone":   {URL: goneURL},
		"edited": {URL: keepURL},
	}}, nil)
	t.Cleanup(func() { _ = mgr.Close() })
	var published atomic.Int32
	if err := mgr.SetPublisher(func([]ToolDescriptor) error { published.Add(1); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	goneRef := toolRefNamed(t, mgr, "gone", "echo")
	editedRef := toolRefNamed(t, mgr, "edited", "echo")
	statusBefore := mgr.Status()
	publishedBefore := published.Load()

	// "gone" is removed and "edited" is replaced before "zbad" fails to dial.
	err := mgr.Reconcile(context.Background(), Config{Servers: map[string]ServerConfig{
		"keep":   {URL: keepURL},
		"edited": {URL: editedURL},
		"zbad":   {URL: "http://127.0.0.1:1"},
	}})
	if err == nil {
		t.Fatal("failed dial reported success")
	}
	if _, callErr := mgr.CallTool(context.Background(), goneRef, map[string]any{"value": "ok"}); callErr != nil {
		t.Fatalf("removed server was disconnected by a rejected reload: %v", callErr)
	}
	if _, callErr := mgr.CallTool(context.Background(), editedRef, map[string]any{"value": "ok"}); callErr != nil {
		t.Fatalf("edited server lost its previous session (stale ref %v): %v", editedRef, callErr)
	}
	if got := mgr.Status(); !reflect.DeepEqual(got, statusBefore) {
		t.Fatalf("connection state changed:\nbefore %#v\nafter  %#v", statusBefore, got)
	}
	if published.Load() != publishedBefore {
		t.Fatal("a rejected reload published a tool catalog")
	}
	servers := mgr.Configured().Servers
	if servers["gone"].URL != goneURL || servers["edited"].URL != keepURL {
		t.Fatalf("catalog was not restored: %#v", servers)
	}
	if _, ok := servers["zbad"]; ok {
		t.Fatal("rejected server stayed in the reconnect catalog")
	}
}

func TestReconcileRestoresConnectionsWhenPublishFails(t *testing.T) {
	keepURL := startHTTP(t, fixtureServer(), true, nil)
	goneURL := startHTTP(t, fixtureServer(), true, nil)
	addedURL := startHTTP(t, fixtureServer(), true, nil)
	mgr := NewManager(Config{Servers: map[string]ServerConfig{"keep": {URL: keepURL}, "gone": {URL: goneURL}}}, nil)
	t.Cleanup(func() { _ = mgr.Close() })
	var reject atomic.Bool
	if err := mgr.SetPublisher(func([]ToolDescriptor) error {
		if reject.Load() {
			return errors.New("catalog rejected")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	goneRef := toolRefNamed(t, mgr, "gone", "echo")
	statusBefore := mgr.Status()
	reject.Store(true)
	err := mgr.Reconcile(context.Background(), Config{Servers: map[string]ServerConfig{
		"keep":  {URL: keepURL},
		"added": {URL: addedURL},
	}})
	if err == nil {
		t.Fatal("rejected catalog reported success")
	}
	if _, callErr := mgr.CallTool(context.Background(), goneRef, map[string]any{"value": "ok"}); callErr != nil {
		t.Fatalf("removed server was disconnected by a rejected reload: %v", callErr)
	}
	if got := mgr.Status(); !reflect.DeepEqual(got, statusBefore) {
		t.Fatalf("connection state changed:\nbefore %#v\nafter  %#v", statusBefore, got)
	}
	servers := mgr.Configured().Servers
	if _, ok := servers["added"]; ok || servers["gone"].URL != goneURL {
		t.Fatalf("catalog was not restored: %#v", servers)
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
