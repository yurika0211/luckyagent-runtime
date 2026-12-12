package mcpclient

import (
	"context"
	"reflect"
	"sort"
)

// ServerDiff is the per-server change set for a hot reload.
// Unchanged names are omitted so their live sessions stay up.
type ServerDiff struct {
	Connect    []string
	Disconnect []string
}

// DiffServers compares two declarative catalogs. A removed or disabled server
// is disconnected. An added or edited server is connected. A server that is
// new and already disabled is ignored. Identical names are left out.
func DiffServers(current, next map[string]ServerConfig) ServerDiff {
	var diff ServerDiff
	for name, cfg := range current {
		updated, ok := next[name]
		if !ok || updated.Disabled {
			diff.Disconnect = append(diff.Disconnect, name)
			continue
		}
		if !reflect.DeepEqual(cfg, updated) {
			diff.Connect = append(diff.Connect, name)
		}
	}
	for name, cfg := range next {
		if _, ok := current[name]; ok || cfg.Disabled {
			continue
		}
		diff.Connect = append(diff.Connect, name)
	}
	sort.Strings(diff.Connect)
	sort.Strings(diff.Disconnect)
	return diff
}

// Reconcile applies a catalog change to live sessions. Configure runs first
// and is restored when any dial fails, so a rejected catalog cannot become
// the reconnect source. Connect already keeps the last good session for a
// name whose replacement dial fails. Names absent from the diff are not dialed.
func (m *Manager) Reconcile(ctx context.Context, next Config) error {
	if m == nil {
		return ErrClosed
	}
	next = next.Clone()
	if err := next.Validate(); err != nil {
		return err
	}
	previous := m.Configured()
	diff := DiffServers(previous.Servers, next.Servers)
	if err := m.Configure(next); err != nil {
		return err
	}
	var first error
	for _, name := range diff.Disconnect {
		if err := m.Disconnect(ctx, name); err != nil && first == nil {
			first = err
		}
	}
	for _, name := range diff.Connect {
		cfg := next.Servers[name]
		if err := m.Connect(ctx, name, cfg); err != nil && first == nil {
			first = err
		}
	}
	if first != nil {
		_ = m.Configure(previous)
		return first
	}
	return nil
}
