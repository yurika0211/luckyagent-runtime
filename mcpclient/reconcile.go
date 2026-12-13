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

// Reconcile applies a catalog change to live sessions as one unit. Changed
// servers are dialed first and held back; if any dial fails nothing has been
// changed: the old sessions stay up, nothing is disconnected, and the
// reconnect catalog is untouched. Only when every dial has succeeded are the
// new sessions, the disconnects and the catalog committed together under one
// publish. If that publish is rejected the previous connection state and
// catalog are restored. Replaced and removed sessions are closed after the
// commit. Names absent from the diff are not dialed.
func (m *Manager) Reconcile(ctx context.Context, next Config) error {
	if m == nil {
		return ErrClosed
	}
	next = next.Clone()
	if err := next.Validate(); err != nil {
		return err
	}
	m.operations.Lock()
	defer m.operations.Unlock()
	m.mu.RLock()
	closed := m.closed
	previous := m.configured.Clone()
	m.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	diff := DiffServers(previous.Servers, next.Servers)

	prepared := make(map[string]*connection, len(diff.Connect))
	discard := func() {
		for _, conn := range prepared {
			_ = conn.session.Close()
		}
	}
	for _, name := range diff.Connect {
		conn, _, err := m.open(ctx, name, next.Servers[name])
		if err != nil {
			discard()
			return err
		}
		prepared[name] = conn
	}

	m.mu.Lock()
	replaced := make(map[string]*connection, len(prepared)+len(diff.Disconnect))
	for _, name := range diff.Disconnect {
		replaced[name] = m.connections[name]
	}
	for name := range prepared {
		replaced[name] = m.connections[name]
	}
	for _, name := range diff.Disconnect {
		kind := ""
		if old := replaced[name]; old != nil {
			kind = old.status.Transport
		}
		m.connections[name] = &connection{status: ServerStatus{Name: name, Transport: kind, State: "disconnected"}}
	}
	for name, conn := range prepared {
		m.connections[name] = conn
	}
	m.configured = next
	var err error
	if m.publish != nil {
		err = m.publish(m.catalogLocked())
	}
	if err != nil {
		for name, old := range replaced {
			if old == nil {
				delete(m.connections, name)
			} else {
				m.connections[name] = old
			}
		}
		m.configured = previous
	}
	m.mu.Unlock()
	if err != nil {
		discard()
		return err
	}
	for _, old := range replaced {
		if old != nil && old.session != nil {
			_ = old.session.Close()
		}
	}
	for name, conn := range prepared {
		go m.watchConnection(name, conn.session)
	}
	return nil
}
