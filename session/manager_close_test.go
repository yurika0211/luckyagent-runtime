package session

import (
	"os"
	"path/filepath"
	"testing"
)

func TestManagerCloseReleasesIndex(t *testing.T) {
	var absent *Manager
	for _, m := range []*Manager{absent, {}} {
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		dir := t.TempDir()
		m, err := NewManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		if m.index == nil {
			t.Skip("SQLite index not available")
		}
		if err := m.index.db.Ping(); err != nil {
			t.Fatal(err)
		}
		if err = m.Close(); err != nil {
			t.Fatal(err)
		}
		if err = m.Close(); err != nil {
			t.Fatal(err)
		}
		if err = m.index.db.Ping(); err == nil {
			t.Fatal("database remains open")
		}
		if err = os.Remove(filepath.Join(dir, sessionIndexName)); err != nil {
			t.Fatal(err)
		}
	}
}
