package bootstrap

import (
	"github.com/yurika0211/luckyagent-runtime/session"
	"os"
	"path/filepath"
	"testing"
)

func TestComponentsReleaseSessionIndex(t *testing.T) {
	root := t.TempDir()
	sessions, err := session.NewManager(root)
	if err != nil {
		t.Fatal(err)
	}
	c := &Components{Sessions: sessions}
	for i := 0; i < 2; i++ {
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
	index := filepath.Join(root, "index.db")
	if _, err = os.Stat(index); os.IsNotExist(err) {
		t.Skip("SQLite index not available")
	}
	if err = os.Remove(index); err != nil {
		t.Fatal(err)
	}
}
