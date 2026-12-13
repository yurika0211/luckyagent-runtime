package bootstrap

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/soul"
)

func TestReloadSoulKeepsValueUntilFileChanges(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "SOUL.md")
	if err := os.WriteFile(path, []byte("first"), 0o644); err != nil {
		t.Fatal(err)
	}
	loaded, err := soul.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{SoulPath: path}
	seen := SoulSnapshot(loaded)
	same, stamp, changed := ReloadSoul(loaded, seen, cfg)
	if changed || same != loaded || !stamp.Exists {
		t.Fatal("unchanged file replaced the soul")
	}
	time.Sleep(20 * time.Millisecond)
	if err := os.WriteFile(path, []byte("second"), 0o644); err != nil {
		t.Fatal(err)
	}
	next, _, changed := ReloadSoul(loaded, seen, cfg)
	if !changed || next == loaded || next.Content != "second" {
		t.Fatalf("edit not reloaded: changed=%v content=%q", changed, next.Content)
	}
	missing := &config.Config{SoulPath: filepath.Join(dir, "missing.md")}
	kept, _, changed := ReloadSoul(next, SoulSnapshot(next), missing)
	if changed || kept != next {
		t.Fatal("unreadable path replaced the current soul")
	}
}
