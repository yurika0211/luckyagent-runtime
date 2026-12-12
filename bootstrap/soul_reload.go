package bootstrap

import (
	"os"
	"strings"
	"time"

	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/soul"
)

// SoulFile is the mtime and size of the file last copied into a soul value.
type SoulFile struct {
	Path    string
	ModTime time.Time
	Size    int64
	Exists  bool
}

// SoulSnapshot records the file a soul value was loaded from.
func SoulSnapshot(s *soul.Soul) SoulFile {
	if s == nil || strings.TrimSpace(s.FilePath) == "" {
		return SoulFile{}
	}
	info, err := os.Stat(s.FilePath)
	if err != nil || info.IsDir() {
		return SoulFile{Path: s.FilePath}
	}
	return SoulFile{Path: s.FilePath, ModTime: info.ModTime(), Size: info.Size(), Exists: true}
}

// ReloadSoul returns the soul the next prompt should read. seen is the file
// stamp captured when current was loaded. A missing or unreadable file keeps
// the previous value. An unchanged stamp returns the same pointer. A path
// change or a settled edit returns a new value and its stamp.
func ReloadSoul(current *soul.Soul, seen SoulFile, cfg *config.Config) (*soul.Soul, SoulFile, bool) {
	path := ""
	if cfg != nil {
		path = strings.TrimSpace(cfg.SoulPath)
	}
	if path == "" {
		if current == nil {
			return soul.Default(), SoulFile{}, true
		}
		return current, seen, false
	}
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		if current == nil {
			return soul.Default(), SoulFile{}, true
		}
		return current, seen, false
	}
	stamp := SoulFile{Path: path, ModTime: info.ModTime(), Size: info.Size(), Exists: true}
	if current != nil && seen.Exists && seen.Path == path && seen.Size == stamp.Size && seen.ModTime.Equal(stamp.ModTime) {
		return current, seen, false
	}
	loaded, err := soul.Load(path)
	if err != nil {
		if current == nil {
			return soul.Default(), SoulFile{}, true
		}
		return current, seen, false
	}
	if current != nil && current.FilePath == path && current.Content == loaded.Content {
		return current, stamp, false
	}
	return loaded, stamp, true
}
