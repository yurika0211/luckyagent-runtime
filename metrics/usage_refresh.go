package metrics

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// The sidecar survives renames. Never unlink it: an old handle and a newly
// created lock file would allow two writers into the same critical section.
// Closing the handle (including on process exit) releases the lock.
func (l *UsageLedger) acquire(write bool) (*os.File, error) {
	flags := os.O_RDONLY
	if write {
		flags = os.O_CREATE | os.O_RDWR
	}
	f, err := os.OpenFile(l.path+".lock", flags, 0o600)
	if !write && errors.Is(err, os.ErrNotExist) {
		return nil, nil // legacy or empty ledger, no cooperating writer yet
	}
	if err != nil {
		return nil, fmt.Errorf("open usage lock: %w", err)
	}
	if err := lockUsage(f, write); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock usage ledger: %w", err)
	}
	return f, nil
}

// refreshForRead never creates files. If a first writer created the lock
// during an optimistic read, discard the candidate and retry under its lock.
func (l *UsageLedger) refreshForRead() error {
	for {
		lock, err := l.acquire(false)
		if err != nil {
			return err
		}
		if lock != nil {
			defer lock.Close()
			return l.refreshLocked()
		}
		next, tail, err := l.readChanges()
		if _, statErr := os.Stat(l.path + ".lock"); statErr == nil {
			continue
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		if err != nil {
			return err
		}
		l.apply(next, tail)
		return nil
	}
}

type usageSnapshot struct {
	active, backup os.FileInfo
	unterminated   bool
	records        []UsageRecord
	ids            map[string]int
}

// ID is opaque except for the versioned run encoding. A partial measurement
// and its replay use the same run key; unrelated "-partial" IDs stay distinct.
func usageID(id string) string {
	const prefix = "run-v1-"
	key := strings.TrimSuffix(id, "-partial")
	if key != id && strings.HasPrefix(key, prefix) && len(key) == len(prefix)+32 {
		if _, err := hex.DecodeString(key[len(prefix):]); err == nil {
			return key
		}
	}
	return id
}

func (s *usageSnapshot) appendRecord(rec UsageRecord) {
	if s.ids == nil {
		s.ids = make(map[string]int)
	}
	s.ids[usageID(rec.ID)]++
	s.records = append(s.records, rec)
	if len(s.records) > maxInMemoryUsageRecords {
		// Drop exactly the expired row, independent of the size of each
		// incremental read. Historical files may already have duplicate IDs.
		key := usageID(s.records[0].ID)
		s.ids[key]--
		if s.ids[key] == 0 {
			delete(s.ids, key)
		}
		s.records = s.records[1:]
	}
}

func (l *UsageLedger) refreshLocked() error {
	next, tail, err := l.readChanges()
	if err != nil {
		return err
	}
	l.apply(next, tail)
	return nil
}

func (l *UsageLedger) apply(next *usageSnapshot, tail bool) {
	if next == nil {
		return
	}
	if !tail {
		l.usageSnapshot = *next
		return
	}
	for _, rec := range next.records {
		l.appendRecord(rec)
	}
	l.active, l.unterminated = next.active, next.unterminated
}

func ledgerStat(path string) (os.FileInfo, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err == nil && !info.Mode().IsRegular() {
		return nil, fmt.Errorf("usage ledger is not a regular file")
	}
	return info, err
}

func unchanged(a, b os.FileInfo) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Size() == b.Size() && a.ModTime().Equal(b.ModTime()) && os.SameFile(a, b)
}

// Stage all changes before publishing them. A failed refresh must not advance
// an offset or expose a mixture of old and new generations.
func (l *UsageLedger) readChanges() (*usageSnapshot, bool, error) {
	backup, err := ledgerStat(l.path + ".1")
	if err != nil {
		return nil, false, err
	}
	active, err := ledgerStat(l.path)
	if err != nil {
		return nil, false, err
	}
	var next usageSnapshot
	if unchanged(l.backup, backup) {
		if unchanged(l.active, active) {
			return nil, false, nil
		}
		if l.active != nil && active != nil && !l.unterminated &&
			active.Size() > l.active.Size() && os.SameFile(l.active, active) {
			next.active, err = next.readFile(l.path, l.active.Size())
			return &next, true, err
		}
	}
	if backup != nil {
		next.backup, err = next.readFile(l.path+".1", 0)
		if err != nil {
			return nil, false, err
		}
	}
	next.unterminated = false
	if active != nil {
		next.active, err = next.readFile(l.path, 0)
	}
	return &next, false, err
}

func (s *usageSnapshot) readFile(path string, start int64) (os.FileInfo, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	// Save the identity of the open handle. On Windows, os.Stat may
	// resolve a pathname lazily, after it has already been replaced.
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() < start {
		return nil, io.ErrUnexpectedEOF
	}
	return info, s.readRows(io.NewSectionReader(f, start, info.Size()-start))
}

// A bad or oversized row must not hide subsequent valid usage. A legacy
// final record without a newline is readable, but its boundary isn't stable
// until the next append (which may also complete a torn row).
func (s *usageSnapshot) readRows(src io.Reader) error {
	r := bufio.NewReader(src)
	var line []byte
	var oversized bool
	for {
		fragment, err := r.ReadSlice('\n')
		if len(fragment) > 0 {
			s.unterminated = fragment[len(fragment)-1] != '\n'
		}
		if len(line)+len(fragment) > usageScannerMaxLineBytes {
			oversized = true
		}
		if err == bufio.ErrBufferFull {
			if !oversized {
				line = append(line, fragment...)
			}
			continue
		}
		if err != nil && err != io.EOF {
			return err
		}
		if !oversized {
			if len(line) > 0 {
				fragment = append(line, fragment...)
			}
			var rec UsageRecord
			if bytes.HasPrefix(bytes.TrimSpace(fragment), []byte("{")) && json.Unmarshal(fragment, &rec) == nil {
				s.appendRecord(rec)
			}
		}
		if err == io.EOF {
			return nil
		}
		line, oversized = line[:0], false
	}
}
