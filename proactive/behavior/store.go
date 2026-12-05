// Package behavior persists redacted behavior events and sealed batches.
// It does not collect desktop events, call a model, or register with the
// legacy Gate/Executor.
package behavior

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

const (
	BatchSealed     = "sealed"
	BatchProcessing = "processing"
	BatchDecided    = "decided"
	BatchConsumed   = "consumed"
	BatchExpired    = "expired"
)

var (
	ErrBatchSize = errors.New("behavior batch size must be positive")
	ErrSummary   = errors.New("behavior event summary is required")
	ErrScope     = errors.New("behavior user and profile are required")
	ErrEvent     = errors.New("behavior event id, device and source are required")
)

// Event is one redacted observation. Raw sensitive text is not a field.
type Event struct {
	EventID         string
	UserID          string
	ProfileID       string
	DeviceID        string
	Source          string
	GrantGeneration int64
	Summary         string
	ExpiresAt       time.Time
	CreatedAt       time.Time
}

// Batch is an immutable sealed group of exactly N events.
type Batch struct {
	BatchID   string
	UserID    string
	ProfileID string
	Seq       int64
	State     string
	EventIDs  []string
	SealedAt  time.Time
}

// ModelCall is a test seam. Seal paths must not call it.
type ModelCall func(batch Batch) error

// Store owns behavior tables inside an existing SQLite connection.
type Store struct {
	db  *sql.DB
	mu  sync.Mutex
	now func() time.Time
}

func New(db *sql.DB) (*Store, error) {
	if db == nil {
		return nil, fmt.Errorf("sqlite db is required")
	}
	s := &Store{db: db, now: func() time.Time { return time.Now().UTC() }}
	if err := s.init(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) init() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS behavior_events (
			event_id TEXT NOT NULL,
			user_id TEXT NOT NULL,
			profile_id TEXT NOT NULL,
			device_id TEXT NOT NULL,
			source TEXT NOT NULL,
			grant_generation INTEGER NOT NULL,
			summary TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			created_at TEXT NOT NULL,
			batch_id TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (user_id, profile_id, event_id)
		)`,
		`CREATE TABLE IF NOT EXISTS behavior_batches (
			batch_id TEXT PRIMARY KEY,
			user_id TEXT NOT NULL,
			profile_id TEXT NOT NULL,
			seq INTEGER NOT NULL,
			state TEXT NOT NULL,
			sealed_at TEXT NOT NULL,
			UNIQUE (user_id, profile_id, seq)
		)`,
		`CREATE TABLE IF NOT EXISTS behavior_batch_events (
			batch_id TEXT NOT NULL,
			event_id TEXT NOT NULL,
			position INTEGER NOT NULL,
			PRIMARY KEY (batch_id, event_id)
		)`,
		`CREATE TABLE IF NOT EXISTS behavior_counters (
			user_id TEXT NOT NULL,
			profile_id TEXT NOT NULL,
			discarded INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (user_id, profile_id)
		)`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("init behavior store: %w", err)
		}
	}
	return nil
}

// Put inserts one unexpired event. A duplicate event_id is a no-op.
// When unsealed valid events reach batchSize, those events are sealed and a
// monotonic seq is allocated in the same transaction. batchSize is required
// from the caller; this package has no production default.
// The caller must hold no store lock. Put serializes writers so one N-group
// becomes one seq.
func (s *Store) Put(ev Event, batchSize int) (*Batch, bool, error) {
	if batchSize <= 0 {
		return nil, false, ErrBatchSize
	}
	if err := validate(ev); err != nil {
		return nil, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.putLocked(ev, batchSize)
}

func (s *Store) putLocked(ev Event, batchSize int) (*Batch, bool, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	inserted, err := insertEvent(tx, ev)
	if err != nil {
		return nil, false, err
	}
	sealed, err := sealIfReady(tx, ev.UserID, ev.ProfileID, batchSize, s.now())
	if err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return sealed, inserted, nil
}

// RecordDiscard counts a filtered observation. It does not insert an event
// and therefore cannot occupy a slot in N.
func (s *Store) RecordDiscard(userID, profileID, reason string) error {
	if strings.TrimSpace(userID) == "" || strings.TrimSpace(profileID) == "" {
		return ErrScope
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		`INSERT INTO behavior_counters(user_id, profile_id, discarded) VALUES (?, ?, 1)
		 ON CONFLICT(user_id, profile_id) DO UPDATE SET discarded = discarded + 1`,
		userID, profileID,
	)
	return err
}

func (s *Store) DiscardCount(userID, profileID string) (int, error) {
	var n int
	err := s.db.QueryRow(
		`SELECT discarded FROM behavior_counters WHERE user_id = ? AND profile_id = ?`,
		userID, profileID,
	).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return n, err
}

func validate(ev Event) error {
	if strings.TrimSpace(ev.UserID) == "" || strings.TrimSpace(ev.ProfileID) == "" {
		return ErrScope
	}
	if strings.TrimSpace(ev.EventID) == "" || strings.TrimSpace(ev.DeviceID) == "" || strings.TrimSpace(ev.Source) == "" {
		return ErrEvent
	}
	if strings.TrimSpace(ev.Summary) == "" {
		return ErrSummary
	}
	if ev.ExpiresAt.IsZero() {
		return fmt.Errorf("behavior event expires_at is required")
	}
	return nil
}

func insertEvent(tx *sql.Tx, ev Event) (bool, error) {
	created := ev.CreatedAt.UTC()
	if created.IsZero() {
		created = time.Now().UTC()
	}
	res, err := tx.Exec(
		`INSERT OR IGNORE INTO behavior_events(
			event_id, user_id, profile_id, device_id, source, grant_generation,
			summary, expires_at, created_at, batch_id)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '')`,
		ev.EventID, ev.UserID, ev.ProfileID, ev.DeviceID, ev.Source, ev.GrantGeneration,
		ev.Summary, ev.ExpiresAt.UTC().Format(time.RFC3339Nano), created.Format(time.RFC3339Nano),
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func sealIfReady(tx *sql.Tx, userID, profileID string, batchSize int, now time.Time) (*Batch, error) {
	now = now.UTC()
	rows, err := tx.Query(
		`SELECT event_id FROM behavior_events
		 WHERE user_id = ? AND profile_id = ? AND batch_id = '' AND expires_at > ?
		 ORDER BY created_at, event_id
		 LIMIT ?`,
		userID, profileID, now.Format(time.RFC3339Nano), batchSize,
	)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(ids) < batchSize {
		return nil, nil
	}
	var seq int64
	if err := tx.QueryRow(
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM behavior_batches WHERE user_id = ? AND profile_id = ?`,
		userID, profileID,
	).Scan(&seq); err != nil {
		return nil, err
	}
	batchID := fmt.Sprintf("%s/%s/%d", userID, profileID, seq)
	sealedAt := now.Format(time.RFC3339Nano)
	if _, err := tx.Exec(
		`INSERT INTO behavior_batches(batch_id, user_id, profile_id, seq, state, sealed_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		batchID, userID, profileID, seq, BatchSealed, sealedAt,
	); err != nil {
		return nil, err
	}
	for i, id := range ids {
		res, err := tx.Exec(
			`UPDATE behavior_events SET batch_id = ?
			 WHERE user_id = ? AND profile_id = ? AND event_id = ? AND batch_id = ''`,
			batchID, userID, profileID, id,
		)
		if err != nil {
			return nil, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n != 1 {
			return nil, fmt.Errorf("event %s was already sealed", id)
		}
		if _, err := tx.Exec(
			`INSERT INTO behavior_batch_events(batch_id, event_id, position) VALUES (?, ?, ?)`,
			batchID, id, i,
		); err != nil {
			return nil, err
		}
	}
	return &Batch{
		BatchID: batchID, UserID: userID, ProfileID: profileID,
		Seq: seq, State: BatchSealed, EventIDs: ids, SealedAt: now,
	}, nil
}

// OpenCount is the number of unsealed, unexpired events. Expired rows are
// excluded before the count. Sealed and consumed events are not recounted.
func (s *Store) OpenCount(userID, profileID string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	err := s.db.QueryRow(
		`SELECT COUNT(*) FROM behavior_events
		 WHERE user_id = ? AND profile_id = ? AND batch_id = '' AND expires_at > ?`,
		userID, profileID, s.now().UTC().Format(time.RFC3339Nano),
	).Scan(&n)
	return n, err
}

func (s *Store) EventRows(userID, profileID, eventID string) (int, error) {
	var n int
	err := s.db.QueryRow(
		`SELECT COUNT(*) FROM behavior_events WHERE user_id = ? AND profile_id = ? AND event_id = ?`,
		userID, profileID, eventID,
	).Scan(&n)
	return n, err
}

func (s *Store) Batch(userID, profileID string, seq int64) (Batch, bool, error) {
	var b Batch
	var sealed string
	err := s.db.QueryRow(
		`SELECT batch_id, user_id, profile_id, seq, state, sealed_at
		 FROM behavior_batches WHERE user_id = ? AND profile_id = ? AND seq = ?`,
		userID, profileID, seq,
	).Scan(&b.BatchID, &b.UserID, &b.ProfileID, &b.Seq, &b.State, &sealed)
	if errors.Is(err, sql.ErrNoRows) {
		return Batch{}, false, nil
	}
	if err != nil {
		return Batch{}, false, err
	}
	b.SealedAt, err = time.Parse(time.RFC3339Nano, sealed)
	if err != nil {
		return Batch{}, false, err
	}
	rows, err := s.db.Query(
		`SELECT event_id FROM behavior_batch_events WHERE batch_id = ? ORDER BY position`,
		b.BatchID,
	)
	if err != nil {
		return Batch{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return Batch{}, false, err
		}
		b.EventIDs = append(b.EventIDs, id)
	}
	return b, true, rows.Err()
}

func (s *Store) BatchCount(userID, profileID string) (int, error) {
	var n int
	err := s.db.QueryRow(
		`SELECT COUNT(*) FROM behavior_batches WHERE user_id = ? AND profile_id = ?`,
		userID, profileID,
	).Scan(&n)
	return n, err
}

// NoteModel is the recovery seam from issue #50. Reopening a store must not
// call it. Passing nil is valid.
func (s *Store) NoteModel(call ModelCall) {}

// DropExpired removes unsealed events whose expiry is at or before now.
// Those events never occupy a batch slot.
func (s *Store) DropExpired(userID, profileID string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.Exec(
		`DELETE FROM behavior_events
		 WHERE user_id = ? AND profile_id = ? AND batch_id = '' AND expires_at <= ?`,
		userID, profileID, s.now().UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	return int(n), err
}

// Summaries returns persisted summaries. Tests use this to prove a secret
// never landed in SQLite.
func (s *Store) Summaries() ([]string, error) {
	rows, err := s.db.Query(`SELECT summary FROM behavior_events`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var summary string
		if err := rows.Scan(&summary); err != nil {
			return nil, err
		}
		out = append(out, summary)
	}
	return out, rows.Err()
}
