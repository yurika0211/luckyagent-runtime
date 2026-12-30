package behavior

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	_ "github.com/mattn/go-sqlite3"
)

// Store is the behavior event and batch database. It is a separate file from
// the dry-run estimator store so the old Gate remains the only proactive
// execution entry until an explicit cutover.
type Store struct {
	db *sql.DB
}

// Open opens or creates the behavior database. Times are stored as UTC RFC3339.
func Open(path string) (*Store, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, fmt.Errorf("behavior store path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create behavior store dir: %w", err)
	}
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=on")
	if err != nil {
		return nil, fmt.Errorf("open behavior sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	store := &Store{db: db}
	if err := store.init(); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := store.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

// migrate adds columns introduced after the first behavior schema. CREATE
// TABLE IF NOT EXISTS does not alter a database that already exists.
func (s *Store) migrate() error {
	var found int
	if err := s.db.QueryRow(`
		SELECT COUNT(*) FROM pragma_table_info('behavior_batches')
		WHERE name = 'grant_generation'`).Scan(&found); err != nil {
		return err
	}
	if found == 0 {
		if _, err := s.db.Exec(`ALTER TABLE behavior_batches ADD COLUMN grant_generation INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	for _, column := range []struct{ name, decl string }{
		{"device_id", "TEXT NOT NULL DEFAULT ''"},
		{"source", "TEXT NOT NULL DEFAULT ''"},
		{"claimed_at", "TEXT NOT NULL DEFAULT ''"},
		{"attempt", "INTEGER NOT NULL DEFAULT 0"},
	} {
		var present int
		if err := s.db.QueryRow(`
			SELECT COUNT(*) FROM pragma_table_info('behavior_batches') WHERE name = ?`, column.name).Scan(&present); err != nil {
			return err
		}
		if present == 0 {
			stmt := fmt.Sprintf(`ALTER TABLE behavior_batches ADD COLUMN %s %s`, column.name, column.decl)
			if _, err := s.db.Exec(stmt); err != nil {
				return err
			}
		}
	}
	for _, column := range []struct{ name, decl string }{
		{"app_id", "TEXT NOT NULL DEFAULT ''"},
		{"started_at", "TEXT NOT NULL DEFAULT ''"},
		{"ended_at", "TEXT NOT NULL DEFAULT ''"},
		{"duration_sec", "INTEGER NOT NULL DEFAULT 0"},
		{"activity_state", "TEXT NOT NULL DEFAULT ''"},
	} {
		var present int
		if err := s.db.QueryRow(`
			SELECT COUNT(*) FROM pragma_table_info('behavior_events') WHERE name = ?`, column.name).Scan(&present); err != nil {
			return err
		}
		if present == 0 {
			stmt := fmt.Sprintf(`ALTER TABLE behavior_events ADD COLUMN %s %s`, column.name, column.decl)
			if _, err := s.db.Exec(stmt); err != nil {
				return err
			}
		}
	}
	var validUntil int
	if err := s.db.QueryRow(`
		SELECT COUNT(*) FROM pragma_table_info('intent_snapshot_head') WHERE name = 'valid_until'`).Scan(&validUntil); err != nil {
		return err
	}
	if validUntil == 0 {
		if _, err := s.db.Exec(`ALTER TABLE intent_snapshot_head ADD COLUMN valid_until TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	for _, column := range []struct{ name, decl string }{
		{"source", "TEXT NOT NULL DEFAULT ''"},
		{"device_id", "TEXT NOT NULL DEFAULT ''"},
		{"consumed", "INTEGER NOT NULL DEFAULT 0"},
		// consume_reason names why this snapshot was or was not applied.
		// consumed stays a flag. An empty reason means this process has not
		// recorded a result yet.
		{"consume_reason", "TEXT NOT NULL DEFAULT ''"},
	} {
		var present int
		if err := s.db.QueryRow(`
			SELECT COUNT(*) FROM pragma_table_info('intent_snapshots') WHERE name = ?`, column.name).Scan(&present); err != nil {
			return err
		}
		if present == 0 {
			stmt := fmt.Sprintf(`ALTER TABLE intent_snapshots ADD COLUMN %s %s`, column.name, column.decl)
			if _, err := s.db.Exec(stmt); err != nil {
				return err
			}
		}
	}
	var deviceCol int
	if err := s.db.QueryRow(`
		SELECT COUNT(*) FROM pragma_table_info('behavior_grants') WHERE name = 'device_id'`).Scan(&deviceCol); err != nil {
		return err
	}
	if deviceCol == 0 {
		// SQLite cannot add a column into a composite primary key. Rebuild the
		// grant table so each device has its own generation.
		if _, err := s.db.Exec(`
			CREATE TABLE behavior_grants_v2 (
				scope_id TEXT NOT NULL,
				source TEXT NOT NULL,
				device_id TEXT NOT NULL DEFAULT '',
				generation INTEGER NOT NULL,
				authorized INTEGER NOT NULL,
				paused INTEGER NOT NULL,
				updated_at TEXT NOT NULL,
				PRIMARY KEY (scope_id, source, device_id)
			);
			INSERT INTO behavior_grants_v2 (scope_id, source, device_id, generation, authorized, paused, updated_at)
			SELECT scope_id, source, '', generation, authorized, paused, updated_at FROM behavior_grants;
			DROP TABLE behavior_grants;
			ALTER TABLE behavior_grants_v2 RENAME TO behavior_grants;
		`); err != nil {
			return err
		}
	}
	var eventPKCount int
	if err := s.db.QueryRow(`
		SELECT COUNT(*) FROM pragma_table_info('behavior_events') WHERE pk > 0`).Scan(&eventPKCount); err != nil {
		return err
	}
	if eventPKCount < 2 {
		// Rebuild behavior_events to scope event_id uniqueness by (scope_id, event_id).
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(`
			CREATE TABLE behavior_events_v2 (
				event_id TEXT NOT NULL,
				device_id TEXT NOT NULL,
				source TEXT NOT NULL,
				app_id TEXT NOT NULL DEFAULT '',
				grant_generation INTEGER NOT NULL,
				scope_id TEXT NOT NULL,
				summary TEXT NOT NULL,
				activity_state TEXT NOT NULL DEFAULT '',
				observed_at TEXT NOT NULL,
				started_at TEXT NOT NULL DEFAULT '',
				ended_at TEXT NOT NULL DEFAULT '',
				duration_sec INTEGER NOT NULL DEFAULT 0,
				received_at TEXT NOT NULL,
				expires_at TEXT NOT NULL,
				batch_id TEXT,
				PRIMARY KEY (scope_id, event_id)
			);
			INSERT INTO behavior_events_v2 (
				event_id, device_id, source, app_id, grant_generation, scope_id, summary,
				activity_state, observed_at, started_at, ended_at, duration_sec,
				received_at, expires_at, batch_id
			) SELECT event_id, device_id, source, app_id, grant_generation, scope_id, summary,
				activity_state, observed_at, started_at, ended_at, duration_sec,
				received_at, expires_at, batch_id FROM behavior_events;
			DROP TABLE behavior_events;
			ALTER TABLE behavior_events_v2 RENAME TO behavior_events;
			CREATE INDEX IF NOT EXISTS behavior_events_open
				ON behavior_events (scope_id, expires_at)
				WHERE batch_id IS NULL;
		`); err != nil {
			_ = tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	var batchEventScope int
	if err := s.db.QueryRow(`
		SELECT COUNT(*) FROM pragma_table_info('behavior_batch_events') WHERE name = 'scope_id'`).Scan(&batchEventScope); err != nil {
		return err
	}
	if batchEventScope == 0 {
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(`
			CREATE TABLE behavior_batch_events_v2 (
				batch_id TEXT NOT NULL,
				scope_id TEXT NOT NULL DEFAULT '',
				event_id TEXT NOT NULL,
				position INTEGER NOT NULL,
				PRIMARY KEY (batch_id, event_id),
				UNIQUE (scope_id, event_id)
			);
			INSERT INTO behavior_batch_events_v2 (batch_id, scope_id, event_id, position)
			SELECT bbe.batch_id, COALESCE(bb.scope_id, ''), bbe.event_id, bbe.position
			FROM behavior_batch_events bbe
			LEFT JOIN behavior_batches bb ON bb.batch_id = bbe.batch_id;
			DROP TABLE behavior_batch_events;
			ALTER TABLE behavior_batch_events_v2 RENAME TO behavior_batch_events;
		`); err != nil {
			_ = tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) init() error {
	_, err := s.db.Exec(`
		CREATE TABLE IF NOT EXISTS behavior_events (
			event_id TEXT NOT NULL,
			device_id TEXT NOT NULL,
			source TEXT NOT NULL,
			app_id TEXT NOT NULL DEFAULT '',
			grant_generation INTEGER NOT NULL,
			scope_id TEXT NOT NULL,
			summary TEXT NOT NULL,
			activity_state TEXT NOT NULL DEFAULT '',
			observed_at TEXT NOT NULL,
			started_at TEXT NOT NULL DEFAULT '',
			ended_at TEXT NOT NULL DEFAULT '',
			duration_sec INTEGER NOT NULL DEFAULT 0,
			received_at TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			batch_id TEXT,
			PRIMARY KEY (scope_id, event_id)
		);
		CREATE TABLE IF NOT EXISTS behavior_batches (
			batch_id TEXT PRIMARY KEY,
			seq INTEGER NOT NULL,
			scope_id TEXT NOT NULL,
			device_id TEXT NOT NULL DEFAULT '',
			source TEXT NOT NULL DEFAULT '',
			state TEXT NOT NULL,
			grant_generation INTEGER NOT NULL DEFAULT 0,
			sealed_at TEXT NOT NULL,
			claimed_at TEXT NOT NULL DEFAULT '',
			attempt INTEGER NOT NULL DEFAULT 0,
			UNIQUE (scope_id, seq)
		);
		CREATE TABLE IF NOT EXISTS intent_snapshots (
			snapshot_id TEXT PRIMARY KEY,
			seq INTEGER NOT NULL,
			source_batch_id TEXT NOT NULL,
			scope_id TEXT NOT NULL,
			body TEXT NOT NULL,
			observed_until TEXT NOT NULL,
			valid_until TEXT NOT NULL,
			authorization_scope TEXT NOT NULL,
			grant_generation INTEGER NOT NULL,
			current INTEGER NOT NULL,
			source TEXT NOT NULL DEFAULT '',
			device_id TEXT NOT NULL DEFAULT '',
			consumed INTEGER NOT NULL DEFAULT 0,
			consume_reason TEXT NOT NULL DEFAULT ''
		);
		CREATE TABLE IF NOT EXISTS intent_snapshot_head (
			scope_id TEXT PRIMARY KEY,
			seq INTEGER NOT NULL,
			snapshot_id TEXT NOT NULL,
			valid_until TEXT NOT NULL DEFAULT ''
		);
		CREATE TABLE IF NOT EXISTS behavior_upload (
			scope_id TEXT PRIMARY KEY,
			enabled INTEGER NOT NULL,
			updated_at TEXT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS behavior_publish_gate (
			scope_id TEXT PRIMARY KEY,
			owner TEXT NOT NULL DEFAULT '',
			lease_ns INTEGER NOT NULL DEFAULT 0,
			reason TEXT NOT NULL DEFAULT '',
			failures INTEGER NOT NULL DEFAULT 0,
			retry_ns INTEGER NOT NULL DEFAULT 0
		);
		CREATE TABLE IF NOT EXISTS behavior_budget (
			scope_id TEXT NOT NULL,
			day TEXT NOT NULL,
			tokens INTEGER NOT NULL,
			PRIMARY KEY (scope_id, day)
		);
		CREATE TABLE IF NOT EXISTS behavior_grants (
			scope_id TEXT NOT NULL,
			source TEXT NOT NULL,
			device_id TEXT NOT NULL DEFAULT '',
			generation INTEGER NOT NULL,
			authorized INTEGER NOT NULL,
			paused INTEGER NOT NULL,
			updated_at TEXT NOT NULL,
			PRIMARY KEY (scope_id, source, device_id)
		);
		CREATE TABLE IF NOT EXISTS behavior_proposals (
			scope_id TEXT NOT NULL,
			fingerprint TEXT NOT NULL,
			proposal_id TEXT NOT NULL,
			snapshot_seq INTEGER NOT NULL,
			body TEXT NOT NULL,
			open INTEGER NOT NULL,
			PRIMARY KEY (scope_id, fingerprint)
		);
		CREATE TABLE IF NOT EXISTS behavior_batch_events (
			batch_id TEXT NOT NULL,
			scope_id TEXT NOT NULL DEFAULT '',
			event_id TEXT NOT NULL,
			position INTEGER NOT NULL,
			PRIMARY KEY (batch_id, event_id),
			UNIQUE (scope_id, event_id)
		);
		CREATE INDEX IF NOT EXISTS behavior_events_open
			ON behavior_events (scope_id, expires_at)
			WHERE batch_id IS NULL;
		CREATE TABLE IF NOT EXISTS proactive_recommendations (
			recommendation_id TEXT PRIMARY KEY,
			scope_id TEXT NOT NULL,
			task_id TEXT NOT NULL,
			session_id TEXT NOT NULL,
			result_ref TEXT NOT NULL,
			safe_title TEXT NOT NULL,
			safe_summary TEXT NOT NULL,
			state TEXT NOT NULL,
			evaluated_intent_seq INTEGER NOT NULL DEFAULT 0,
			evaluated_activity_state TEXT NOT NULL DEFAULT '',
			policy_version TEXT NOT NULL DEFAULT '',
			grant_source TEXT NOT NULL DEFAULT '',
			grant_device_id TEXT NOT NULL DEFAULT '',
			grant_generation INTEGER NOT NULL DEFAULT 0,
			needs_revalidation INTEGER NOT NULL DEFAULT 0,
			evaluation_count INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS attention_daily_budget (
			scope_id TEXT NOT NULL,
			day TEXT NOT NULL,
			used_count INTEGER NOT NULL DEFAULT 0,
			last_consumed_at TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (scope_id, day)
		);
		CREATE TABLE IF NOT EXISTS attention_reservations (
			reservation_id TEXT PRIMARY KEY,
			scope_id TEXT NOT NULL,
			day TEXT NOT NULL,
			recommendation_id TEXT NOT NULL,
			device_id TEXT NOT NULL,
			state TEXT NOT NULL,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS delivery_claims (
			recommendation_id TEXT PRIMARY KEY,
			scope_id TEXT NOT NULL,
			device_id TEXT NOT NULL,
			claim_token TEXT NOT NULL,
			state TEXT NOT NULL,
			reservation_id TEXT NOT NULL,
			claimed_at TEXT NOT NULL,
			acked_at TEXT NOT NULL DEFAULT ''
		);
		CREATE TABLE IF NOT EXISTS proactive_task_bindings (
			task_id TEXT PRIMARY KEY,
			scope_id TEXT NOT NULL,
			proposal_id TEXT NOT NULL,
			snapshot_seq INTEGER NOT NULL,
			grant_source TEXT NOT NULL,
			grant_device_id TEXT NOT NULL,
			grant_generation INTEGER NOT NULL,
			state TEXT NOT NULL,
			pause_requested INTEGER NOT NULL DEFAULT 0,
			needs_revalidation INTEGER NOT NULL DEFAULT 0,
			result_summary TEXT NOT NULL DEFAULT '',
			updated_at TEXT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS behavior_decisions (
			decision_id TEXT PRIMARY KEY,
			scope_id TEXT NOT NULL,
			snapshot_seq INTEGER NOT NULL,
			action TEXT NOT NULL,
			evidence_ids TEXT NOT NULL DEFAULT '[]',
			confidence REAL NOT NULL DEFAULT 0,
			expected_value REAL NOT NULL DEFAULT 0,
			title TEXT NOT NULL DEFAULT '',
			message TEXT NOT NULL DEFAULT '',
			project TEXT NOT NULL DEFAULT '',
			goal TEXT NOT NULL DEFAULT '',
			question TEXT NOT NULL DEFAULT '',
			reason TEXT NOT NULL DEFAULT '',
			budget_tokens INTEGER NOT NULL DEFAULT 0,
			expires_at TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL
		);
	`)
	return err
}

// InsertEvent writes one event. A repeated event_id is a no-op and reports
// inserted=false. It does not create a second row. The caller supplies the
// generation; Collector.Record uses InsertAuthorized so the stored grant and
// the row are written in one transaction.
func (s *Store) InsertEvent(ctx context.Context, event BehaviorEvent) (bool, error) {
	if err := validateEvent(event); err != nil {
		return false, err
	}
	return insertEvent(ctx, s.db, event)
}

func insertEvent(ctx context.Context, exec interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, event BehaviorEvent) (bool, error) {
	started := event.StartedAt
	if started.IsZero() {
		started = event.ObservedAt
	}
	ended := event.EndedAt
	if ended.IsZero() {
		ended = started
		if event.DurationSec > 0 {
			ended = started.Add(time.Duration(event.DurationSec) * time.Second)
		}
	}
	dur := event.DurationSec
	if dur <= 0 && !ended.Before(started) {
		dur = int64(ended.Sub(started).Seconds())
	}
	actState := strings.TrimSpace(event.ActivityState)
	if actState == "" {
		actState = ActivityActive
	}
	res, err := exec.ExecContext(ctx, `
		INSERT INTO behavior_events (
			event_id, device_id, source, app_id, grant_generation, scope_id, summary,
			activity_state, observed_at, started_at, ended_at, duration_sec, received_at, expires_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(scope_id, event_id) DO NOTHING`,
		event.EventID,
		event.DeviceID,
		event.Source,
		event.AppID,
		event.GrantGeneration,
		event.ScopeID,
		event.Summary,
		actState,
		utc(event.ObservedAt),
		utc(started),
		utc(ended),
		dur,
		utc(event.ReceivedAt),
		utc(event.ExpiresAt),
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// ExtendEventEpisode updates the ended_at, duration_sec, activity_state, and
// expires_at of an unsealed event episode if its device grant is still active
// at grantGeneration. Returns false if the grant changed, paused, or the event
// was already sealed or dropped.
func (s *Store) ExtendEventEpisode(
	ctx context.Context,
	scopeID, eventID, source, deviceID string,
	grantGeneration uint64,
	endedAt, newExpiresAt time.Time,
	activityState string,
) (bool, error) {
	if s == nil || s.db == nil || strings.TrimSpace(eventID) == "" || grantGeneration == 0 {
		return false, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	var gen uint64
	var auth, paused int
	err = tx.QueryRowContext(ctx, `
		SELECT generation, authorized, paused FROM behavior_grants
		WHERE scope_id = ? AND source = ? AND device_id = ?`,
		scopeID, source, deviceKey(deviceID)).Scan(&gen, &auth, &paused)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (auth != 1 || paused != 0 || gen != grantGeneration)) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	var startedRaw, oldExpiresRaw string
	err = tx.QueryRowContext(ctx, `
		SELECT COALESCE(NULLIF(started_at, ''), observed_at), expires_at
		FROM behavior_events
		WHERE scope_id = ? AND event_id = ? AND batch_id IS NULL AND grant_generation = ?`,
		scopeID, eventID, grantGeneration).Scan(&startedRaw, &oldExpiresRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	startedAt, err := time.Parse(time.RFC3339Nano, startedRaw)
	if err != nil {
		startedAt = endedAt
	}
	dur := int64(0)
	if !endedAt.Before(startedAt) {
		dur = int64(endedAt.Sub(startedAt).Seconds())
	}
	expStr := oldExpiresRaw
	if !newExpiresAt.IsZero() {
		expStr = utc(newExpiresAt)
	}
	state := strings.TrimSpace(activityState)
	if state == "" {
		state = ActivityForegroundDwell
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE behavior_events
		SET ended_at = ?, duration_sec = ?, activity_state = ?, expires_at = ?
		WHERE scope_id = ? AND event_id = ? AND batch_id IS NULL AND grant_generation = ?`,
		utc(endedAt), dur, state, expStr, scopeID, eventID, grantGeneration)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// InsertAuthorized reads the device grant and inserts the event in one
// immediate transaction. A concurrent revoke either commits first, so this
// insert sees the new generation and writes nothing, or commits second and
// deletes this still-unsealed row.
func (s *Store) InsertAuthorized(ctx context.Context, event BehaviorEvent) (bool, error) {
	if err := validateEvent(event); err != nil {
		return false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	var generation uint64
	var authorized, paused int
	err = tx.QueryRowContext(ctx, `
		SELECT generation, authorized, paused FROM behavior_grants
		WHERE scope_id = ? AND source = ? AND device_id = ?`,
		event.ScopeID, event.Source, deviceKey(event.DeviceID)).Scan(&generation, &authorized, &paused)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (authorized != 1 || paused != 0)) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// A delayed observation carries the generation it was collected under.
	// Re-authorization must not relabel that row as the new generation.
	// A missing generation is not the current generation. The caller has to
	// send the generation the runtime already stored.
	if event.GrantGeneration == 0 || event.GrantGeneration != generation {
		return false, nil
	}
	inserted, err := insertEvent(ctx, tx, event)
	if err != nil || !inserted {
		return inserted, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// SealPolicy configures episode-aware sealing across authorized sources.
type SealPolicy struct {
	BatchSize int
	// MaxWindow is a hard deadline measured from the oldest open event. It
	// seals any non-empty group once elapsed, regardless of event duration.
	MaxWindow time.Duration
	// MinActiveSec is retained for source compatibility and no longer gates
	// the MaxWindow deadline.
	MinActiveSec int64
	CrossSource  bool
}

// GrantLineage identifies one source grant that contributed to a batch.
type GrantLineage struct {
	Source          string
	DeviceID        string
	GrantGeneration uint64
}

// SealWithPolicy seals open unexpired events according to policy. When
// CrossSource is true it aggregates open authorized events across sources on
// the same device. When false, each device/source/grant group is sealed
// independently. Either mode seals when BatchSize is reached or when
// MaxWindow has elapsed since the oldest open event in the candidate group.
// MaxWindow is a hard deadline for any non-empty group, even one short event.
func (s *Store) SealWithPolicy(ctx context.Context, scopeID string, policy SealPolicy, now time.Time) (BehaviorBatch, error) {
	if !policy.CrossSource && policy.MaxWindow <= 0 {
		return s.Seal(ctx, scopeID, policy.BatchSize, now)
	}
	scopeID = strings.TrimSpace(scopeID)
	if scopeID == "" {
		return BehaviorBatch{}, fmt.Errorf("behavior: scope_id is required")
	}
	if policy.BatchSize <= 0 {
		return BehaviorBatch{}, fmt.Errorf("behavior: batch size must be positive")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if _, err := s.db.ExecContext(ctx, `
		DELETE FROM behavior_events
		WHERE scope_id = ? AND batch_id IS NULL AND expires_at <= ?`,
		scopeID, utc(now)); err != nil {
		return BehaviorBatch{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return BehaviorBatch{}, err
	}
	defer func() { _ = tx.Rollback() }()

	type openRow struct {
		id       string
		device   string
		source   string
		gen      uint64
		started  time.Time
		observed time.Time
	}
	type groupKey struct {
		device string
		source string
		gen    uint64
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT e.event_id, e.device_id, e.source, e.grant_generation,
			COALESCE(NULLIF(e.started_at, ''), e.observed_at),
			e.observed_at
		FROM behavior_events AS e
		JOIN behavior_grants AS g
		  ON g.scope_id = e.scope_id
		 AND g.source = e.source
		 AND g.device_id = e.device_id
		 AND g.authorized = 1
		 AND g.paused = 0
		 AND g.generation = e.grant_generation
		WHERE e.scope_id = ? AND e.batch_id IS NULL AND e.expires_at > ?
		ORDER BY COALESCE(NULLIF(e.started_at, ''), e.observed_at) ASC, e.event_id ASC`,
		scopeID, utc(now))
	if err != nil {
		return BehaviorBatch{}, err
	}
	byGroup := make(map[groupKey][]openRow)
	var groupOrder []groupKey
	for rows.Next() {
		var r openRow
		var startedRaw, obsRaw string
		if err := rows.Scan(&r.id, &r.device, &r.source, &r.gen, &startedRaw, &obsRaw); err != nil {
			_ = rows.Close()
			return BehaviorBatch{}, err
		}
		if t, perr := time.Parse(time.RFC3339Nano, startedRaw); perr == nil {
			r.started = t.UTC()
		}
		if t, perr := time.Parse(time.RFC3339Nano, obsRaw); perr == nil {
			r.observed = t.UTC()
		}
		if r.started.IsZero() {
			r.started = r.observed
		}
		key := groupKey{device: r.device}
		if !policy.CrossSource {
			key = groupKey{device: r.device, source: r.source, gen: r.gen}
		}
		if _, ok := byGroup[key]; !ok {
			groupOrder = append(groupOrder, key)
		}
		byGroup[key] = append(byGroup[key], r)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return BehaviorBatch{}, err
	}
	_ = rows.Close()

	var chosenDevice string
	var chosenRows []openRow
	maxPending := 0
	for _, key := range groupOrder {
		list := byGroup[key]
		if len(list) > maxPending {
			maxPending = len(list)
		}
		if len(list) >= policy.BatchSize {
			chosenDevice = key.device
			chosenRows = list[:policy.BatchSize]
			break
		}
		if policy.MaxWindow > 0 && len(list) > 0 {
			earliest := list[0].started
			if !earliest.IsZero() && !now.Before(earliest.Add(policy.MaxWindow)) {
				chosenDevice = key.device
				chosenRows = list
				break
			}
		}
	}
	if len(chosenRows) == 0 {
		return BehaviorBatch{}, ErrNotEnoughEvents{Have: maxPending, Need: policy.BatchSize}
	}

	batchSource := chosenRows[0].source
	batchGen := chosenRows[0].gen
	ids := make([]string, 0, len(chosenRows))
	for _, item := range chosenRows {
		ids = append(ids, item.id)
		if item.source != batchSource {
			batchSource = "mixed"
		}
		if item.gen > batchGen {
			batchGen = item.gen
		}
	}

	var seq uint64
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(seq), 0) + 1 FROM behavior_batches WHERE scope_id = ?`,
		scopeID).Scan(&seq); err != nil {
		return BehaviorBatch{}, err
	}
	batch := BehaviorBatch{
		BatchID:         uuid.NewString(),
		Seq:             seq,
		ScopeID:         scopeID,
		DeviceID:        chosenDevice,
		Source:          batchSource,
		State:           BatchSealed,
		EventIDs:        ids,
		GrantGeneration: batchGen,
		SealedAt:        now.UTC(),
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO behavior_batches (batch_id, seq, scope_id, device_id, source, state, grant_generation, sealed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		batch.BatchID, batch.Seq, batch.ScopeID, batch.DeviceID, batch.Source, batch.State, batch.GrantGeneration, utc(batch.SealedAt)); err != nil {
		return BehaviorBatch{}, err
	}
	for i, id := range ids {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO behavior_batch_events (batch_id, scope_id, event_id, position)
			VALUES (?, ?, ?, ?)`, batch.BatchID, scopeID, id, i); err != nil {
			return BehaviorBatch{}, err
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE behavior_events SET batch_id = ?
			WHERE scope_id = ? AND event_id = ? AND batch_id IS NULL`, batch.BatchID, scopeID, id)
		if err != nil {
			return BehaviorBatch{}, err
		}
		changed, err := res.RowsAffected()
		if err != nil || changed != 1 {
			return BehaviorBatch{}, fmt.Errorf("behavior: event %s was sealed concurrently", id)
		}
	}
	if err := tx.Commit(); err != nil {
		return BehaviorBatch{}, err
	}
	return batch, nil
}

// BatchEpisodes loads all ActivityEpisodes belonging to batchID in timeline order.
func (s *Store) BatchEpisodes(ctx context.Context, batchID string) ([]ActivityEpisode, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT e.event_id, e.device_id, e.source, e.app_id, e.grant_generation,
			e.scope_id, e.summary, e.activity_state, e.observed_at,
			COALESCE(NULLIF(e.started_at, ''), e.observed_at),
			COALESCE(NULLIF(e.ended_at, ''), COALESCE(NULLIF(e.started_at, ''), e.observed_at)),
			e.duration_sec
		FROM behavior_batch_events AS bbe
		JOIN behavior_events AS e
		  ON e.scope_id = bbe.scope_id AND e.event_id = bbe.event_id
		WHERE bbe.batch_id = ?
		ORDER BY bbe.position ASC`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var episodes []ActivityEpisode
	for rows.Next() {
		var ev BehaviorEvent
		var obsRaw, startRaw, endRaw string
		if err := rows.Scan(
			&ev.EventID, &ev.DeviceID, &ev.Source, &ev.AppID, &ev.GrantGeneration,
			&ev.ScopeID, &ev.Summary, &ev.ActivityState, &obsRaw, &startRaw, &endRaw, &ev.DurationSec,
		); err != nil {
			return nil, err
		}
		if t, perr := time.Parse(time.RFC3339Nano, obsRaw); perr == nil {
			ev.ObservedAt = t.UTC()
		}
		if t, perr := time.Parse(time.RFC3339Nano, startRaw); perr == nil {
			ev.StartedAt = t.UTC()
		}
		if t, perr := time.Parse(time.RFC3339Nano, endRaw); perr == nil {
			ev.EndedAt = t.UTC()
		}
		episodes = append(episodes, ev.ToEpisode())
	}
	return episodes, rows.Err()
}

// BatchGrantLineages returns the distinct source grants that contributed events
// to batchID.
func (s *Store) BatchGrantLineages(ctx context.Context, batchID string) ([]GrantLineage, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT DISTINCT e.source, e.device_id, e.grant_generation
		FROM behavior_batch_events AS bbe
		JOIN behavior_events AS e
		  ON e.scope_id = bbe.scope_id AND e.event_id = bbe.event_id
		WHERE bbe.batch_id = ?`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []GrantLineage
	for rows.Next() {
		var g GrantLineage
		if err := rows.Scan(&g.Source, &g.DeviceID, &g.GrantGeneration); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// Seal takes the oldest N unexpired, unsealed events in scope and writes one
// batch plus its seq in the same transaction. Events that expire at or before
// now are dropped from the open set first and do not count toward N. When
// fewer than N remain, the transaction rolls back and returns ErrNotEnoughEvents.
// Events inserted after this call stay unsealed.
func (s *Store) Seal(ctx context.Context, scopeID string, n int, now time.Time) (BehaviorBatch, error) {
	scopeID = strings.TrimSpace(scopeID)
	if scopeID == "" {
		return BehaviorBatch{}, fmt.Errorf("behavior: scope_id is required")
	}
	if n <= 0 {
		return BehaviorBatch{}, fmt.Errorf("behavior: batch size must be positive")
	}
	// Expired open rows are deleted in their own committed statement before
	// the seal transaction starts. A seal that then fails for size or mixed
	// generations must not put those rows back.
	if _, err := s.db.ExecContext(ctx, `
		DELETE FROM behavior_events
		WHERE scope_id = ? AND batch_id IS NULL AND expires_at <= ?`,
		scopeID, utc(now)); err != nil {
		return BehaviorBatch{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return BehaviorBatch{}, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT event_id, device_id, source, grant_generation FROM behavior_events
		WHERE scope_id = ? AND batch_id IS NULL AND expires_at > ?
		ORDER BY received_at, event_id`, scopeID, utc(now))
	if err != nil {
		return BehaviorBatch{}, err
	}
	type grantKey struct {
		device     string
		source     string
		generation uint64
	}
	groups := make(map[grantKey][]string)
	var chosen grantKey
	var ids []string
	var maxPending int
	for rows.Next() {
		var id, device, source string
		var generation uint64
		if err := rows.Scan(&id, &device, &source, &generation); err != nil {
			_ = rows.Close()
			return BehaviorBatch{}, err
		}
		key := grantKey{device: device, source: source, generation: generation}
		list := append(groups[key], id)
		groups[key] = list
		if len(list) > maxPending {
			maxPending = len(list)
		}
		if len(list) == n {
			chosen = key
			ids = list
			break
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return BehaviorBatch{}, err
	}
	_ = rows.Close()
	if len(ids) < n {
		return BehaviorBatch{}, ErrNotEnoughEvents{Have: maxPending, Need: n}
	}
	grant := chosen.generation

	var seq uint64
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(seq), 0) + 1 FROM behavior_batches WHERE scope_id = ?`,
		scopeID).Scan(&seq); err != nil {
		return BehaviorBatch{}, err
	}
	batch := BehaviorBatch{
		BatchID:         uuid.NewString(),
		Seq:             seq,
		ScopeID:         scopeID,
		DeviceID:        chosen.device,
		Source:          chosen.source,
		State:           BatchSealed,
		EventIDs:        ids,
		GrantGeneration: grant,
		SealedAt:        now.UTC(),
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO behavior_batches (batch_id, seq, scope_id, device_id, source, state, grant_generation, sealed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		batch.BatchID, batch.Seq, batch.ScopeID, batch.DeviceID, batch.Source, batch.State, batch.GrantGeneration, utc(batch.SealedAt)); err != nil {
		return BehaviorBatch{}, err
	}
	for i, id := range ids {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO behavior_batch_events (batch_id, scope_id, event_id, position)
			VALUES (?, ?, ?, ?)`, batch.BatchID, scopeID, id, i); err != nil {
			return BehaviorBatch{}, err
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE behavior_events SET batch_id = ?
			WHERE scope_id = ? AND event_id = ? AND batch_id IS NULL`, batch.BatchID, scopeID, id)
		if err != nil {
			return BehaviorBatch{}, err
		}
		changed, err := res.RowsAffected()
		if err != nil {
			return BehaviorBatch{}, err
		}
		if changed != 1 {
			return BehaviorBatch{}, fmt.Errorf("behavior: event %s was sealed concurrently", id)
		}
	}
	if err := tx.Commit(); err != nil {
		return BehaviorBatch{}, err
	}
	return batch, nil
}

// RejectBatch marks a processing or sealed batch rejected. The events stay
// attached and are not sealed again. A decided batch is left unchanged.
func (s *Store) RejectBatch(ctx context.Context, batchID, reason string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE behavior_batches SET state = ?
		WHERE batch_id = ? AND state IN (?, ?)`,
		BatchRejected, batchID, BatchSealed, BatchProcessing)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("behavior: batch %s cannot be rejected (%s)", batchID, reason)
	}
	return nil
}

// ExpireBatch marks one batch expired. Later publishes do not call the model.
func (s *Store) ExpireBatch(ctx context.Context, batchID string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE behavior_batches SET state = ?
		WHERE batch_id = ? AND state IN (?, ?)`,
		BatchExpired, batchID, BatchSealed, BatchProcessing)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("behavior: batch %s cannot be expired", batchID)
	}
	return nil
}

// RecoverStaleProcessing returns every processing batch whose claim is older
// than claimedBefore to sealed and bumps nothing else. A batch claimed after
// that time stays processing, so a live model call is not restarted. The
// returned attempt is the claim generation that must not publish later.
func (s *Store) RecoverStaleProcessing(ctx context.Context, scopeID string, claimedBefore time.Time) ([]BehaviorBatch, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT batch_id, attempt FROM behavior_batches
		WHERE scope_id = ? AND state = ? AND claimed_at <> '' AND claimed_at <= ?`,
		scopeID, BatchProcessing, utc(claimedBefore))
	if err != nil {
		return nil, err
	}
	type stale struct {
		id      string
		attempt int
	}
	var found []stale
	for rows.Next() {
		var item stale
		if err := rows.Scan(&item.id, &item.attempt); err != nil {
			_ = rows.Close()
			return nil, err
		}
		found = append(found, item)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	var out []BehaviorBatch
	for _, item := range found {
		res, err := s.db.ExecContext(ctx, `
			UPDATE behavior_batches SET state = ?
			WHERE batch_id = ? AND state = ? AND attempt = ?`,
			BatchSealed, item.id, BatchProcessing, item.attempt)
		if err != nil {
			return nil, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n == 1 {
			out = append(out, BehaviorBatch{BatchID: item.id})
		}
	}
	return out, nil
}

// ClaimAttempt is the execution generation recorded when the batch moved to
// processing. Publish refuses a result whose attempt no longer matches.
func (s *Store) ClaimAttempt(ctx context.Context, batchID string) (int, error) {
	var attempt int
	err := s.db.QueryRowContext(ctx, `
		SELECT attempt FROM behavior_batches WHERE batch_id = ?`, batchID).Scan(&attempt)
	return attempt, err
}

// OpenCount is the number of unexpired events in scope that are not in a batch.
func (s *Store) OpenCount(ctx context.Context, scopeID string, now time.Time) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM behavior_events
		WHERE scope_id = ? AND batch_id IS NULL AND expires_at > ?`,
		scopeID, utc(now)).Scan(&n)
	return n, err
}

// OpenEventStats is the unsealed queue visibility used by health/status
// endpoints. OldestAge is the age of the oldest unexpired open event.
type OpenEventStats struct {
	Count     int           `json:"count"`
	OldestAge time.Duration `json:"-"`
}

// OpenStats reports how many unexpired events are waiting to be sealed and how
// old the oldest one is. A growing age beyond the configured batch window means
// sealing is stuck or the backlog is not eligible for any batch.
func (s *Store) OpenStats(ctx context.Context, scopeID string, now time.Time) (OpenEventStats, error) {
	var stats OpenEventStats
	var earliest sql.NullString
	if err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*), MIN(COALESCE(NULLIF(started_at, ''), observed_at))
		FROM behavior_events
		WHERE scope_id = ? AND batch_id IS NULL AND expires_at > ?`,
		scopeID, utc(now)).Scan(&stats.Count, &earliest); err != nil {
		return OpenEventStats{}, err
	}
	if stats.Count == 0 || !earliest.Valid || strings.TrimSpace(earliest.String) == "" {
		return stats, nil
	}
	t, err := time.Parse(time.RFC3339Nano, earliest.String)
	if err != nil {
		return stats, nil
	}
	if age := now.Sub(t); age > 0 {
		stats.OldestAge = age
	}
	return stats, nil
}

// BatchBySeq reads one sealed batch. The second result is false when absent.
func (s *Store) BatchBySeq(ctx context.Context, scopeID string, seq uint64) (BehaviorBatch, bool, error) {
	var batch BehaviorBatch
	err := s.db.QueryRowContext(ctx, `
		SELECT batch_id, seq, scope_id, device_id, source, state, grant_generation, sealed_at
		FROM behavior_batches WHERE scope_id = ? AND seq = ?`, scopeID, seq).Scan(
		&batch.BatchID, &batch.Seq, &batch.ScopeID, &batch.DeviceID, &batch.Source, &batch.State, &batch.GrantGeneration, scanTime(&batch.SealedAt))
	if errors.Is(err, sql.ErrNoRows) {
		return BehaviorBatch{}, false, nil
	}
	if err != nil {
		return BehaviorBatch{}, false, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT event_id FROM behavior_batch_events
		WHERE batch_id = ? ORDER BY position`, batch.BatchID)
	if err != nil {
		return BehaviorBatch{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return BehaviorBatch{}, false, err
		}
		batch.EventIDs = append(batch.EventIDs, id)
	}
	return batch, true, rows.Err()
}

func validateEvent(event BehaviorEvent) error {
	if strings.TrimSpace(event.EventID) == "" {
		return fmt.Errorf("behavior: event_id is required")
	}
	if strings.TrimSpace(event.DeviceID) == "" {
		return fmt.Errorf("behavior: device_id is required")
	}
	if strings.TrimSpace(event.Source) == "" {
		return fmt.Errorf("behavior: source is required")
	}
	if strings.TrimSpace(event.ScopeID) == "" {
		return fmt.Errorf("behavior: scope_id is required")
	}
	if event.ExpiresAt.IsZero() {
		return fmt.Errorf("behavior: expires_at is required")
	}
	return nil
}

func utc(t time.Time) string {
	// Fixed width keeps lexicographic order equal to time order. RFC3339Nano
	// drops trailing zeros, so "9.5s" would sort after "9.50s".
	return t.UTC().Format("2006-01-02T15:04:05.000000000Z")
}

type timeScanner struct {
	dst *time.Time
}

func scanTime(dst *time.Time) any { return &timeScanner{dst: dst} }

func (s *timeScanner) Scan(src any) error {
	text, ok := src.(string)
	if !ok {
		b, ok := src.([]byte)
		if !ok {
			return fmt.Errorf("behavior: time column has type %T", src)
		}
		text = string(b)
	}
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return err
	}
	*s.dst = parsed
	return nil
}
