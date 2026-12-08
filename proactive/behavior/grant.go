package behavior

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SetGrant writes the only stored authorization for one scope, source, and
// device. A restart and another process read this row. A process-local map
// is not authority. Same-generation updates change pause and upload only.
func (s *Store) SetGrant(ctx context.Context, scopeID, source string, generation uint64, authorized, paused bool, now string) error {
	return s.SetDeviceGrant(ctx, scopeID, source, "", generation, authorized, paused, now)
}

// SetDeviceGrant writes one device's grant. An empty deviceID is the grant
// shared by devices that have not been named.
func (s *Store) SetDeviceGrant(ctx context.Context, scopeID, source, deviceID string, generation uint64, authorized, paused bool, now string) error {
	scopeID = strings.TrimSpace(scopeID)
	source = strings.TrimSpace(source)
	deviceID = strings.TrimSpace(deviceID)
	if scopeID == "" || source == "" {
		return fmt.Errorf("behavior: grant scope and source are required")
	}
	auth, pause := 0, 0
	if authorized {
		auth = 1
	}
	if paused {
		pause = 1
	}
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO behavior_grants (scope_id, source, device_id, generation, authorized, paused, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(scope_id, source, device_id) DO UPDATE SET
			authorized = excluded.authorized,
			paused = excluded.paused,
			updated_at = excluded.updated_at
		WHERE behavior_grants.generation = excluded.generation`,
		scopeID, source, deviceID, generation, auth, pause, now)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("behavior: grant generation %d for %s/%s does not match the stored row", generation, scopeID, source)
	}
	return nil
}

// GrantGeneration returns the local device's stored generation. authorized is
// false when the row is missing, paused, or explicitly unauthorized. An empty
// source reads the maximum generation across sources on that device and is
// authorized only when every one of those sources is authorized and unpaused.
// Another device's grant is not included.
func (s *Store) GrantGeneration(ctx context.Context, scopeID, source string) (uint64, bool, error) {
	device := deviceKey("")
	if strings.TrimSpace(source) != "" {
		return s.deviceGrant(ctx, scopeID, source, device)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT generation, authorized, paused FROM behavior_grants
		WHERE scope_id = ? AND device_id = ?`, scopeID, device)
	if err != nil {
		return 0, false, err
	}
	defer rows.Close()
	var max uint64
	var any bool
	ok := true
	for rows.Next() {
		var generation uint64
		var authorized, paused int
		if err := rows.Scan(&generation, &authorized, &paused); err != nil {
			return 0, false, err
		}
		any = true
		if generation > max {
			max = generation
		}
		if authorized != 1 || paused != 0 {
			ok = false
		}
	}
	return max, any && ok, rows.Err()
}

// DeviceGrantState reads one device grant without changing it. authorized is
// false when the row is missing, paused, or revoked.
func (s *Store) DeviceGrantState(ctx context.Context, scopeID, source, deviceID string) (uint64, bool, bool, error) {
	var generation uint64
	var authorized, paused int
	err := s.db.QueryRowContext(ctx, `
		SELECT generation, authorized, paused FROM behavior_grants
		WHERE scope_id = ? AND source = ? AND device_id = ?`,
		scopeID, source, deviceKey(deviceID)).Scan(&generation, &authorized, &paused)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, false, nil
	}
	if err != nil {
		return 0, false, false, err
	}
	return generation, authorized == 1 && paused == 0, paused == 1, nil
}

// SetGrantPaused updates the paused flag for an existing authorized device
// grant without changing its generation. A missing or revoked grant is left
// untouched and reports ok=false.
func (s *Store) SetGrantPaused(ctx context.Context, scopeID, source, deviceID string, paused bool, now string) (uint64, bool, error) {
	scopeID = strings.TrimSpace(scopeID)
	source = strings.TrimSpace(source)
	if scopeID == "" || source == "" {
		return 0, false, fmt.Errorf("behavior: grant scope and source are required")
	}
	device := deviceKey(deviceID)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	var generation uint64
	var authorized int
	err = tx.QueryRowContext(ctx, `
		SELECT generation, authorized FROM behavior_grants
		WHERE scope_id = ? AND source = ? AND device_id = ?`,
		scopeID, source, device).Scan(&generation, &authorized)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if authorized != 1 {
		return generation, false, nil
	}
	pause := 0
	if paused {
		pause = 1
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE behavior_grants SET paused = ?, updated_at = ?
		WHERE scope_id = ? AND source = ? AND device_id = ? AND generation = ? AND authorized = 1`,
		pause, now, scopeID, source, device, generation); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	committed = true
	return generation, true, nil
}

func (s *Store) deviceGrant(ctx context.Context, scopeID, source, deviceID string) (uint64, bool, error) {
	var generation uint64
	var authorized, paused int
	err := s.db.QueryRowContext(ctx, `
		SELECT generation, authorized, paused FROM behavior_grants
		WHERE scope_id = ? AND source = ? AND device_id = ?`,
		scopeID, source, strings.TrimSpace(deviceID)).Scan(&generation, &authorized, &paused)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return generation, authorized == 1 && paused == 0, nil
}

// SetUpload writes the only stored upload authorization for a scope. A restart
// reads this row. A bool captured when a controller starts is not authority.
func (s *Store) SetUpload(ctx context.Context, scopeID string, enabled bool, now string) error {
	scopeID = strings.TrimSpace(scopeID)
	if scopeID == "" {
		return fmt.Errorf("behavior: upload scope is required")
	}
	flag := 0
	if enabled {
		flag = 1
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO behavior_upload (scope_id, enabled, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(scope_id) DO UPDATE SET enabled = excluded.enabled, updated_at = excluded.updated_at`,
		scopeID, flag, now)
	return err
}

// UploadState is the stored upload row. Exists is false when the scope has
// never been decided. Enabled is false both for a missing row and for an
// explicit revoke; callers that seed from config must use Exists.
type UploadState struct {
	Exists  bool
	Enabled bool
}

// UploadEnabled reports whether upload is currently on. A missing row is off.
func (s *Store) UploadEnabled(ctx context.Context, scopeID string) (bool, error) {
	state, err := s.UploadState(ctx, scopeID)
	if err != nil {
		return false, err
	}
	return state.Enabled, nil
}

// UploadState reads the upload row without treating "never set" as "revoked".
func (s *Store) UploadState(ctx context.Context, scopeID string) (UploadState, error) {
	var enabled int
	err := s.db.QueryRowContext(ctx, `
		SELECT enabled FROM behavior_upload WHERE scope_id = ?`, scopeID).Scan(&enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return UploadState{}, nil
	}
	if err != nil {
		return UploadState{}, err
	}
	return UploadState{Exists: true, Enabled: enabled == 1}, nil
}

// TryConsumeBudget reserves tokens for one model call. A later SettleBudget
// replaces the reservation with the provider total, or releases it when the
// call fails. tokens <= 0 reserves nothing. limit <= 0 refuses the call.
func (s *Store) TryConsumeBudget(ctx context.Context, scopeID string, tokens, limit int, now time.Time) (bool, error) {
	return s.reserveBudget(ctx, scopeID, tokens, limit, now)
}

func (s *Store) reserveBudget(ctx context.Context, scopeID string, tokens, limit int, now time.Time) (bool, error) {
	if tokens <= 0 {
		return true, nil
	}
	if limit <= 0 {
		return false, nil
	}
	day := now.UTC().Format("2006-01-02")
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	var used int
	err = tx.QueryRowContext(ctx, `
		SELECT tokens FROM behavior_budget WHERE scope_id = ? AND day = ?`, scopeID, day).Scan(&used)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if used+tokens > limit {
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO behavior_budget (scope_id, day, tokens) VALUES (?, ?, ?)
		ON CONFLICT(scope_id, day) DO UPDATE SET tokens = tokens + excluded.tokens`,
		scopeID, day, tokens); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	committed = true
	return true, nil
}

// SettleBudget replaces one reservation with the provider total. actual < 0
// is an unknown cost and keeps the reservation. actual 0 releases it after a
// failed call. A reported total above the daily limit is stored as that
// total so the overage stays visible and the next call is refused.
func (s *Store) SettleBudget(ctx context.Context, scopeID string, reserved, actual, limit int, now time.Time) error {
	if reserved <= 0 {
		return nil
	}
	if actual < 0 {
		return nil
	}
	day := now.UTC().Format("2006-01-02")
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	var used int
	err = tx.QueryRowContext(ctx, `
		SELECT tokens FROM behavior_budget WHERE scope_id = ? AND day = ?`, scopeID, day).Scan(&used)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	next := used - reserved + actual
	if next < 0 {
		next = 0
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO behavior_budget (scope_id, day, tokens) VALUES (?, ?, ?)
		ON CONFLICT(scope_id, day) DO UPDATE SET tokens = excluded.tokens`,
		scopeID, day, next); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

// ReleaseBudget drops a reservation after a failed model call.
func (s *Store) ReleaseBudget(ctx context.Context, scopeID string, reserved, limit int, now time.Time) error {
	return s.SettleBudget(ctx, scopeID, reserved, 0, limit, now)
}

// BumpGrant raises the stored generation by one and applies authorized/paused
// in the same transaction. The returned generation is the new stored value.
func (s *Store) BumpGrant(ctx context.Context, scopeID, source string, authorized, paused bool, now string) (uint64, error) {
	return s.bumpDeviceGrant(ctx, nil, scopeID, source, "", authorized, paused, now)
}

func (s *Store) bumpDeviceGrant(ctx context.Context, tx *sql.Tx, scopeID, source, deviceID string, authorized, paused bool, now string) (uint64, error) {
	deviceID = deviceKey(deviceID)
	own := tx == nil
	committed := false
	if own {
		var err error
		tx, err = s.db.BeginTx(ctx, nil)
		if err != nil {
			return 0, err
		}
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()
	}
	var current uint64
	err := tx.QueryRowContext(ctx, `
		SELECT generation FROM behavior_grants
		WHERE scope_id = ? AND source = ? AND device_id = ?`,
		scopeID, source, deviceID).Scan(&current)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	next := current + 1
	auth, pause := 0, 0
	if authorized {
		auth = 1
	}
	if paused {
		pause = 1
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO behavior_grants (scope_id, source, device_id, generation, authorized, paused, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(scope_id, source, device_id) DO UPDATE SET
			generation = excluded.generation,
			authorized = excluded.authorized,
			paused = excluded.paused,
			updated_at = excluded.updated_at`,
		scopeID, source, deviceID, next, auth, pause, now); err != nil {
		return 0, err
	}
	if own {
		if err := tx.Commit(); err != nil {
			return 0, err
		}
		committed = true
	}
	return next, nil
}
