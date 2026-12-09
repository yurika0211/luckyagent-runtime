package behavior

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const intentBodyVersion = 1

type intentBody struct {
	Version int      `json:"v"`
	Intents []Intent `json:"intents"`
}

// Intent is one structured reading of a batch. An observation is not a fact:
// Fact is empty unless the model result explicitly separates one, and this
// package never copies Summary into Fact.
type Intent struct {
	Project            string
	Goal               string
	Question           string
	Confidence         float64
	Evidence           []string
	EvidenceIDs        []string
	AcceptanceCriteria []string
	Unknown            bool
	Action             string
	ExpectedValue      float64
	Title              string
	Message            string
	Reason             string
}

// IntentSnapshot is immutable. Seq comes from the sealed batch, not from the
// time the model returned.
type IntentSnapshot struct {
	SnapshotID         string
	Seq                uint64
	SourceBatchID      string
	ScopeID            string
	Intents            []Intent
	ObservedUntil      time.Time
	ValidUntil         time.Time
	AuthorizationScope string
	GrantGeneration    uint64
	Source             string
	DeviceID           string
}

// Model identifies one sealed batch. Tests pass a fake. An unknown result
// leaves the batch in processing.
type Model interface {
	Recognize(ctx context.Context, batch BehaviorBatch) (IntentSnapshot, error)
}

// ErrUploadDisabled means the separate upload grant is off, so a remote model
// must not be called. The batch stays sealed.
type ErrUploadDisabled struct{}

func (ErrUploadDisabled) Error() string {
	return "behavior: upload grant is off"
}

// ErrModelRejected is a definite model refusal. The batch becomes rejected.
// Any other Recognize error leaves the batch processing for recovery.
type ErrModelRejected struct {
	Reason string
}

func (e ErrModelRejected) Error() string {
	if e.Reason == "" {
		return "behavior: model rejected the batch"
	}
	return "behavior: model rejected the batch: " + e.Reason
}

// ErrGrantRevoked means the batch was sealed under a grant generation that is
// no longer current.
type ErrGrantRevoked struct {
	Batch   uint64
	Current uint64
}

func (e ErrGrantRevoked) Error() string {
	return "behavior: batch grant generation is no longer current"
}

// Grant is the caller's current authorization for one scope. UploadEnabled is
// independent of collection. Budget is checked again before a retry of a call
// whose result was unknown. Current is read again after the model returns.
// The stored grant row is the source of truth when Current is nil.
type Grant struct {
	Generation    uint64
	UploadEnabled bool
	BudgetAllow   func(scopeID string, seq uint64) error
	Current       func(scopeID string) (generation uint64, upload bool, err error)
	Now           func() time.Time
}

// Publish asks the model about one sealed batch and CAS-publishes the result.
// A snapshot whose seq is older than the published pointer is stored as
// obsolete and does not move the pointer. A repeated result for the same seq
// does not publish a second time. published is true only on the first publish
// of a newer, unexpired, still-authorized snapshot.
func (s *Store) Publish(ctx context.Context, grant Grant, model Model, batch BehaviorBatch, now time.Time) (published bool, err error) {
	if grant.Now == nil && !now.IsZero() {
		fixed := now.UTC()
		grant.Now = func() time.Time { return fixed }
	}
	if model == nil {
		return false, fmt.Errorf("behavior: model is required")
	}
	current, ok, err := s.BatchBySeq(ctx, batch.ScopeID, batch.Seq)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, fmt.Errorf("behavior: batch seq %d is not stored", batch.Seq)
	}
	if current.State != BatchSealed && current.State != BatchProcessing {
		return false, nil
	}
	batch = current
	before, err := s.authorizationNow(ctx, grant, batch.ScopeID)
	if err != nil {
		return false, err
	}
	if grant.Current != nil {
		if batch.GrantGeneration != before.generation {
			return false, ErrGrantRevoked{Batch: batch.GrantGeneration, Current: before.generation}
		}
	} else if batch.Source != "" || batch.DeviceID != "" {
		ok, liveGen, gErr := s.verifyBatchGrantsActive(ctx, batch.ScopeID, batch.BatchID, batch.Source, batch.DeviceID, batch.GrantGeneration)
		if gErr != nil {
			return false, gErr
		}
		if !ok {
			return false, ErrGrantRevoked{Batch: batch.GrantGeneration, Current: liveGen}
		}
		before.upload = grant.UploadEnabled
		if live, uErr := s.UploadEnabled(ctx, batch.ScopeID); uErr == nil {
			before.upload = live
		} else {
			return false, uErr
		}
	} else if batch.GrantGeneration != before.generation {
		return false, ErrGrantRevoked{Batch: batch.GrantGeneration, Current: before.generation}
	}
	if !before.upload {
		return false, ErrUploadDisabled{}
	}
	if grant.BudgetAllow != nil {
		if err := grant.BudgetAllow(batch.ScopeID, batch.Seq); err != nil {
			return false, err
		}
	}
	claimAt := now
	if claimAt.IsZero() {
		claimAt = before.now
	}
	claimed, err := s.claimProcessing(ctx, batch.BatchID, claimAt)
	if err != nil || !claimed {
		return false, err
	}
	attempt, err := s.ClaimAttempt(ctx, batch.BatchID)
	if err != nil {
		return false, err
	}
	result, err := model.Recognize(ctx, batch)
	if err != nil {
		// An unknown model result stays processing so RecoverProcessing can
		// return it to sealed after the claim deadline. A definite rejection
		// ends the batch and must not be retried.
		var rejected ErrModelRejected
		if errors.As(err, &rejected) {
			_ = s.RejectBatch(ctx, batch.BatchID, rejected.Reason)
		}
		return false, err
	}
	after, err := s.authorizationNow(ctx, grant, batch.ScopeID)
	if err != nil {
		return false, err
	}
	release := func() {
		_, _ = s.db.ExecContext(ctx, `
			UPDATE behavior_batches SET state = ? WHERE batch_id = ? AND state = ?`,
			BatchSealed, batch.BatchID, BatchProcessing)
	}
	if grant.Current != nil {
		if after.generation != batch.GrantGeneration || !after.upload {
			release()
			if after.generation != batch.GrantGeneration {
				return false, ErrGrantRevoked{Batch: batch.GrantGeneration, Current: after.generation}
			}
			return false, ErrUploadDisabled{}
		}
	} else if batch.Source != "" || batch.DeviceID != "" {
		ok, liveGen, gErr := s.verifyBatchGrantsActive(ctx, batch.ScopeID, batch.BatchID, batch.Source, batch.DeviceID, batch.GrantGeneration)
		uploadOn := false
		var uErr error
		if gErr == nil {
			uploadOn, uErr = s.UploadEnabled(ctx, batch.ScopeID)
		}
		if gErr != nil || uErr != nil || !ok || !uploadOn {
			release()
			if gErr != nil {
				return false, gErr
			}
			if uErr != nil {
				return false, uErr
			}
			if !ok {
				return false, ErrGrantRevoked{Batch: batch.GrantGeneration, Current: liveGen}
			}
			return false, ErrUploadDisabled{}
		}
		after.generation = batch.GrantGeneration
		after.upload = uploadOn
	} else if after.generation != batch.GrantGeneration || !after.upload {
		release()
		if after.generation != batch.GrantGeneration {
			return false, ErrGrantRevoked{Batch: batch.GrantGeneration, Current: after.generation}
		}
		return false, ErrUploadDisabled{}
	}
	result.Seq = batch.Seq
	result.SourceBatchID = batch.BatchID
	result.ScopeID = batch.ScopeID
	result.GrantGeneration = batch.GrantGeneration
	result.Source = batch.Source
	result.DeviceID = batch.DeviceID
	if strings.TrimSpace(result.SnapshotID) == "" {
		release()
		return false, fmt.Errorf("behavior: snapshot_id is required")
	}
	if !result.ValidUntil.After(after.now) {
		_, _ = s.db.ExecContext(ctx, `
			UPDATE behavior_batches SET state = ? WHERE batch_id = ? AND state = ?`,
			BatchExpired, batch.BatchID, BatchProcessing)
		return false, fmt.Errorf("behavior: snapshot is already expired")
	}
	published, err = s.casPublish(ctx, result, batch, after, attempt)
	if err != nil {
		var revoked ErrGrantRevoked
		var upload ErrUploadDisabled
		if errors.As(err, &revoked) || errors.As(err, &upload) {
			release()
		}
	}
	return published, err
}

type authNow struct {
	generation uint64
	upload     bool
	now        time.Time
}

func (s *Store) authorizationNow(ctx context.Context, grant Grant, scopeID string) (authNow, error) {
	now := time.Now().UTC()
	if grant.Now != nil {
		now = grant.Now().UTC()
	}
	if live, err := s.UploadEnabled(ctx, scopeID); err != nil {
		return authNow{}, err
	} else {
		grant.UploadEnabled = live
	}
	if grant.Current != nil {
		generation, _, err := grant.Current(scopeID)
		if err != nil {
			return authNow{}, err
		}
		return authNow{generation: generation, upload: grant.UploadEnabled, now: now}, nil
	}
	generation, authorized, err := s.GrantGeneration(ctx, scopeID, "")
	if err != nil {
		return authNow{}, err
	}
	if !authorized {
		return authNow{generation: generation, upload: false, now: now}, nil
	}
	return authNow{generation: generation, upload: grant.UploadEnabled, now: now}, nil
}

// claimProcessing moves sealed → processing for one batch. A batch that is
// already processing or decided is not claimed again, so two callers cannot
// both send it to the model.
func (s *Store) claimProcessing(ctx context.Context, batchID string, now time.Time) (bool, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	res, err := s.db.ExecContext(ctx, `
		UPDATE behavior_batches SET state = ?, claimed_at = ?, attempt = attempt + 1
		WHERE batch_id = ? AND state = ?`,
		BatchProcessing, utc(now), batchID, BatchSealed)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (s *Store) casPublish(ctx context.Context, snap IntentSnapshot, batch BehaviorBatch, after authNow, attempt int) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	var stored BehaviorBatch
	var storedAttempt int
	err = tx.QueryRowContext(ctx, `
		SELECT batch_id, seq, scope_id, device_id, source, state, grant_generation, attempt
		FROM behavior_batches WHERE batch_id = ?`, batch.BatchID).Scan(
		&stored.BatchID, &stored.Seq, &stored.ScopeID, &stored.DeviceID, &stored.Source,
		&stored.State, &stored.GrantGeneration, &storedAttempt)
	if err != nil {
		return false, err
	}
	if storedAttempt != attempt {
		return false, fmt.Errorf("behavior: batch %s claim %d was recovered", batch.BatchID, attempt)
	}
	if stored.State != BatchProcessing || stored.ScopeID != batch.ScopeID || stored.Seq != batch.Seq ||
		stored.DeviceID != batch.DeviceID || stored.Source != batch.Source ||
		stored.GrantGeneration != batch.GrantGeneration {
		return false, ErrGrantRevoked{Batch: batch.GrantGeneration, Current: stored.GrantGeneration}
	}
	if stored.Source != "mixed" {
		var live uint64
		var authorized, paused int
		err = tx.QueryRowContext(ctx, `
			SELECT generation, authorized, paused FROM behavior_grants
			WHERE scope_id = ? AND source = ? AND device_id = ?`,
			stored.ScopeID, stored.Source, deviceKey(stored.DeviceID)).Scan(&live, &authorized, &paused)
		if errors.Is(err, sql.ErrNoRows) || live != stored.GrantGeneration || authorized != 1 || paused != 0 {
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return false, err
			}
			return false, ErrGrantRevoked{Batch: stored.GrantGeneration, Current: live}
		}
		if !after.upload {
			return false, ErrUploadDisabled{}
		}
		var members int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM behavior_events
			WHERE batch_id = ? AND scope_id = ? AND device_id = ? AND source = ? AND grant_generation = ?`,
			stored.BatchID, stored.ScopeID, stored.DeviceID, stored.Source, stored.GrantGeneration).Scan(&members); err != nil {
			return false, err
		}
		if members != len(batch.EventIDs) {
			return false, fmt.Errorf("behavior: batch %s events no longer match its grant", stored.BatchID)
		}
	} else {
		if !after.upload {
			return false, ErrUploadDisabled{}
		}
		var activeMembers int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM behavior_batch_events AS bbe
			JOIN behavior_events AS e
			  ON e.scope_id = bbe.scope_id AND e.event_id = bbe.event_id
			JOIN behavior_grants AS g
			  ON g.scope_id = e.scope_id AND g.source = e.source AND g.device_id = e.device_id
			 AND g.authorized = 1 AND g.paused = 0 AND g.generation = e.grant_generation
			WHERE bbe.batch_id = ? AND e.scope_id = ?`,
			stored.BatchID, stored.ScopeID).Scan(&activeMembers); err != nil {
			return false, err
		}
		if activeMembers != len(batch.EventIDs) {
			return false, ErrGrantRevoked{Batch: stored.GrantGeneration, Current: 0}
		}
	}

	var current sql.NullInt64
	err = tx.QueryRowContext(ctx, `
		SELECT seq FROM intent_snapshot_head WHERE scope_id = ?`, snap.ScopeID).Scan(&current)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if current.Valid && uint64(current.Int64) >= snap.Seq {
		if err := insertSnapshot(ctx, tx, snap, false); err != nil {
			return false, err
		}
		if err := tx.Commit(); err != nil {
			return false, err
		}
		return false, nil
	}
	if err := insertSnapshot(ctx, tx, snap, true); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO intent_snapshot_head (scope_id, seq, snapshot_id, valid_until)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(scope_id) DO UPDATE SET
			seq = excluded.seq,
			snapshot_id = excluded.snapshot_id,
			valid_until = excluded.valid_until
		WHERE excluded.seq > intent_snapshot_head.seq`,
		snap.ScopeID, snap.Seq, snap.SnapshotID, utc(snap.ValidUntil)); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE behavior_batches SET state = ? WHERE batch_id = ?`,
		BatchDecided, snap.SourceBatchID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func insertSnapshot(ctx context.Context, tx *sql.Tx, snap IntentSnapshot, current bool) error {
	flag := 0
	if current {
		flag = 1
	}
	body, err := encodeIntents(snap.Intents)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO intent_snapshots (
			snapshot_id, seq, source_batch_id, scope_id, body, observed_until,
			valid_until, authorization_scope, grant_generation, current, source, device_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(snapshot_id) DO NOTHING`,
		snap.SnapshotID, snap.Seq, snap.SourceBatchID, snap.ScopeID, body,
		utc(snap.ObservedUntil), utc(snap.ValidUntil), snap.AuthorizationScope, snap.GrantGeneration, flag,
		snap.Source, snap.DeviceID)
	return err
}

// LatestSnapshot reads the single head pointer. An expired head is unknown.
// It does not fall back to an older snapshot that is still inside its own
// validity window.
func (s *Store) LatestSnapshot(ctx context.Context, scopeID string, now time.Time) (IntentSnapshot, bool, error) {
	var snapshotID string
	var validUntil time.Time
	err := s.db.QueryRowContext(ctx, `
		SELECT snapshot_id, valid_until FROM intent_snapshot_head WHERE scope_id = ?`, scopeID).Scan(
		&snapshotID, scanTime(&validUntil))
	if errors.Is(err, sql.ErrNoRows) {
		return IntentSnapshot{}, false, nil
	}
	if err != nil {
		return IntentSnapshot{}, false, err
	}
	if !validUntil.After(now) {
		return IntentSnapshot{}, false, nil
	}
	var snap IntentSnapshot
	var body string
	err = s.db.QueryRowContext(ctx, `
		SELECT snapshot_id, seq, source_batch_id, scope_id, body, observed_until,
			valid_until, authorization_scope, grant_generation, source, device_id
		FROM intent_snapshots WHERE snapshot_id = ?`, snapshotID).Scan(
		&snap.SnapshotID, &snap.Seq, &snap.SourceBatchID, &snap.ScopeID, &body,
		scanTime(&snap.ObservedUntil), scanTime(&snap.ValidUntil),
		&snap.AuthorizationScope, &snap.GrantGeneration, &snap.Source, &snap.DeviceID)
	if errors.Is(err, sql.ErrNoRows) {
		return IntentSnapshot{}, false, fmt.Errorf("behavior: head %s has no snapshot row", snapshotID)
	}
	if err != nil {
		return IntentSnapshot{}, false, err
	}
	snap.Intents, err = decodeIntents(body)
	if err != nil {
		return IntentSnapshot{}, false, err
	}
	return snap, true, nil
}

func encodeIntents(intents []Intent) (string, error) {
	raw, err := json.Marshal(intentBody{Version: intentBodyVersion, Intents: intents})
	if err != nil {
		return "", fmt.Errorf("behavior: encode intents: %w", err)
	}
	return string(raw), nil
}

func decodeIntents(body string) ([]Intent, error) {
	var decoded intentBody
	if err := json.Unmarshal([]byte(body), &decoded); err != nil {
		return nil, fmt.Errorf("behavior: intent body: %w", err)
	}
	if decoded.Version != intentBodyVersion {
		return nil, fmt.Errorf("behavior: intent body version %d", decoded.Version)
	}
	return decoded.Intents, nil
}
