package behavior

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const (
	TaskBindingRunning   = "running"
	TaskBindingSuspended = "suspended"
	TaskBindingCompleted = "completed"
)

// ProactiveTaskBinding tracks a proactive research task's grant lineage so
// revoking that grant pauses in-flight tasks at the next safe checkpoint
// without deleting completed research history.
type ProactiveTaskBinding struct {
	TaskID            string
	ScopeID           string
	ProposalID        string
	SnapshotSeq       uint64
	GrantSource       string
	GrantDeviceID     string
	GrantGeneration   uint64
	State             string
	PauseRequested    bool
	NeedsRevalidation bool
	ResultSummary     string
	UpdatedAt         string
}

// BindProactiveTask records or updates a task's grant lineage.
func (s *Store) BindProactiveTask(ctx context.Context, b ProactiveTaskBinding, now time.Time) error {
	if s == nil || s.db == nil {
		return errors.New("behavior: store is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if strings.TrimSpace(b.State) == "" {
		b.State = TaskBindingRunning
	}
	b.GrantDeviceID = deviceKey(b.GrantDeviceID)
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO proactive_task_bindings (
			task_id, scope_id, proposal_id, snapshot_seq, grant_source,
			grant_device_id, grant_generation, state, pause_requested,
			needs_revalidation, result_summary, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?)
		ON CONFLICT(task_id) DO UPDATE SET
			snapshot_seq = excluded.snapshot_seq,
			grant_source = excluded.grant_source,
			grant_device_id = excluded.grant_device_id,
			grant_generation = excluded.grant_generation,
			state = excluded.state,
			pause_requested = excluded.pause_requested,
			needs_revalidation = excluded.needs_revalidation,
			result_summary = excluded.result_summary,
			updated_at = excluded.updated_at`,
		b.TaskID, b.ScopeID, b.ProposalID, b.SnapshotSeq, b.GrantSource,
		b.GrantDeviceID, b.GrantGeneration, b.State, b.ResultSummary, utc(now))
	return err
}

// GetProactiveTaskBinding fetches a task binding record.
func (s *Store) GetProactiveTaskBinding(ctx context.Context, taskID string) (ProactiveTaskBinding, error) {
	var b ProactiveTaskBinding
	var pauseReq, needsReval int
	err := s.db.QueryRowContext(ctx, `
		SELECT task_id, scope_id, proposal_id, snapshot_seq, grant_source,
			grant_device_id, grant_generation, state, pause_requested,
			needs_revalidation, result_summary, updated_at
		FROM proactive_task_bindings WHERE task_id = ?`, taskID).Scan(
		&b.TaskID, &b.ScopeID, &b.ProposalID, &b.SnapshotSeq, &b.GrantSource,
		&b.GrantDeviceID, &b.GrantGeneration, &b.State, &pauseReq,
		&needsReval, &b.ResultSummary, &b.UpdatedAt)
	if err != nil {
		return ProactiveTaskBinding{}, err
	}
	b.PauseRequested = pauseReq == 1
	b.NeedsRevalidation = needsReval == 1
	return b, nil
}

// ErrIntentChanged indicates the current head snapshot no longer matches the
// task's original intent.
var ErrIntentChanged = errors.New("behavior: head intent changed")

// RequestProactivePause flags an in-flight bound task to pause at its next safe checkpoint.
func (s *Store) RequestProactivePause(ctx context.Context, taskID string, now time.Time) error {
	if s == nil || s.db == nil {
		return errors.New("behavior: store is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE proactive_task_bindings
		SET pause_requested = 1, updated_at = ?
		WHERE task_id = ? AND state != ?`, utc(now), taskID, TaskBindingCompleted)
	return err
}

// CanReadTaskBinding checks the original collection authorization for an
// already recorded result. Current intent and snapshot expiry control new
// execution and notifications. They do not invalidate a completed result.
func (s *Store) CanReadTaskBinding(ctx context.Context, b ProactiveTaskBinding) (bool, error) {
	if b.ScopeID == "" || b.GrantSource == "" || b.GrantGeneration == 0 {
		return false, nil
	}
	var batchID string
	if b.GrantSource == "mixed" {
		err := s.db.QueryRowContext(ctx, `SELECT source_batch_id FROM intent_snapshots WHERE scope_id = ? AND seq = ?`,
			b.ScopeID, b.SnapshotSeq).Scan(&batchID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
	ok, _, err := s.verifyBatchGrantsActive(ctx, b.ScopeID, batchID, b.GrantSource, b.GrantDeviceID, b.GrantGeneration)
	return ok, err
}

// CanResumeSnapshot verifies that a snapshot still exists, has not expired,
// belongs to a currently authorized unpaused grant of the exact same generation,
// AND still matches the current valid head snapshot (either same seq or matching
// intent fingerprint).
func (s *Store) CanResumeSnapshot(ctx context.Context, scopeID string, snapshotSeq uint64, now time.Time) (bool, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var sourceBatchID, source, deviceID, body string
	var grantGen uint64
	var validUntil time.Time
	err := s.db.QueryRowContext(ctx, `
		SELECT source_batch_id, source, device_id, grant_generation, valid_until, body
		FROM intent_snapshots WHERE scope_id = ? AND seq = ?`,
		scopeID, snapshotSeq).Scan(&sourceBatchID, &source, &deviceID, &grantGen, scanTime(&validUntil), &body)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !validUntil.After(now) {
		return false, nil
	}
	ok, liveGen, gErr := s.verifyBatchGrantsActive(ctx, scopeID, sourceBatchID, source, deviceID, grantGen)
	if gErr != nil {
		return false, gErr
	}
	if !ok {
		return false, ErrGrantRevoked{Batch: grantGen, Current: liveGen}
	}

	// Verify current head snapshot is valid and matches this snapshot's intent.
	var headSeq uint64
	var headValidUntil time.Time
	var headBody string
	headErr := s.db.QueryRowContext(ctx, `
		SELECT h.seq, s.valid_until, s.body
		FROM intent_snapshot_head AS h
		JOIN intent_snapshots AS s ON s.snapshot_id = h.snapshot_id
		WHERE h.scope_id = ?`, scopeID).Scan(&headSeq, scanTime(&headValidUntil), &headBody)
	if errors.Is(headErr, sql.ErrNoRows) || !headValidUntil.After(now) {
		return false, ErrIntentChanged
	}
	if headErr != nil {
		return false, headErr
	}
	if headSeq == snapshotSeq {
		return true, nil
	}
	if intentsShareFingerprint(body, headBody) {
		return true, nil
	}
	return false, ErrIntentChanged
}

// MatchProposalHead checks whether the current valid, authorized head snapshot
// contains an intent matching the given proposal's fingerprint, returning the
// head snapshot sequence if matched.
func (s *Store) MatchProposalHead(ctx context.Context, scopeID, proposalID string, now time.Time) (bool, uint64, error) {
	if s == nil || s.db == nil {
		return false, 0, errors.New("behavior: store is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var fp, proposalBody string
	err := s.db.QueryRowContext(ctx, `
		SELECT fingerprint, body FROM behavior_proposals
		WHERE scope_id = ? AND proposal_id = ?`, scopeID, proposalID).Scan(&fp, &proposalBody)
	if errors.Is(err, sql.ErrNoRows) || strings.TrimSpace(fp) == "" {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, err
	}

	var headSeq uint64
	var headValidUntil time.Time
	var sourceBatchID, source, deviceID, headBody string
	var grantGen uint64
	err = s.db.QueryRowContext(ctx, `
		SELECT h.seq, s.valid_until, s.source_batch_id, s.source, s.device_id, s.grant_generation, s.body
		FROM intent_snapshot_head AS h
		JOIN intent_snapshots AS s ON s.snapshot_id = h.snapshot_id
		WHERE h.scope_id = ?`, scopeID).Scan(&headSeq, scanTime(&headValidUntil), &sourceBatchID, &source, &deviceID, &grantGen, &headBody)
	if errors.Is(err, sql.ErrNoRows) || !headValidUntil.After(now) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, err
	}
	ok, _, gErr := s.verifyBatchGrantsActive(ctx, scopeID, sourceBatchID, source, deviceID, grantGen)
	if gErr != nil || !ok {
		return false, 0, nil
	}
	intents, err := decodeIntents(headBody)
	if err != nil {
		return false, 0, err
	}
	var prop ResearchProposal
	bodyFP := ""
	if json.Unmarshal([]byte(proposalBody), &prop) == nil && (prop.Project != "" || prop.Goal != "") {
		bodyFP = ProposalFingerprint(Intent{Project: prop.Project, Goal: prop.Goal})
	}
	for _, intent := range intents {
		if intent.Unknown {
			continue
		}
		// A proposal stored before question left the fingerprint carries the
		// old key. Its project and goal still identify the same intent.
		if got := ProposalFingerprint(intent); got == fp || got == bodyFP {
			return true, headSeq, nil
		}
	}
	return false, 0, nil
}

func intentsShareFingerprint(bodyA, bodyB string) bool {
	intentsA, errA := decodeIntents(bodyA)
	intentsB, errB := decodeIntents(bodyB)
	if errA != nil || errB != nil {
		return false
	}
	fps := make(map[string]bool, len(intentsA))
	for _, in := range intentsA {
		if in.Unknown {
			continue
		}
		if fp := ProposalFingerprint(in); fp != "" {
			fps[fp] = true
		}
	}
	for _, in := range intentsB {
		if in.Unknown {
			continue
		}
		if fps[ProposalFingerprint(in)] {
			return true
		}
	}
	return false
}

func (s *Store) verifyBatchGrantsActive(ctx context.Context, scopeID, batchID, source, deviceID string, grantGen uint64) (bool, uint64, error) {
	if source != "mixed" {
		var liveGen uint64
		var auth, paused int
		err := s.db.QueryRowContext(ctx, `
			SELECT generation, authorized, paused FROM behavior_grants
			WHERE scope_id = ? AND source = ? AND device_id = ?`,
			scopeID, source, deviceKey(deviceID)).Scan(&liveGen, &auth, &paused)
		if errors.Is(err, sql.ErrNoRows) {
			return false, 0, nil
		}
		if err != nil {
			return false, 0, err
		}
		return auth == 1 && paused == 0 && liveGen == grantGen, liveGen, nil
	}
	lineages, err := s.BatchGrantLineages(ctx, batchID)
	if err != nil {
		return false, 0, err
	}
	if len(lineages) == 0 {
		return false, 0, nil
	}
	for _, lin := range lineages {
		var liveGen uint64
		var auth, paused int
		err := s.db.QueryRowContext(ctx, `
			SELECT generation, authorized, paused FROM behavior_grants
			WHERE scope_id = ? AND source = ? AND device_id = ?`,
			scopeID, lin.Source, deviceKey(lin.DeviceID)).Scan(&liveGen, &auth, &paused)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && (auth != 1 || paused != 0 || liveGen != lin.GrantGeneration)) {
			return false, liveGen, nil
		}
		if err != nil {
			return false, 0, err
		}
	}
	return true, grantGen, nil
}

// invalidateForRevokedGrantTx marks in-flight tasks and non-consumed recommendations
// tied to an older grant generation as needing revalidation, without deleting
// completed research history.
func (s *Store) invalidateForRevokedGrantTx(ctx context.Context, tx *sql.Tx, scopeID, source, deviceID string, newGen uint64, ts string) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE proactive_task_bindings
		SET pause_requested = 1, needs_revalidation = 1, state = ?, updated_at = ?
		WHERE scope_id = ? AND state != ? AND (
			(grant_source = ? AND grant_device_id = ? AND grant_generation < ?)
			OR (grant_source = 'mixed' AND snapshot_seq IN (
				SELECT s.seq FROM intent_snapshots AS s
				JOIN behavior_batch_events AS bbe ON bbe.batch_id = s.source_batch_id
				JOIN behavior_events AS e ON e.scope_id = bbe.scope_id AND e.event_id = bbe.event_id
				WHERE s.scope_id = ? AND e.source = ? AND e.device_id = ? AND e.grant_generation < ?
			))
		)`,
		TaskBindingSuspended, ts, scopeID, TaskBindingCompleted,
		source, deviceID, newGen,
		scopeID, source, deviceID, newGen); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE proactive_recommendations
		SET state = ?, needs_revalidation = 1, updated_at = ?
		WHERE scope_id = ? AND state NOT IN (?, ?) AND (
			(grant_source = ? AND grant_device_id = ? AND grant_generation < ?)
			OR (grant_source = 'mixed' AND evaluated_intent_seq IN (
				SELECT s.seq FROM intent_snapshots AS s
				JOIN behavior_batch_events AS bbe ON bbe.batch_id = s.source_batch_id
				JOIN behavior_events AS e ON e.scope_id = bbe.scope_id AND e.event_id = bbe.event_id
				WHERE s.scope_id = ? AND e.source = ? AND e.device_id = ? AND e.grant_generation < ?
			))
		)`,
		RecStateHeld, ts, scopeID, RecStateConsumed, RecStateUnreadOnly,
		source, deviceID, newGen,
		scopeID, source, deviceID, newGen); err != nil {
		return err
	}
	return nil
}
