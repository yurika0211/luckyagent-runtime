package behavior

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	RecStateHeld        = "held"
	RecStateEligible    = "eligible"
	RecStateClaimed     = "claimed"
	RecStateConsumed    = "consumed"
	RecStateUnreadOnly  = "unread_only"
	RecStateInvalidated = "invalidated"
)

// Recommendation is an independent proactive recommendation record backed by
// safe summary fields only (never raw tool output).
type Recommendation struct {
	RecommendationID       string
	ScopeID                string
	TaskID                 string
	SessionID              string
	ResultRef              string
	SafeTitle              string
	SafeSummary            string
	State                  string
	EvaluatedIntentSeq     uint64
	EvaluatedActivityState string
	PolicyVersion          string
	GrantSource            string
	GrantDeviceID          string
	GrantGeneration        uint64
	NeedsRevalidation      bool
	EvaluationCount        int
	CreatedAt              string
	UpdatedAt              string
}

// WorthSendingFunc evaluates Gate 1: whether the recommendation content is worth sending.
type WorthSendingFunc func(ctx context.Context, rec Recommendation) (bool, error)

// ActivityGateFunc evaluates Gate 3: whether the user's current activity is suitable for interruption.
type ActivityGateFunc func(activityState string) bool

// StageRecommendation persists a recommendation in Held state. It enforces safe
// summary fields only and rejects empty identifiers or raw tool output markers.
func (s *Store) StageRecommendation(ctx context.Context, rec Recommendation, now time.Time) (Recommendation, error) {
	if s == nil || s.db == nil {
		return Recommendation{}, errors.New("behavior: store is required")
	}
	rec.RecommendationID = strings.TrimSpace(rec.RecommendationID)
	rec.ScopeID = strings.TrimSpace(rec.ScopeID)
	rec.TaskID = strings.TrimSpace(rec.TaskID)
	rec.SessionID = strings.TrimSpace(rec.SessionID)
	rec.ResultRef = strings.TrimSpace(rec.ResultRef)
	rec.SafeTitle = strings.TrimSpace(rec.SafeTitle)
	rec.SafeSummary = strings.TrimSpace(rec.SafeSummary)
	if rec.RecommendationID == "" || rec.ScopeID == "" || rec.TaskID == "" || rec.ResultRef == "" {
		return Recommendation{}, errors.New("behavior: recommendation_id, scope_id, task_id, and result_ref are required")
	}
	if rec.SafeTitle == "" || rec.SafeSummary == "" {
		return Recommendation{}, errors.New("behavior: safe_title and safe_summary are required")
	}
	if strings.Contains(rec.SafeSummary, "tool_output:") || strings.Contains(rec.SafeSummary, "raw_stdout:") {
		return Recommendation{}, errors.New("behavior: recommendation summary must not contain raw tool output")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ts := utc(now)
	rec.State = RecStateHeld
	rec.GrantDeviceID = deviceKey(rec.GrantDeviceID)
	rec.CreatedAt = ts
	rec.UpdatedAt = ts

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO proactive_recommendations (
			recommendation_id, scope_id, task_id, session_id, result_ref,
			safe_title, safe_summary, state, evaluated_intent_seq,
			evaluated_activity_state, policy_version, grant_source, grant_device_id,
			grant_generation, needs_revalidation, evaluation_count, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?)
		ON CONFLICT(recommendation_id) DO NOTHING`,
		rec.RecommendationID, rec.ScopeID, rec.TaskID, rec.SessionID, rec.ResultRef,
		rec.SafeTitle, rec.SafeSummary, rec.State, rec.EvaluatedIntentSeq,
		rec.EvaluatedActivityState, rec.PolicyVersion, rec.GrantSource, rec.GrantDeviceID,
		rec.GrantGeneration, ts, ts)
	if err != nil {
		return Recommendation{}, err
	}
	return s.GetRecommendation(ctx, rec.RecommendationID)
}

// GetRecommendation fetches a recommendation by ID.
func (s *Store) GetRecommendation(ctx context.Context, recommendationID string) (Recommendation, error) {
	var rec Recommendation
	var needsReval int
	err := s.db.QueryRowContext(ctx, `
		SELECT recommendation_id, scope_id, task_id, session_id, result_ref,
			safe_title, safe_summary, state, evaluated_intent_seq,
			evaluated_activity_state, policy_version, grant_source, grant_device_id,
			grant_generation, needs_revalidation, evaluation_count, created_at, updated_at
		FROM proactive_recommendations WHERE recommendation_id = ?`, recommendationID).Scan(
		&rec.RecommendationID, &rec.ScopeID, &rec.TaskID, &rec.SessionID, &rec.ResultRef,
		&rec.SafeTitle, &rec.SafeSummary, &rec.State, &rec.EvaluatedIntentSeq,
		&rec.EvaluatedActivityState, &rec.PolicyVersion, &rec.GrantSource, &rec.GrantDeviceID,
		&rec.GrantGeneration, &needsReval, &rec.EvaluationCount, &rec.CreatedAt, &rec.UpdatedAt)
	if err != nil {
		return Recommendation{}, err
	}
	rec.NeedsRevalidation = needsReval == 1
	return rec, nil
}

// ListRecommendations returns recommendations for scopeID (optionally filtered by state).
func (s *Store) ListRecommendations(ctx context.Context, scopeID, state string) ([]Recommendation, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("behavior: store is required")
	}
	query := `
		SELECT recommendation_id, scope_id, task_id, session_id, result_ref,
			safe_title, safe_summary, state, evaluated_intent_seq,
			evaluated_activity_state, policy_version, grant_source, grant_device_id,
			grant_generation, needs_revalidation, evaluation_count, created_at, updated_at
		FROM proactive_recommendations WHERE scope_id = ?`
	args := []any{scopeID}
	if strings.TrimSpace(state) != "" {
		query += ` AND state = ?`
		args = append(args, strings.TrimSpace(state))
	}
	query += ` ORDER BY updated_at DESC`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Recommendation
	for rows.Next() {
		var rec Recommendation
		var needsReval int
		if err := rows.Scan(
			&rec.RecommendationID, &rec.ScopeID, &rec.TaskID, &rec.SessionID, &rec.ResultRef,
			&rec.SafeTitle, &rec.SafeSummary, &rec.State, &rec.EvaluatedIntentSeq,
			&rec.EvaluatedActivityState, &rec.PolicyVersion, &rec.GrantSource, &rec.GrantDeviceID,
			&rec.GrantGeneration, &needsReval, &rec.EvaluationCount, &rec.CreatedAt, &rec.UpdatedAt,
		); err != nil {
			return nil, err
		}
		rec.NeedsRevalidation = needsReval == 1
		out = append(out, rec)
	}
	return out, rows.Err()
}

// EvaluateRecommendation runs the three recommendation gates (worth sending,
// intent matches current head, and activity suitable for interruption).
// Re-evaluation only invokes worthFn when the head intent seq, activity state,
// or policy version changed since the last evaluation.
func (s *Store) EvaluateRecommendation(
	ctx context.Context,
	scopeID, recommendationID, activityState, policyVersion string,
	worthFn WorthSendingFunc,
	activityFn ActivityGateFunc,
	now time.Time,
) (Recommendation, error) {
	if s == nil || s.db == nil {
		return Recommendation{}, errors.New("behavior: store is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Recommendation{}, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var rec Recommendation
	var needsReval int
	err = tx.QueryRowContext(ctx, `
		SELECT recommendation_id, scope_id, task_id, session_id, result_ref,
			safe_title, safe_summary, state, evaluated_intent_seq,
			evaluated_activity_state, policy_version, grant_source, grant_device_id,
			grant_generation, needs_revalidation, evaluation_count, created_at, updated_at
		FROM proactive_recommendations
		WHERE scope_id = ? AND recommendation_id = ?`, scopeID, recommendationID).Scan(
		&rec.RecommendationID, &rec.ScopeID, &rec.TaskID, &rec.SessionID, &rec.ResultRef,
		&rec.SafeTitle, &rec.SafeSummary, &rec.State, &rec.EvaluatedIntentSeq,
		&rec.EvaluatedActivityState, &rec.PolicyVersion, &rec.GrantSource, &rec.GrantDeviceID,
		&rec.GrantGeneration, &needsReval, &rec.EvaluationCount, &rec.CreatedAt, &rec.UpdatedAt)
	if err != nil {
		return Recommendation{}, err
	}
	rec.NeedsRevalidation = needsReval == 1

	// Claimed/Consumed/UnreadOnly recommendations are terminal or in delivery.
	if rec.State == RecStateClaimed || rec.State == RecStateConsumed || rec.State == RecStateUnreadOnly {
		return rec, nil
	}

	headSeq, intentMatches, headErr := currentRecommendationIntent(ctx, tx, rec, now)

	// Fast-path: if already evaluated for this exact (headSeq, activityState, policyVersion)
	// and state matches whether intent+activity still hold, do NOT re-invoke worthFn.
	sameInputs := rec.EvaluationCount > 0 &&
		rec.EvaluatedActivityState == activityState &&
		rec.PolicyVersion == policyVersion &&
		((headErr == nil && rec.EvaluatedIntentSeq == headSeq) || (!intentMatches && rec.State == RecStateHeld))

	if sameInputs {
		if rec.State == RecStateEligible && !intentMatches {
			// Head intent changed or grant revoked; demote Eligible -> Held.
			if _, err := tx.ExecContext(ctx, `
				UPDATE proactive_recommendations SET state = ?, updated_at = ?
				WHERE recommendation_id = ?`, RecStateHeld, utc(now), rec.RecommendationID); err != nil {
				return Recommendation{}, err
			}
			if err := tx.Commit(); err != nil {
				return Recommendation{}, err
			}
			committed = true
			rec.State = RecStateHeld
			rec.UpdatedAt = utc(now)
		}
		return rec, nil
	}

	// Gate 3: Activity suitability.
	activityOK := true
	if activityFn != nil {
		activityOK = activityFn(activityState)
	}

	// If Gate 2 or Gate 3 fails, keep Held (or demote Eligible -> Held) without calling worthFn.
	if !intentMatches || !activityOK {
		nextSeq := rec.EvaluatedIntentSeq
		if nextSeq == 0 && headErr == nil {
			nextSeq = headSeq
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE proactive_recommendations
			SET state = ?, evaluated_intent_seq = ?, evaluated_activity_state = ?, policy_version = ?, updated_at = ?
			WHERE recommendation_id = ?`,
			RecStateHeld, nextSeq, activityState, policyVersion, utc(now), rec.RecommendationID); err != nil {
			return Recommendation{}, err
		}
		if err := tx.Commit(); err != nil {
			return Recommendation{}, err
		}
		committed = true
		rec.State = RecStateHeld
		rec.EvaluatedIntentSeq = nextSeq
		rec.EvaluatedActivityState = activityState
		rec.PolicyVersion = policyVersion
		rec.UpdatedAt = utc(now)
		return rec, nil
	}

	// Gate 1: Content worth sending (only called when inputs changed and Gates 2 & 3 pass).
	worthOK := true
	if worthFn != nil {
		var wErr error
		worthOK, wErr = worthFn(ctx, rec)
		if wErr != nil {
			return Recommendation{}, fmt.Errorf("behavior: worth gate failed: %w", wErr)
		}
	}
	nextState := RecStateHeld
	if worthOK {
		nextState = RecStateEligible
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE proactive_recommendations
		SET state = ?, evaluated_intent_seq = ?, evaluated_activity_state = ?,
			policy_version = ?, evaluation_count = evaluation_count + 1, updated_at = ?
		WHERE recommendation_id = ?`,
		nextState, headSeq, activityState, policyVersion, utc(now), rec.RecommendationID); err != nil {
		return Recommendation{}, err
	}
	if err := tx.Commit(); err != nil {
		return Recommendation{}, err
	}
	committed = true
	rec.State = nextState
	rec.EvaluatedIntentSeq = headSeq
	rec.EvaluatedActivityState = activityState
	rec.PolicyVersion = policyVersion
	rec.EvaluationCount++
	rec.UpdatedAt = utc(now)
	return rec, nil
}

// A claim may happen long after evaluation. Check validity and source grants
// in the same transaction that will reserve attention on the claiming device.
func currentRecommendationIntent(ctx context.Context, tx *sql.Tx, rec Recommendation, now time.Time) (uint64, bool, error) {
	scopeID := rec.ScopeID
	// Read current head snapshot and grant status.
	var headSeq uint64
	var headValidUntil time.Time
	var snapSource, snapDevice string
	var snapGen uint64
	headErr := tx.QueryRowContext(ctx, `
		SELECT h.seq, s.valid_until, s.source, s.device_id, s.grant_generation
		FROM intent_snapshot_head AS h
		JOIN intent_snapshots AS s ON s.snapshot_id = h.snapshot_id
		WHERE h.scope_id = ?`, scopeID).Scan(&headSeq, scanTime(&headValidUntil), &snapSource, &snapDevice, &snapGen)

	// Gate 2: Intent matches current valid head snapshot and grant is active.
	intentMatches := headErr == nil && headSeq > 0 && headValidUntil.After(now) && !rec.NeedsRevalidation
	if intentMatches && rec.EvaluatedIntentSeq > 0 && rec.EvaluatedIntentSeq != headSeq {
		intentMatches = false
	}
	if intentMatches && rec.GrantSource != "" {
		var liveGen uint64
		var auth, paused int
		gErr := tx.QueryRowContext(ctx, `
			SELECT generation, authorized, paused FROM behavior_grants
			WHERE scope_id = ? AND source = ? AND device_id = ?`,
			scopeID, rec.GrantSource, deviceKey(rec.GrantDeviceID)).Scan(&liveGen, &auth, &paused)
		if gErr != nil || auth != 1 || paused != 0 || (rec.GrantGeneration > 0 && liveGen != rec.GrantGeneration) {
			intentMatches = false
		}
	}

	return headSeq, intentMatches, headErr
}
