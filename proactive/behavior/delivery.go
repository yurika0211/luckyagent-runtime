package behavior

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	ReservationHeld     = "held"
	ReservationConsumed = "consumed"
	ReservationReleased = "released"
	ReservationUnknown  = "unknown"

	ClaimStateClaimed    = "claimed"
	ClaimStateAcked      = "acked"
	ClaimStateUnknown    = "unknown"
	ClaimStateUnreadOnly = "unread_only"
	ClaimStateReleased   = "released"

	ReconcileDelivered      = "delivered"
	ReconcileNeverSubmitted = "never_submitted"
	ReconcileUncertain      = "uncertain"
)

var (
	ErrAlreadyClaimed    = errors.New("behavior: recommendation already claimed")
	ErrAttentionQuota    = errors.New("behavior: daily attention quota exhausted")
	ErrDeviceMismatch    = errors.New("behavior: only the claiming device can reconcile unknown delivery")
	ErrRecommendationNot = errors.New("behavior: recommendation is not eligible")
)

// DeliveryClaim records the unique global claim for a recommendation.
type DeliveryClaim struct {
	RecommendationID string
	ScopeID          string
	DeviceID         string
	ClaimToken       string
	State            string
	ReservationID    string
	ClaimedAt        string
	AckedAt          string
}

func randomID(prefix string) (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return prefix + "-" + hex.EncodeToString(b[:]), nil
}

// ClaimRecommendation atomically reserves daily attention quota and acquires
// the single global DeliveryClaim for an Eligible recommendation.
// If daily attention quota is exhausted, the recommendation is kept Held.
func (s *Store) ClaimRecommendation(ctx context.Context, scopeID, recommendationID, deviceID string, dailyLimit int, now time.Time) (DeliveryClaim, bool, error) {
	if s == nil || s.db == nil {
		return DeliveryClaim{}, false, errors.New("behavior: store is required")
	}
	deviceID = strings.TrimSpace(deviceID)
	if scopeID == "" || recommendationID == "" || deviceID == "" {
		return DeliveryClaim{}, false, errors.New("behavior: scope_id, recommendation_id, and device_id are required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	day := now.UTC().Format("2006-01-02")
	ts := utc(now)

	claimToken, err := randomID("clm")
	if err != nil {
		return DeliveryClaim{}, false, err
	}
	resID, err := randomID("att")
	if err != nil {
		return DeliveryClaim{}, false, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return DeliveryClaim{}, false, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var existingState string
	err = tx.QueryRowContext(ctx, `
		SELECT state FROM delivery_claims WHERE recommendation_id = ?`, recommendationID).Scan(&existingState)
	if err == nil && existingState != ClaimStateReleased {
		return DeliveryClaim{}, false, ErrAlreadyClaimed
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return DeliveryClaim{}, false, err
	}

	var rec Recommendation
	rec.ScopeID = scopeID
	var needsReval int
	err = tx.QueryRowContext(ctx, `
		SELECT state, needs_revalidation, evaluated_intent_seq, grant_source, grant_device_id, grant_generation FROM proactive_recommendations
		WHERE scope_id = ? AND recommendation_id = ?`, scopeID, recommendationID).Scan(&rec.State, &needsReval, &rec.EvaluatedIntentSeq, &rec.GrantSource, &rec.GrantDeviceID, &rec.GrantGeneration)
	if err != nil {
		return DeliveryClaim{}, false, err
	}
	if rec.State != RecStateEligible || needsReval == 1 {
		return DeliveryClaim{}, false, ErrRecommendationNot
	}

	_, valid, err := currentRecommendationIntent(ctx, tx, rec, now)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return DeliveryClaim{}, false, err
	}
	if !valid {
		return DeliveryClaim{}, false, ErrRecommendationNot
	}

	var used int
	err = tx.QueryRowContext(ctx, `
		SELECT used_count FROM attention_daily_budget WHERE scope_id = ? AND day = ?`, scopeID, day).Scan(&used)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return DeliveryClaim{}, false, err
	}
	if dailyLimit <= 0 || used >= dailyLimit {
		// Reservation failed -> keep recommendation Held.
		if _, err := tx.ExecContext(ctx, `
			UPDATE proactive_recommendations SET state = ?, updated_at = ?
			WHERE recommendation_id = ?`, RecStateHeld, ts, recommendationID); err != nil {
			return DeliveryClaim{}, false, err
		}
		if err := tx.Commit(); err != nil {
			return DeliveryClaim{}, false, err
		}
		committed = true
		return DeliveryClaim{}, false, ErrAttentionQuota
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO attention_daily_budget (scope_id, day, used_count, last_consumed_at)
		VALUES (?, ?, 1, '')
		ON CONFLICT(scope_id, day) DO UPDATE SET used_count = attention_daily_budget.used_count + 1`,
		scopeID, day); err != nil {
		return DeliveryClaim{}, false, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO attention_reservations (reservation_id, scope_id, day, recommendation_id, device_id, state, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		resID, scopeID, day, recommendationID, deviceID, ReservationHeld, ts, ts); err != nil {
		return DeliveryClaim{}, false, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO delivery_claims (recommendation_id, scope_id, device_id, claim_token, state, reservation_id, claimed_at, acked_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, '')
		ON CONFLICT(recommendation_id) DO UPDATE SET
			device_id = excluded.device_id,
			claim_token = excluded.claim_token,
			state = excluded.state,
			reservation_id = excluded.reservation_id,
			claimed_at = excluded.claimed_at,
			acked_at = ''
		WHERE delivery_claims.state = 'released'`,
		recommendationID, scopeID, deviceID, claimToken, ClaimStateClaimed, resID, ts); err != nil {
		return DeliveryClaim{}, false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE proactive_recommendations SET state = ?, updated_at = ?
		WHERE recommendation_id = ?`, RecStateClaimed, ts, recommendationID); err != nil {
		return DeliveryClaim{}, false, err
	}

	if err := tx.Commit(); err != nil {
		return DeliveryClaim{}, false, err
	}
	committed = true
	return DeliveryClaim{
		RecommendationID: recommendationID,
		ScopeID:          scopeID,
		DeviceID:         deviceID,
		ClaimToken:       claimToken,
		State:            ClaimStateClaimed,
		ReservationID:    resID,
		ClaimedAt:        ts,
	}, true, nil
}

// AckDelivery finalizes a claimed recommendation as Consumed and starts the
// notification cooldown. Repeated ACKs with the same claim token are idempotent
// and do not consume additional quota or reset the cooldown timestamp.
func (s *Store) AckDelivery(ctx context.Context, scopeID, recommendationID, deviceID, claimToken string, now time.Time) (bool, error) {
	if s == nil || s.db == nil {
		return false, errors.New("behavior: store is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ts := utc(now)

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

	var curDevice, curToken, curState, resID string
	err = tx.QueryRowContext(ctx, `
		SELECT device_id, claim_token, state, reservation_id
		FROM delivery_claims WHERE scope_id = ? AND recommendation_id = ?`,
		scopeID, recommendationID).Scan(&curDevice, &curToken, &curState, &resID)
	if err != nil {
		return false, err
	}
	if curDevice != deviceID || curToken != claimToken {
		return false, ErrDeviceMismatch
	}
	if curState == ClaimStateAcked {
		// Idempotent repeat ACK: do not deduct quota again or reset cooldown.
		return true, nil
	}
	if curState != ClaimStateClaimed && curState != ClaimStateUnknown {
		return false, fmt.Errorf("behavior: cannot ack claim in state %s", curState)
	}

	var day string
	if err := tx.QueryRowContext(ctx, `
		SELECT day FROM attention_reservations WHERE reservation_id = ?`, resID).Scan(&day); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE delivery_claims SET state = ?, acked_at = ?
		WHERE recommendation_id = ?`, ClaimStateAcked, ts, recommendationID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE attention_reservations SET state = ?, updated_at = ?
		WHERE reservation_id = ?`, ReservationConsumed, ts, resID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE attention_daily_budget SET last_consumed_at = ?
		WHERE scope_id = ? AND day = ?`, ts, scopeID, day); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE proactive_recommendations SET state = ?, updated_at = ?
		WHERE recommendation_id = ?`, RecStateConsumed, ts, recommendationID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	committed = true
	return false, nil
}

// MarkDeliveryUnknown marks an unacknowledged claim as Unknown (preserving
// reserved quota and blocking claims from other devices).
func (s *Store) MarkDeliveryUnknown(ctx context.Context, scopeID, recommendationID, deviceID, claimToken string, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ts := utc(now)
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

	var curDevice, curToken, curState, resID string
	if err := tx.QueryRowContext(ctx, `
		SELECT device_id, claim_token, state, reservation_id FROM delivery_claims
		WHERE scope_id = ? AND recommendation_id = ?`, scopeID, recommendationID).Scan(&curDevice, &curToken, &curState, &resID); err != nil {
		return err
	}
	if curDevice != deviceID || curToken != claimToken {
		return ErrDeviceMismatch
	}
	// A delayed timeout must not roll back an acknowledgement, a release
	// or a completed reconciliation.
	if curState == ClaimStateUnknown {
		return nil
	}
	if curState != ClaimStateClaimed {
		return fmt.Errorf("behavior: cannot mark claim in state %s unknown", curState)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE delivery_claims SET state = ? WHERE recommendation_id = ?`, ClaimStateUnknown, recommendationID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE attention_reservations SET state = ?, updated_at = ? WHERE reservation_id = ?`,
		ReservationUnknown, ts, resID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

// ReconcileUnknownDelivery lets ONLY the original claiming device resolve an
// Unknown delivery:
//   - ReconcileDelivered -> Ack/Consumed
//   - ReconcileNeverSubmitted -> release reservation & claim, return recommendation to Eligible
//   - ReconcileUncertain -> UnreadOnly, keep quota occupied
func (s *Store) ReconcileUnknownDelivery(ctx context.Context, scopeID, recommendationID, deviceID, claimToken, outcome string, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if outcome == ReconcileDelivered {
		_, err := s.AckDelivery(ctx, scopeID, recommendationID, deviceID, claimToken, now)
		return err
	}
	ts := utc(now)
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

	var curDevice, curToken, curState, resID string
	if err := tx.QueryRowContext(ctx, `
		SELECT device_id, claim_token, state, reservation_id FROM delivery_claims
		WHERE scope_id = ? AND recommendation_id = ?`, scopeID, recommendationID).Scan(&curDevice, &curToken, &curState, &resID); err != nil {
		return err
	}
	if curDevice != deviceID || curToken != claimToken {
		return ErrDeviceMismatch
	}
	if curState != ClaimStateUnknown && curState != ClaimStateClaimed {
		return fmt.Errorf("behavior: claim in state %s cannot be reconciled", curState)
	}

	switch outcome {
	case ReconcileNeverSubmitted:
		var day string
		if err := tx.QueryRowContext(ctx, `SELECT day FROM attention_reservations WHERE reservation_id = ?`, resID).Scan(&day); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE delivery_claims SET state = ? WHERE recommendation_id = ?`, ClaimStateReleased, recommendationID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE attention_reservations SET state = ?, updated_at = ? WHERE reservation_id = ?`,
			ReservationReleased, ts, resID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE attention_daily_budget SET used_count = MAX(0, used_count - 1)
			WHERE scope_id = ? AND day = ?`, scopeID, day); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE proactive_recommendations SET state = ?, updated_at = ?
			WHERE recommendation_id = ? AND state = ? AND needs_revalidation = 0`, RecStateEligible, ts, recommendationID, RecStateClaimed); err != nil {
			return err
		}
	case ReconcileUncertain:
		if _, err := tx.ExecContext(ctx, `
			UPDATE delivery_claims SET state = ? WHERE recommendation_id = ?`, ClaimStateUnreadOnly, recommendationID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE attention_reservations SET state = ?, updated_at = ? WHERE reservation_id = ?`,
			ReservationUnknown, ts, resID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE proactive_recommendations SET state = ?, updated_at = ?
			WHERE recommendation_id = ?`, RecStateUnreadOnly, ts, recommendationID); err != nil {
			return err
		}
	default:
		return fmt.Errorf("behavior: unknown reconcile outcome %q", outcome)
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

// ListDeviceClaims returns delivery claims for a scope and optional deviceID.
func (s *Store) ListDeviceClaims(ctx context.Context, scopeID, deviceID string) ([]DeliveryClaim, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("behavior: store is required")
	}
	query := `
		SELECT recommendation_id, scope_id, device_id, claim_token, state, reservation_id, claimed_at, acked_at
		FROM delivery_claims WHERE scope_id = ?`
	args := []any{scopeID}
	if strings.TrimSpace(deviceID) != "" {
		query += ` AND device_id = ?`
		args = append(args, strings.TrimSpace(deviceID))
	}
	query += ` ORDER BY claimed_at DESC`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DeliveryClaim
	for rows.Next() {
		var c DeliveryClaim
		if err := rows.Scan(&c.RecommendationID, &c.ScopeID, &c.DeviceID, &c.ClaimToken, &c.State, &c.ReservationID, &c.ClaimedAt, &c.AckedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
