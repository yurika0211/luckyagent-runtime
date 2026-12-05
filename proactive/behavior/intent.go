package behavior

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Intent is one structured reading of a batch. An observation is not a fact:
// Fact is empty unless the model result explicitly separates one, and this
// package never copies Summary into Fact.
type Intent struct {
	Project            string
	Goal               string
	Question           string
	Confidence         float64
	Evidence           []string
	AcceptanceCriteria []string
	Unknown            bool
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
// whose result was unknown.
type Grant struct {
	Generation    uint64
	UploadEnabled bool
	BudgetAllow   func(scopeID string, seq uint64) error
}

// Publish asks the model about one sealed batch and CAS-publishes the result.
// A snapshot whose seq is older than the published pointer is stored as
// obsolete and does not move the pointer. A repeated result for the same seq
// does not publish a second time. published is true only on the first publish
// of a newer, unexpired, still-authorized snapshot.
func (s *Store) Publish(ctx context.Context, grant Grant, model Model, batch BehaviorBatch, now time.Time) (published bool, err error) {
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
	if batch.GrantGeneration != grant.Generation {
		return false, ErrGrantRevoked{Batch: batch.GrantGeneration, Current: grant.Generation}
	}
	if !grant.UploadEnabled {
		return false, ErrUploadDisabled{}
	}
	if grant.BudgetAllow != nil {
		if err := grant.BudgetAllow(batch.ScopeID, batch.Seq); err != nil {
			return false, err
		}
	}
	if err := s.markProcessing(ctx, batch.BatchID); err != nil {
		return false, err
	}
	result, err := model.Recognize(ctx, batch)
	if err != nil {
		return false, err
	}
	result.Seq = batch.Seq
	result.SourceBatchID = batch.BatchID
	result.ScopeID = batch.ScopeID
	result.GrantGeneration = grant.Generation
	if strings.TrimSpace(result.SnapshotID) == "" {
		return false, fmt.Errorf("behavior: snapshot_id is required")
	}
	if !result.ValidUntil.After(now) {
		return false, fmt.Errorf("behavior: snapshot is already expired")
	}
	return s.casPublish(ctx, result)
}

func (s *Store) markProcessing(ctx context.Context, batchID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE behavior_batches SET state = ?
		WHERE batch_id = ? AND state IN (?, ?)`,
		BatchProcessing, batchID, BatchSealed, BatchProcessing)
	return err
}

func (s *Store) casPublish(ctx context.Context, snap IntentSnapshot) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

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
		INSERT INTO intent_snapshot_head (scope_id, seq, snapshot_id)
		VALUES (?, ?, ?)
		ON CONFLICT(scope_id) DO UPDATE SET
			seq = excluded.seq,
			snapshot_id = excluded.snapshot_id
		WHERE excluded.seq > intent_snapshot_head.seq`,
		snap.ScopeID, snap.Seq, snap.SnapshotID); err != nil {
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
	_, err := tx.ExecContext(ctx, `
		INSERT INTO intent_snapshots (
			snapshot_id, seq, source_batch_id, scope_id, body, observed_until,
			valid_until, authorization_scope, grant_generation, current
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(snapshot_id) DO NOTHING`,
		snap.SnapshotID, snap.Seq, snap.SourceBatchID, snap.ScopeID, encodeIntents(snap.Intents),
		utc(snap.ObservedUntil), utc(snap.ValidUntil), snap.AuthorizationScope, snap.GrantGeneration, flag)
	return err
}

// LatestSnapshot is the published pointer for the scope. An expired pointer
// reports ok=false so the caller treats the intent as unknown.
func (s *Store) LatestSnapshot(ctx context.Context, scopeID string, now time.Time) (IntentSnapshot, bool, error) {
	var snap IntentSnapshot
	var body string
	err := s.db.QueryRowContext(ctx, `
		SELECT snapshot_id, seq, source_batch_id, scope_id, body, observed_until,
			valid_until, authorization_scope, grant_generation
		FROM intent_snapshots
		WHERE scope_id = ? AND current = 1 AND valid_until > ?
		ORDER BY seq DESC LIMIT 1`, scopeID, utc(now)).Scan(
		&snap.SnapshotID, &snap.Seq, &snap.SourceBatchID, &snap.ScopeID, &body,
		scanTime(&snap.ObservedUntil), scanTime(&snap.ValidUntil),
		&snap.AuthorizationScope, &snap.GrantGeneration)
	if errors.Is(err, sql.ErrNoRows) {
		return IntentSnapshot{}, false, nil
	}
	if err != nil {
		return IntentSnapshot{}, false, err
	}
	snap.Intents = decodeIntents(body)
	return snap, true, nil
}

func encodeIntents(intents []Intent) string {
	var b strings.Builder
	for _, intent := range intents {
		fmt.Fprintf(&b, "%s\t%s\t%s\t%g\t%t\t%s\n",
			escape(intent.Project), escape(intent.Goal), escape(intent.Question),
			intent.Confidence, intent.Unknown, escape(strings.Join(intent.Evidence, ",")))
	}
	return b.String()
}

func decodeIntents(body string) []Intent {
	var out []Intent
	for _, line := range strings.Split(body, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) < 6 {
			continue
		}
		var confidence float64
		_, _ = fmt.Sscan(parts[3], &confidence)
		out = append(out, Intent{
			Project: unescape(parts[0]), Goal: unescape(parts[1]), Question: unescape(parts[2]),
			Confidence: confidence, Unknown: parts[4] == "true",
			Evidence: splitEvidence(unescape(parts[5])),
		})
	}
	return out
}

func splitEvidence(text string) []string {
	if text == "" {
		return nil
	}
	return strings.Split(text, ",")
}

func escape(text string) string {
	text = strings.ReplaceAll(text, `\`, `\\`)
	text = strings.ReplaceAll(text, "\t", `\t`)
	return strings.ReplaceAll(text, "\n", `\n`)
}

func unescape(text string) string {
	text = strings.ReplaceAll(text, `\n`, "\n")
	text = strings.ReplaceAll(text, `\t`, "\t")
	return strings.ReplaceAll(text, `\\`, `\`)
}
