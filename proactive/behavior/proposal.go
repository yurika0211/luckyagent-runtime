package behavior

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode"
)

// ResearchProposal is a concrete research opportunity. It is not a task.
// This package records it and does not call the orchestrator.
type ResearchProposal struct {
	ProposalID        string
	Fingerprint       string
	Project           string
	Goal              string
	Question          string
	ExpectedOutput    string
	Acceptance        []string
	Evidence          []string
	SnapshotSeq       uint64
	MergeIntoExisting bool
}

// Opportunity reads one intent and persists the proposal. Unknown, or an
// intent with no concrete question and no acceptance criteria, produces no
// row. A fingerprint that already has an open row records merge evidence and
// does not insert a second proposal. The open set is the table, not a map the
// caller can forget to pass.
func (s *Store) Opportunity(ctx context.Context, scopeID string, seq uint64, intent Intent) (ResearchProposal, bool, error) {
	return s.OpportunityAt(ctx, scopeID, seq, intent, time.Time{})
}

// OpportunityAt is Opportunity at a caller clock. A zero now uses the wall clock.
// The snapshot must exist, be the current head, still be valid, and still
// have an authorized device grant. A missing or stale snapshot writes nothing.
func (s *Store) OpportunityAt(ctx context.Context, scopeID string, seq uint64, intent Intent, now time.Time) (ResearchProposal, bool, error) {
	if s == nil || s.db == nil {
		return ResearchProposal{}, false, errors.New("behavior: store is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ResearchProposal{}, false, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	var snapshotID, source, deviceID string
	var grantGeneration uint64
	var validUntil time.Time
	err = tx.QueryRowContext(ctx, `
		SELECT s.snapshot_id, s.valid_until, s.source, s.device_id, s.grant_generation
		FROM intent_snapshot_head AS h
		JOIN intent_snapshots AS s ON s.snapshot_id = h.snapshot_id
		WHERE h.scope_id = ? AND h.seq = ?`, scopeID, seq).Scan(
		&snapshotID, scanTime(&validUntil), &source, &deviceID, &grantGeneration)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !validUntil.After(now)) {
		return ResearchProposal{}, false, nil
	}
	if err != nil {
		return ResearchProposal{}, false, err
	}
	var live uint64
	var authorized, paused int
	err = tx.QueryRowContext(ctx, `
		SELECT generation, authorized, paused FROM behavior_grants
		WHERE scope_id = ? AND source = ? AND device_id = ?`,
		scopeID, source, deviceKey(deviceID)).Scan(&live, &authorized, &paused)
	if errors.Is(err, sql.ErrNoRows) || authorized != 1 || paused != 0 || live != grantGeneration {
		return ResearchProposal{}, false, nil
	}
	if err != nil {
		return ResearchProposal{}, false, err
	}
	if intent.Unknown || strings.TrimSpace(intent.Question) == "" || len(intent.Acceptance()) == 0 {
		return ResearchProposal{}, false, nil
	}
	fingerprint := Fingerprint(intent.Project, intent.Goal, intent.Question)
	proposal := ResearchProposal{
		ProposalID:     fingerprint + ":" + itoa(seq),
		Fingerprint:    fingerprint,
		Project:        normalizeText(intent.Project),
		Goal:           normalizeText(intent.Goal),
		Question:       normalizeText(intent.Question),
		ExpectedOutput: strings.TrimSpace(intent.Goal),
		Acceptance:     intent.Acceptance(),
		Evidence:       append([]string(nil), intent.Evidence...),
		SnapshotSeq:    seq,
	}
	body, err := json.Marshal(proposal)
	if err != nil {
		return ResearchProposal{}, false, err
	}
	res, err := tx.ExecContext(ctx, `
		INSERT INTO behavior_proposals (scope_id, fingerprint, proposal_id, snapshot_seq, body, open)
		VALUES (?, ?, ?, ?, ?, 1)
		ON CONFLICT(scope_id, fingerprint) DO NOTHING`,
		scopeID, fingerprint, proposal.ProposalID, seq, string(body))
	if err != nil {
		return ResearchProposal{}, false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return ResearchProposal{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return ResearchProposal{}, false, err
	}
	committed = true
	if n == 1 {
		return proposal, true, nil
	}
	proposal.ProposalID = ""
	proposal.MergeIntoExisting = true
	return proposal, true, nil
}

// Fingerprint is the normalized project, goal, and question. Two intents with
// any of those three different do not share a fingerprint, however similar
// their wording is before normalization.
func Fingerprint(project, goal, question string) string {
	sum := sha256.Sum256([]byte(normalizeText(project) + "\n" + normalizeText(goal) + "\n" + normalizeText(question)))
	return hex.EncodeToString(sum[:])
}

func normalizeText(text string) string {
	fields := strings.FieldsFunc(strings.ToLower(text), unicode.IsSpace)
	return strings.Join(fields, " ")
}

func itoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// Acceptance is the concrete done condition carried on the intent. An empty
// list means there is no research opportunity yet.
func (intent Intent) Acceptance() []string {
	if intent.Unknown || strings.TrimSpace(intent.Question) == "" {
		return nil
	}
	return intent.AcceptanceCriteria
}
