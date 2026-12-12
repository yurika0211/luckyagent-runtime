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
	Mode              string
	Project           string
	Goal              string
	Question          string
	ExpectedOutput    string
	Acceptance        []string
	Evidence          []string
	SnapshotSeq       uint64
	MergeIntoExisting bool
	// Outcome names why this call wrote, merged, or wrote nothing.
	// consumed on the snapshot is not this value.
	Outcome string
}

const (
	OutcomeCreated       = "created"
	OutcomeMerged        = "merged"
	OutcomeNotHead       = "not_head"
	OutcomeExpired       = "expired"
	OutcomeUnauthorized  = "unauthorized"
	OutcomeNotActionable = "not_actionable"
)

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
	var snapshotID, sourceBatchID, source, deviceID string
	var grantGeneration uint64
	var validUntil time.Time
	err = tx.QueryRowContext(ctx, `
		SELECT s.snapshot_id, s.valid_until, s.source_batch_id, s.source, s.device_id, s.grant_generation
		FROM intent_snapshot_head AS h
		JOIN intent_snapshots AS s ON s.snapshot_id = h.snapshot_id
		WHERE h.scope_id = ? AND h.seq = ?`, scopeID, seq).Scan(
		&snapshotID, scanTime(&validUntil), &sourceBatchID, &source, &deviceID, &grantGeneration)
	if errors.Is(err, sql.ErrNoRows) {
		return ResearchProposal{Outcome: OutcomeNotHead}, false, nil
	}
	if err == nil && !validUntil.After(now) {
		return ResearchProposal{Outcome: OutcomeExpired}, false, nil
	}
	if err != nil {
		return ResearchProposal{}, false, err
	}
	if source != "mixed" {
		var live uint64
		var authorized, paused int
		err = tx.QueryRowContext(ctx, `
			SELECT generation, authorized, paused FROM behavior_grants
			WHERE scope_id = ? AND source = ? AND device_id = ?`,
			scopeID, source, deviceKey(deviceID)).Scan(&live, &authorized, &paused)
		if errors.Is(err, sql.ErrNoRows) || authorized != 1 || paused != 0 || live != grantGeneration {
			return ResearchProposal{Outcome: OutcomeUnauthorized}, false, nil
		}
		if err != nil {
			return ResearchProposal{}, false, err
		}
	} else {
		var totalMembers, activeMembers int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*), COUNT(CASE WHEN g.authorized = 1 AND g.paused = 0 AND g.generation = e.grant_generation THEN 1 END)
			FROM behavior_batch_events AS bbe
			JOIN behavior_events AS e ON e.scope_id = bbe.scope_id AND e.event_id = bbe.event_id
			LEFT JOIN behavior_grants AS g
			  ON g.scope_id = e.scope_id AND g.source = e.source AND g.device_id = e.device_id
			WHERE bbe.batch_id = ? AND e.scope_id = ?`,
			sourceBatchID, scopeID).Scan(&totalMembers, &activeMembers); err != nil {
			return ResearchProposal{}, false, err
		}
		if totalMembers == 0 || activeMembers != totalMembers {
			return ResearchProposal{Outcome: OutcomeUnauthorized}, false, nil
		}
	}
	if intent.Unknown || strings.TrimSpace(intent.Question) == "" || len(intent.Acceptance()) == 0 {
		return ResearchProposal{Outcome: OutcomeNotActionable}, false, nil
	}
	mode := strings.ToLower(strings.TrimSpace(intent.Action))
	if mode != ActionInvestigate {
		mode = ActionResearch
	}
	fingerprint := Fingerprint(intent)
	proposal := ResearchProposal{
		ProposalID:     fingerprint + ":" + itoa(seq),
		Fingerprint:    fingerprint,
		Mode:           mode,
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
	if n == 1 {
		if err := tx.Commit(); err != nil {
			return ResearchProposal{}, false, err
		}
		committed = true
		proposal.Outcome = OutcomeCreated
		return proposal, true, nil
	}
	// The row already exists. Append evidence that is not already stored
	// and return the stored proposal id. A second merge of the same quote
	// does not grow the list.
	var storedID, storedBody string
	err = tx.QueryRowContext(ctx, `
		SELECT proposal_id, body FROM behavior_proposals
		WHERE scope_id = ? AND fingerprint = ?`, scopeID, fingerprint).Scan(&storedID, &storedBody)
	if err != nil {
		return ResearchProposal{}, false, err
	}
	var stored ResearchProposal
	if err := json.Unmarshal([]byte(storedBody), &stored); err != nil {
		return ResearchProposal{}, false, err
	}
	seen := map[string]bool{}
	for _, item := range stored.Evidence {
		seen[item] = true
	}
	for _, item := range proposal.Evidence {
		if item == "" || seen[item] {
			continue
		}
		seen[item] = true
		stored.Evidence = append(stored.Evidence, item)
	}
	stored.ProposalID = storedID
	stored.MergeIntoExisting = true
	stored.Outcome = OutcomeMerged
	merged, err := json.Marshal(stored)
	if err != nil {
		return ResearchProposal{}, false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE behavior_proposals SET body = ?
		WHERE scope_id = ? AND fingerprint = ?`,
		string(merged), scopeID, fingerprint); err != nil {
		return ResearchProposal{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return ResearchProposal{}, false, err
	}
	committed = true
	return stored, true, nil
}

// Fingerprint is the stable project plus a stable object when the intent has
// one, otherwise the normalized goal. Question is a rewrite of the same
// opportunity and does not participate. Intent has no separate object field
// (no file path, issue number, or target), so the key is project and goal.
// A different project or a different normalized goal does not share a
// fingerprint. Normalization is TrimSpace, collapsed whitespace, and trimmed
// edge punctuation — not semantic similarity.
func Fingerprint(intent Intent) string {
	sum := sha256.Sum256([]byte(normalizeText(intent.Project) + "\n" + normalizeGoal(intent.Goal)))
	return hex.EncodeToString(sum[:])
}

func normalizeText(text string) string {
	fields := strings.FieldsFunc(strings.ToLower(text), unicode.IsSpace)
	return strings.Join(fields, " ")
}

func normalizeGoal(text string) string {
	return strings.TrimFunc(normalizeText(text), isEdgePunct)
}

func isEdgePunct(r rune) bool {
	return unicode.IsPunct(r) || unicode.IsSymbol(r)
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

// ListProposals returns persisted research proposals for scopeID.
func (s *Store) ListProposals(ctx context.Context, scopeID string, openOnly bool) ([]ResearchProposal, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("behavior: store is required")
	}
	query := `SELECT body, proposal_id, snapshot_seq FROM behavior_proposals WHERE scope_id = ?`
	if openOnly {
		query += ` AND open = 1`
	}
	query += ` ORDER BY snapshot_seq DESC`
	rows, err := s.db.QueryContext(ctx, query, scopeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ResearchProposal
	for rows.Next() {
		var rawBody, pid string
		var seq uint64
		if err := rows.Scan(&rawBody, &pid, &seq); err != nil {
			return nil, err
		}
		var prop ResearchProposal
		if err := json.Unmarshal([]byte(rawBody), &prop); err != nil {
			return nil, err
		}
		if prop.ProposalID == "" {
			prop.ProposalID = pid
		}
		if prop.SnapshotSeq == 0 {
			prop.SnapshotSeq = seq
		}
		out = append(out, prop)
	}
	return out, rows.Err()
}
