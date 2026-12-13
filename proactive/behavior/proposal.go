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
	// OtherQuestions holds questions from later occurrences of the same
	// project and goal that differ from Question. The first question stays
	// primary.
	OtherQuestions []string `json:",omitempty"`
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
	fingerprint := ProposalFingerprint(intent)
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
	// A row written before the question left the fingerprint is stored under
	// the old key. Merge into it instead of inserting a second row.
	rowFingerprint, err := legacyProposalFingerprint(ctx, tx, scopeID, fingerprint)
	if err != nil {
		return ResearchProposal{}, false, err
	}
	var n int64
	if rowFingerprint == "" {
		rowFingerprint = fingerprint
		res, err := tx.ExecContext(ctx, `
			INSERT INTO behavior_proposals (scope_id, fingerprint, proposal_id, snapshot_seq, body, open)
			VALUES (?, ?, ?, ?, ?, 1)
			ON CONFLICT(scope_id, fingerprint) DO NOTHING`,
			scopeID, fingerprint, proposal.ProposalID, seq, string(body))
		if err != nil {
			return ResearchProposal{}, false, err
		}
		if n, err = res.RowsAffected(); err != nil {
			return ResearchProposal{}, false, err
		}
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
	var storedOpen int
	err = tx.QueryRowContext(ctx, `
		SELECT proposal_id, body, open FROM behavior_proposals
		WHERE scope_id = ? AND fingerprint = ?`, scopeID, rowFingerprint).Scan(&storedID, &storedBody, &storedOpen)
	if err != nil {
		return ResearchProposal{}, false, err
	}
	if storedOpen == 0 {
		// A closed proposal does not absorb a new occurrence: merging into it
		// would leave the open list empty. Reopen the row as a fresh proposal.
		if _, err := tx.ExecContext(ctx, `
			UPDATE behavior_proposals SET proposal_id = ?, snapshot_seq = ?, body = ?, open = 1
			WHERE scope_id = ? AND fingerprint = ?`,
			proposal.ProposalID, seq, string(body), scopeID, rowFingerprint); err != nil {
			return ResearchProposal{}, false, err
		}
		if err := tx.Commit(); err != nil {
			return ResearchProposal{}, false, err
		}
		committed = true
		proposal.Outcome = OutcomeCreated
		return proposal, true, nil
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
	// Keep a different question from the same goal. The stored question stays
	// primary, and a repeat of any known question does not grow the list.
	knownQuestions := map[string]bool{normalizeText(stored.Question): true}
	for _, item := range stored.OtherQuestions {
		knownQuestions[normalizeText(item)] = true
	}
	if q := proposal.Question; q != "" && !knownQuestions[q] {
		stored.OtherQuestions = append(stored.OtherQuestions, q)
	}
	stored.ProposalID = storedID
	stored.MergeIntoExisting = true
	stored.Outcome = OutcomeMerged
	// The proposal is live on this head. Move it off the snapshot that first
	// produced it, which may already have expired.
	if seq > stored.SnapshotSeq {
		stored.SnapshotSeq = seq
	}
	merged, err := json.Marshal(stored)
	if err != nil {
		return ResearchProposal{}, false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE behavior_proposals SET body = ?, snapshot_seq = MAX(snapshot_seq, ?)
		WHERE scope_id = ? AND fingerprint = ?`,
		string(merged), seq, scopeID, rowFingerprint); err != nil {
		return ResearchProposal{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return ResearchProposal{}, false, err
	}
	committed = true
	return stored, true, nil
}

// ProposalFingerprint is the normalized project and goal. Question is a
// rewrite of the same opportunity and does not participate. Intent has no
// separate object field (no file path, issue number, or target), so the key is
// project and goal. Normalization is case folding and collapsed whitespace.
// It does not trim punctuation or symbols: "audit C++", "audit C#" and
// "fix C" stay distinct. This is not semantic similarity.
func ProposalFingerprint(intent Intent) string {
	sum := sha256.Sum256([]byte(normalizeText(intent.Project) + "\n" + normalizeText(intent.Goal)))
	return hex.EncodeToString(sum[:])
}

// Fingerprint is the normalized project, goal, and question. It is the key
// proposals were stored under before question left the fingerprint, and is
// kept so existing callers still compile and rows written under it stay
// readable.
//
// Deprecated: use ProposalFingerprint. New proposals are keyed on project and
// goal only.
func Fingerprint(project, goal, question string) string {
	sum := sha256.Sum256([]byte(normalizeText(project) + "\n" + normalizeText(goal) + "\n" + normalizeText(question)))
	return hex.EncodeToString(sum[:])
}

// legacyProposalFingerprint finds the stored key of a proposal written before
// question left the fingerprint, for the project and goal behind
// fingerprint. It returns "" when a row already exists under fingerprint or
// no legacy row matches. An open row is preferred over a closed one, then the
// newest snapshot.
func legacyProposalFingerprint(ctx context.Context, tx *sql.Tx, scopeID, fingerprint string) (string, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT fingerprint, body FROM behavior_proposals
		WHERE scope_id = ? ORDER BY open DESC, snapshot_seq DESC`, scopeID)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	found := ""
	for rows.Next() {
		var key, rawBody string
		if err := rows.Scan(&key, &rawBody); err != nil {
			return "", err
		}
		if key == fingerprint {
			return "", nil
		}
		if found != "" {
			continue
		}
		var prop ResearchProposal
		if err := json.Unmarshal([]byte(rawBody), &prop); err != nil {
			continue
		}
		if ProposalFingerprint(Intent{Project: prop.Project, Goal: prop.Goal}) == fingerprint {
			found = key
		}
	}
	return found, rows.Err()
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

// CloseProposal sets open=0 for the proposal identified by proposalID or
// fingerprint. Missing rows are a no-op, and a second close stays open=0.
// Callers in the app enqueue path must call this when the task is blocked or
// expired, and when the user rejects the proposal. Those states are not
// written in this package. Validity itself is not a column here: an open row
// whose intent_snapshots.valid_until is already past is omitted by
// ListProposals(openOnly=true) without a separate close.
func (s *Store) CloseProposal(ctx context.Context, scopeID, id string) error {
	if s == nil || s.db == nil {
		return errors.New("behavior: store is required")
	}
	id = strings.TrimSpace(id)
	if strings.TrimSpace(scopeID) == "" || id == "" {
		return errors.New("behavior: scope_id and proposal id are required")
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE behavior_proposals SET open = 0
		WHERE scope_id = ? AND (proposal_id = ? OR fingerprint = ?)`,
		scopeID, id, id)
	return err
}

// ListProposals returns persisted research proposals for scopeID.
// openOnly keeps rows with open=1 whose snapshot valid_until is still after
// now. valid_until lives on intent_snapshots, matched by snapshot_seq, not on
// the proposal row.
func (s *Store) ListProposals(ctx context.Context, scopeID string, openOnly bool) ([]ResearchProposal, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("behavior: store is required")
	}
	query := `SELECT body, proposal_id, snapshot_seq FROM behavior_proposals WHERE scope_id = ?`
	args := []any{scopeID}
	if openOnly {
		query += ` AND open = 1 AND EXISTS (
			SELECT 1 FROM intent_snapshots AS s
			WHERE s.scope_id = behavior_proposals.scope_id
			  AND s.seq = behavior_proposals.snapshot_seq
			  AND s.valid_until > ?
		)`
		args = append(args, utc(time.Now().UTC()))
	}
	query += ` ORDER BY snapshot_seq DESC`
	rows, err := s.db.QueryContext(ctx, query, args...)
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
