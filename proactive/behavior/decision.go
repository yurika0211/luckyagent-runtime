package behavior

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ActionDecision kinds separate cognitive understanding (IntentSnapshot) from
// autonomous action selection.
const (
	ActionNoAction      = "no_action"
	ActionDirectMessage = "direct_message"
	ActionInvestigate   = "investigate"
	ActionResearch      = "research"
)

// ActionDecision records one autonomous decision made for an IntentSnapshot,
// including no_action with its reason, so every cognitive outcome is auditable.
type ActionDecision struct {
	DecisionID    string    `json:"decision_id"`
	ScopeID       string    `json:"scope_id"`
	SnapshotSeq   uint64    `json:"snapshot_seq"`
	Action        string    `json:"action"`
	EvidenceIDs   []string  `json:"evidence_ids,omitempty"`
	Confidence    float64   `json:"confidence"`
	ExpectedValue float64   `json:"expected_value"`
	Title         string    `json:"title,omitempty"`
	Message       string    `json:"message,omitempty"`
	Project       string    `json:"project,omitempty"`
	Goal          string    `json:"goal,omitempty"`
	Question      string    `json:"question,omitempty"`
	Reason        string    `json:"reason,omitempty"`
	BudgetTokens  int       `json:"budget_tokens,omitempty"`
	ExpiresAt     time.Time `json:"expires_at,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

// NormalizeAction returns a valid ActionDecision kind. Unrecognized non-empty
// actions fail-closed to no_action; empty action preserves legacy intent
// compatibility only when not unknown and a concrete question exists.
func NormalizeAction(raw string, unknown bool, hasQuestion bool) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ActionNoAction:
		return ActionNoAction
	case ActionDirectMessage:
		return ActionDirectMessage
	case ActionInvestigate:
		return ActionInvestigate
	case ActionResearch:
		return ActionResearch
	case "":
		if unknown || !hasQuestion {
			return ActionNoAction
		}
		return ActionResearch
	default:
		return ActionNoAction
	}
}

// SaveActionDecision persists one ActionDecision (including no_action).
func (s *Store) SaveActionDecision(ctx context.Context, d ActionDecision) error {
	if s == nil || s.db == nil {
		return errors.New("behavior: store is required")
	}
	if strings.TrimSpace(d.DecisionID) == "" {
		d.DecisionID = uuid.NewString()
	}
	if d.CreatedAt.IsZero() {
		d.CreatedAt = time.Now().UTC()
	}
	evJSON, err := json.Marshal(d.EvidenceIDs)
	if err != nil {
		return err
	}
	exp := ""
	if !d.ExpiresAt.IsZero() {
		exp = utc(d.ExpiresAt)
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO behavior_decisions (
			decision_id, scope_id, snapshot_seq, action, evidence_ids,
			confidence, expected_value, title, message, project, goal, question,
			reason, budget_tokens, expires_at, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(decision_id) DO NOTHING`,
		d.DecisionID, d.ScopeID, d.SnapshotSeq, d.Action, string(evJSON),
		d.Confidence, d.ExpectedValue, d.Title, d.Message, d.Project, d.Goal, d.Question,
		d.Reason, d.BudgetTokens, exp, utc(d.CreatedAt))
	return err
}

// DecisionsForScope returns recent persisted ActionDecisions for audit.
func (s *Store) DecisionsForScope(ctx context.Context, scopeID string, limit int) ([]ActionDecision, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT decision_id, scope_id, snapshot_seq, action, evidence_ids,
			confidence, expected_value, title, message, project, goal, question,
			reason, budget_tokens, expires_at, created_at
		FROM behavior_decisions
		WHERE scope_id = ?
		ORDER BY created_at DESC, decision_id DESC
		LIMIT ?`, scopeID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ActionDecision
	for rows.Next() {
		var d ActionDecision
		var evJSON, expRaw, createdRaw string
		if err := rows.Scan(
			&d.DecisionID, &d.ScopeID, &d.SnapshotSeq, &d.Action, &evJSON,
			&d.Confidence, &d.ExpectedValue, &d.Title, &d.Message, &d.Project, &d.Goal, &d.Question,
			&d.Reason, &d.BudgetTokens, &expRaw, &createdRaw,
		); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(evJSON), &d.EvidenceIDs)
		if expRaw != "" {
			if t, perr := time.Parse(time.RFC3339Nano, expRaw); perr == nil {
				d.ExpiresAt = t.UTC()
			}
		}
		if t, perr := time.Parse(time.RFC3339Nano, createdRaw); perr == nil {
			d.CreatedAt = t.UTC()
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// StageDirectMessageRecommendation creates a Recommendation directly from a
// direct_message ActionDecision, reusing the unified Recommendation + Gate +
// Claim/ACK + Out-of-App Delivery pipeline without spawning a TaskQueue job.
func (s *Store) StageDirectMessageRecommendation(ctx context.Context, scopeID string, snapshotSeq uint64, d ActionDecision, now time.Time) (Recommendation, bool, error) {
	if s == nil || s.db == nil {
		return Recommendation{}, false, errors.New("behavior: store is required")
	}
	if strings.TrimSpace(d.Message) == "" {
		return Recommendation{}, false, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var source, deviceID string
	var grantGen uint64
	err := s.db.QueryRowContext(ctx, `
		SELECT source, device_id, grant_generation
		FROM intent_snapshots WHERE scope_id = ? AND seq = ?`,
		scopeID, snapshotSeq).Scan(&source, &deviceID, &grantGen)
	if errors.Is(err, sql.ErrNoRows) {
		return Recommendation{}, false, nil
	}
	if err != nil {
		return Recommendation{}, false, err
	}
	title := strings.TrimSpace(d.Title)
	if title == "" {
		title = "主动提醒"
	}
	safeTitle, okTitle := SanitizeAndRedactSummary(title, 120)
	if !okTitle || strings.TrimSpace(safeTitle) == "" {
		safeTitle = "主动提醒"
	}
	safeMsg, okMsg := SanitizeAndRedactSummary(d.Message, 400)
	if !okMsg || strings.TrimSpace(safeMsg) == "" {
		return Recommendation{}, false, nil
	}
	rec := Recommendation{
		RecommendationID:   "rec-dm-" + d.DecisionID,
		ScopeID:            scopeID,
		TaskID:             "dm-" + d.DecisionID,
		SessionID:          fmt.Sprintf("proactive-dm-%d", snapshotSeq),
		ResultRef:          "decision:" + d.DecisionID,
		SafeTitle:          safeTitle,
		SafeSummary:        safeMsg,
		EvaluatedIntentSeq: snapshotSeq,
		PolicyVersion:      "behavior-v2",
		GrantSource:        source,
		GrantDeviceID:      deviceID,
		GrantGeneration:    grantGen,
		CreatedAt:          utc(now),
	}
	staged, err := s.StageRecommendation(ctx, rec, now)
	if err != nil {
		return Recommendation{}, false, err
	}
	return staged, true, nil
}
