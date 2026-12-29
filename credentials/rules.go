package credentials

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"maps"
	"time"
)

// Action is assembled only by trusted execution code. Parameters are hashed
// before storage. Session is an in-memory incarnation, never a chat identifier.
type Action struct {
	generation                                                         string
	Principal, Session, Operation, Credential, Scope, Caller, Template string
	Parameters                                                         map[string]any
	Plugin                                                             *PluginGrant
}
type Rule struct {
	ID         string `json:"id"`
	Credential string `json:"credential_id"`
	Operation  string `json:"operation"`
	Caller     string `json:"caller"`
	Scope      string `json:"scope"`
	Until      int64  `json:"expires_at"`
}

func (s *Store) action(ctx context.Context, tx *sql.Tx, a Action) (string, string, string, error) {
	if a.Principal == "" || a.Session == "" || a.Caller == "" || a.Operation == "" || a.Scope == "" {
		return "", "", "", ErrRestricted
	}
	rev := ""
	if a.Plugin != nil {
		if a.Plugin.owner != ruleOwner(a.Principal) || !a.Plugin.Trusted || a.Plugin.revision == "" || a.Plugin.Scope != a.Scope {
			return "", "", "", ErrRestricted
		}
		if a.Plugin.IsGoogleOAuth() {
			if GoogleArguments(*a.Plugin, a.Operation, a.Parameters) != nil {
				return "", "", "", ErrRestricted
			}
		} else if a.Plugin.IsTencentMap() {
			if TencentMapArguments(a.Operation, a.Parameters) != nil {
				return "", "", "", ErrRestricted
			}
		} else if a.Plugin.IsNetEaseMail() {
			if NetEaseMailArguments(a.Operation, a.Parameters) != nil {
				return "", "", "", ErrRestricted
			}
		} else if a.Operation != a.Plugin.Permission || len(a.Parameters) != 1 || a.Parameters["scope"] != a.Scope {
			return "", "", "", ErrRestricted
		}
		id, r, _, err := s.binding(ctx, tx, *a.Plugin)
		if err != nil {
			return "", "", "", ErrRestricted
		}
		if a.Credential != "" && a.Credential != id {
			return "", "", "", ErrRestricted
		}
		a.Credential = id
		rev = r
	}
	var stamp string
	if tx.QueryRowContext(ctx, `SELECT updated_at FROM credentials c WHERE id=? AND scope=? AND (c.kind<>'managed_mail' OR ?) AND (aad_version=1 OR EXISTS (SELECT 1 FROM credential_recipes r WHERE r.id=c.id AND r.state IN ('active','backoff')))`, a.Credential, a.Scope, a.Plugin != nil && a.Plugin.IsNetEaseMail()).Scan(&stamp) != nil {
		return "", "", "", ErrRestricted
	}
	if a.generation != "" && a.generation != stamp {
		return "", "", "", ErrRestricted
	}
	session := a.Session
	a.Session = ""
	b, err := json.Marshal([]any{a, rev, stamp})
	if err != nil {
		return "", "", "", ErrRestricted
	}
	digest := sha256.Sum256(b)
	return hex.EncodeToString(digest[:]), session, a.Credential, nil
}

// RuleDecision only skips a prompt for an exact match. All tool checks remain.
func (s *Store) RuleDecision(ctx context.Context, a Action) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	hash, session, id, err := s.action(ctx, tx, a)
	if err != nil {
		return false, err
	}
	var found bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM credential_rules WHERE fingerprint=? AND (session='' OR (session=? AND expires>unixepoch())))`, hash, session).Scan(&found)
	if err != nil || !found {
		return false, err
	}
	if err = audit(ctx, tx, id, "rule_used"); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
func (s *Store) Remember(ctx context.Context, a Action, decision string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	hash, session, id, err := s.action(ctx, tx, a)
	if err != nil {
		return err
	}
	var until int64
	switch decision {
	case "allow_session":
		until = time.Now().Add(time.Hour).Unix()
	case "allow_always":
		session = ""
	default:
		return ErrRestricted
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO credential_rules(rule_id,id,fingerprint,session,expires,operation,caller,scope) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(fingerprint,session) DO UPDATE SET expires=excluded.expires`, rand.Text(), id, hash, session, until, a.Operation, a.Caller, a.Scope); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO credential_rule_owners(rule_id,owner)
 SELECT rule_id,? FROM credential_rules WHERE fingerprint=? AND session=?
 ON CONFLICT(rule_id) DO UPDATE SET owner=excluded.owner`, ruleOwner(a.Principal), hash, session); err != nil {
		return ErrRestricted
	}
	if err = audit(ctx, tx, id, decision); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) Rules(ctx context.Context) ([]Rule, error) {
	return s.rules(ctx, "")
}
func ruleOwner(p string) string {
	value := sha256.Sum256([]byte("credential-rule-owner/" + p))
	return hex.EncodeToString(value[:])
}

// RulesFor is the remote management view. Only the trusted local operator
// can inspect and revoke across owners through Rules and RevokeRule.
func (s *Store) RulesFor(ctx context.Context, principal string) ([]Rule, error) {
	if principal == "" {
		return nil, ErrRestricted
	}
	return s.rules(ctx, ruleOwner(principal))
}
func (s *Store) rules(ctx context.Context, owner string) ([]Rule, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT rule_id,id,operation,caller,scope,expires FROM credential_rules LEFT JOIN credential_rule_owners USING(rule_id) WHERE (expires=0 OR expires>unixepoch()) AND (?='' OR owner=?) ORDER BY rule_id`, owner, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	rules := []Rule{}
	for rows.Next() {
		var r Rule
		if err = rows.Scan(&r.ID, &r.Credential, &r.Operation, &r.Caller, &r.Scope, &r.Until); err != nil {
			return nil, err
		}
		rules = append(rules, r)
	}
	return rules, rows.Err()
}
func (s *Store) RevokeRule(ctx context.Context, rule string) error {
	return s.revokeRule(ctx, rule, "")
}
func (s *Store) RevokeRuleFor(ctx context.Context, rule, principal string) error {
	if principal == "" {
		return ErrRestricted
	}
	return s.revokeRule(ctx, rule, ruleOwner(principal))
}
func (s *Store) revokeRule(ctx context.Context, rule, owner string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id string
	if tx.QueryRowContext(ctx, "DELETE FROM credential_rules WHERE rule_id=? AND (?='' OR rule_id IN (SELECT rule_id FROM credential_rule_owners WHERE owner=?)) RETURNING id", rule, owner, owner).Scan(&id) != nil {
		return ErrRestricted
	}
	if err = audit(ctx, tx, id, "rule_revoked"); err != nil {
		return err
	}
	return tx.Commit()
}

// PinAction binds an outstanding approval to a specific credential version.
func (s *Store) PinAction(ctx context.Context, a Action) (Action, error) {
	if a.Plugin != nil {
		id, _, _, err := s.binding(ctx, s.db, *a.Plugin)
		if err != nil {
			return Action{}, ErrRestricted
		}
		a.Credential = id
	}
	if err := s.db.QueryRowContext(ctx, "SELECT updated_at FROM credentials WHERE id=? AND scope=?", a.Credential, a.Scope).Scan(&a.generation); err != nil {
		return Action{}, ErrRestricted
	}
	return a, nil
}

// WithApprovedAction is called by the host after its gate and before dispatch.
// Recheck the exact credential generation, session and (for reused or newly
// saved rules) live rule in the same transaction that authorizes key use.
type approvalKey struct{}
type approvedAction struct {
	action Action
	saved  bool
	live   func() bool
}

func WithApprovedAction(ctx context.Context, action Action, saved bool, live func() bool) context.Context {
	if action.Plugin != nil && action.Plugin.IsGoogleOAuth() {
		// The Google argument schema is flat. Freeze it even when the caller
		// reuses its dispatch map for the one-shot approval.
		grant := *action.Plugin
		action.Plugin = &grant
		action.Parameters = maps.Clone(action.Parameters)
	}
	return context.WithValue(ctx, approvalKey{}, approvedAction{action, saved, live})
}
func (s *Store) checkApproval(ctx context.Context, tx *sql.Tx, id string) error {
	p, ok := ctx.Value(approvalKey{}).(approvedAction)
	if !ok {
		return nil
	} // host-managed uses outside the interactive agent
	if p.live == nil || !p.live() || ctx.Err() != nil {
		return ErrRestricted
	}
	hash, session, ref, err := s.action(ctx, tx, p.action)
	if err != nil || id != ref {
		return ErrRestricted
	}
	if p.saved {
		var found bool
		if tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM credential_rules WHERE fingerprint=? AND (session='' OR (session=? AND expires>unixepoch())))", hash, session).Scan(&found) != nil || !found {
			return ErrRestricted
		}
	}
	return nil
}
