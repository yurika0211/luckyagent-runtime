package credentials

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
	"time"
)

var ErrNetEaseMailArguments = errors.New("invalid NetEase mail arguments")
var ErrNetEaseMailUnavailable = errors.New("NetEase mail service unavailable")
var ErrNetEaseMailMailboxChanged = errors.New("NetEase mailbox changed; search again")
var ErrNetEaseMailMessageMissing = errors.New("NetEase message unavailable")

type mailIdentity struct {
	Account    string `json:"account"`
	ClientCode string `json:"client_code"`
}

var mailAccount = regexp.MustCompile("^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@(163\\.com|126\\.com|yeah\\.net)$")
var mailCode = regexp.MustCompile("^[A-Za-z0-9]{16}$")

func (c *mailIdentity) valid() bool {
	return c != nil && len(c.Account) <= 254 && mailAccount.MatchString(strings.ToLower(c.Account)) && mailCode.MatchString(c.ClientCode)
}
func (c *mailIdentity) provider() (string, string) {
	domain := strings.Split(strings.ToLower(c.Account), "@")[1]
	// Domains were validated against a fixed set; no caller-supplied host.
	return domain, "imap." + domain
}
func neteaseMailRecipe() Recipe {
	// Internal profile sentinel; never a network destination and never HTTP-compatible.
	return Recipe{Alias: NetEaseMailPlugin, Service: NetEaseMailPlugin, Purpose: neteaseMailPurpose, Scope: NetEaseMailScope,
		Host: "netease-mail.invalid", Path: "/inbox", Method: "IMAP", Auth: neteaseMailAuth}
}

// ImportNetEaseMail accepts the user's hidden JSON input only. No replacement,
// no raw legacy representation, and no username/client code in public profile.
func (s *Store) ImportNetEaseMail(ctx context.Context, id string, input []byte) error {
	id, err := ValidateID(id)
	var c mailIdentity
	dec := json.NewDecoder(bytes.NewReader(input))
	dec.DisallowUnknownFields()
	if err != nil || len(input) > 2048 || dec.Decode(&c) != nil || dec.Decode(new(any)) != io.EOF || !c.valid() ||
		strings.Contains(id, c.ClientCode) || strings.Contains(id, c.Account) {
		return ErrProfile
	}
	e := envelope{Recipe: neteaseMailRecipe(), Mail: &c, State: "active"}
	if !e.valid(id) {
		return ErrProfile
	}
	ctx = context.WithValue(ensureContext(ctx), createOnly{}, true)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ErrRestricted
	}
	defer tx.Rollback()
	if s.save(ctx, tx, id, e, "import") != nil || tx.Commit() != nil {
		return ErrRestricted
	}
	return nil
}

type mailAdapter interface {
	Execute(context.Context, string, mailArgs, *mailIdentity, func() bool) (any, error)
}

// NetEaseMail is the fixed native host adapter. Permission must already be
// pinned by the authenticated dispatch; no generic secret accessor is exposed.
func (s *Store) NetEaseMail(ctx context.Context, grant PluginGrant, operation string, args map[string]any, verify func() bool) (json.RawMessage, error) {
	return s.neteaseMail(ctx, grant, operation, args, verify, nativeMailAdapter{})
}
func (s *Store) neteaseMail(parent context.Context, grant PluginGrant, operation string, args map[string]any, verify func() bool, adapter mailAdapter) (json.RawMessage, error) {
	if parent == nil {
		return nil, ErrRestricted
	}
	permit, ok := parent.Value(approvalKey{}).(approvedAction)
	if !ok || permit.action.Plugin == nil || *permit.action.Plugin != grant || !grant.IsNetEaseMail() ||
		grant.revision == "" || permit.action.Operation != operation || !sameMapArguments(permit.action.Parameters, args) || verify == nil || adapter == nil {
		return nil, ErrRestricted
	}
	parsed, err := parseMailArgs(operation, permit.action.Parameters)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	if !verify() || ctx.Err() != nil {
		return nil, ErrRestricted
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, ErrRestricted
	}
	defer tx.Rollback()
	id, _, recipe, err := s.binding(ctx, tx, grant)
	if err != nil || recipe != neteaseMailRecipe() || s.checkApproval(ctx, tx, id) != nil || !verify() {
		return nil, ErrRestricted
	}
	e, err := s.loadManaged(ctx, tx, id)
	if err != nil || e.State != "active" || e.Recipe != recipe || !e.Mail.valid() || ctx.Err() != nil {
		return nil, ErrRestricted
	}
	// Linearize initial authorization with revocation. Recheck each command
	// before send, and recheck after provider completion before publishing data.
	if audit(ctx, tx, id, "plugin_netease_mail") != nil || tx.Commit() != nil {
		return nil, ErrRestricted
	}
	stillAuthorized := func() bool {
		if ctx.Err() != nil || !verify() {
			return false
		}
		t, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return false
		}
		defer t.Rollback()
		current, _, r, err := s.binding(ctx, t, grant)
		return err == nil && current == id && r == recipe && s.checkApproval(ctx, t, id) == nil && ctx.Err() == nil && verify()
	}
	if !stillAuthorized() {
		return nil, ErrRestricted
	}
	out, err := adapter.Execute(ctx, operation, parsed, e.Mail, stillAuthorized)
	if err != nil {
		switch err {
		case ErrRestricted, ErrNetEaseMailMailboxChanged, ErrNetEaseMailMessageMissing:
			return nil, err
		}
		return nil, ErrNetEaseMailUnavailable
	}
	if !stillAuthorized() {
		return nil, ErrRestricted
	}
	// The native adapter redacts each string before truncating it. Defense in
	// depth: fail closed if a reflected exact secret somehow reaches the result.
	raw, err := json.Marshal(out)
	if err != nil || len(raw) > 128*1024 {
		return nil, ErrNetEaseMailUnavailable
	}
	for _, v := range mailSecretForms(e.Mail.ClientCode) {
		if bytes.Contains(raw, []byte(v)) {
			return nil, ErrNetEaseMailUnavailable
		}
	}
	return raw, nil
}
