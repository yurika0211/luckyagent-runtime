package credentials

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrGoogleUnavailable = errors.New("Google 服务暂不可用")
	ErrGoogleArguments   = errors.New("Google 只读操作或参数无效")
	googleMessageID      = regexp.MustCompile(`^[a-fA-F0-9]{1,64}$`)
	googleEventID        = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,256}$`)
)

const googleEventFields = "id,summary,status,start,end"

// GoogleArguments is shared by pre-approval validation and actual dispatch.
func GoogleArguments(g PluginGrant, op string, args map[string]any) error {
	_, err := googleRoute(g, op, args)
	return err
}

func googleRoute(g PluginGrant, op string, args map[string]any) (string, error) {
	if !g.IsGoogleOAuth() {
		return "", ErrGoogleArguments
	}
	r := googleRecipe(g.Name)
	a := mapArguments{values: args, query: url.Values{}}
	var keys []string
	switch {
	case g.Name == GoogleGmailPlugin && op == "google_gmail_messages":
		keys = []string{"q", "limit"}
		a.putInt("limit", "maxResults", 1, 50, 10)
		a.set("q", a.text("q", 512, false))
		a.query.Set("fields", "messages(id,threadId),resultSizeEstimate")
	case g.Name == GoogleGmailPlugin && op == "google_gmail_message":
		keys = []string{"id"}
		id := a.text("id", 64, true)
		if !googleMessageID.MatchString(id) {
			return "", ErrGoogleArguments
		}
		r.Path += "/" + id
		a.query.Set("format", "metadata")
		a.query["metadataHeaders"] = []string{"Subject", "From", "Date"}
		a.query.Set("fields", "id,threadId,payload(headers(name,value))")
	case g.Name == GoogleCalendarPlugin && op == "google_calendar_events":
		keys = []string{"timeMin", "timeMax", "limit"}
		start, err := time.Parse(time.RFC3339, a.text("timeMin", 40, true))
		end, errEnd := time.Parse(time.RFC3339, a.text("timeMax", 40, true))
		if err != nil || errEnd != nil || !start.Before(end) || end.Sub(start) > 31*24*time.Hour || start.Nanosecond() != 0 || end.Nanosecond() != 0 {
			return "", ErrGoogleArguments
		}
		a.putInt("limit", "maxResults", 1, 50, 10)
		a.query.Set("timeMin", start.UTC().Format(time.RFC3339))
		a.query.Set("timeMax", end.UTC().Format(time.RFC3339))
		a.query.Set("singleEvents", "true")
		a.query.Set("orderBy", "startTime")
		a.query.Set("fields", "items("+googleEventFields+")")
	case g.Name == GoogleCalendarPlugin && op == "google_calendar_event":
		keys = []string{"id"}
		id := a.text("id", 256, true)
		if !googleEventID.MatchString(id) {
			return "", ErrGoogleArguments
		}
		r.Path += "/" + id
		a.query.Set("fields", googleEventFields)
	default:
		return "", ErrGoogleArguments
	}
	if a.bad {
		return "", ErrGoogleArguments
	}
	for k, v := range args {
		if s, ok := v.(string); ok && (!utf8.ValidString(s) || strings.TrimSpace(s) != s) {
			return "", ErrGoogleArguments
		}
		if !slices.Contains(keys, k) {
			return "", ErrGoogleArguments
		}
	}
	endpoint := url.URL{Scheme: "https", Host: r.Host, Path: r.Path, RawQuery: a.query.Encode()}
	return endpoint.String(), nil
}

// GoogleRead performs one approved operation through an immutable Google
// route. Only projected data can leave this package.
func (s *Store) GoogleRead(ctx context.Context, g PluginGrant, op string, args map[string]any, verify func() bool) (json.RawMessage, error) {
	return s.googleRead(ctx, g, op, args, verify, restrictedTransport())
}
func (s *Store) googleRead(parent context.Context, g PluginGrant, op string, args map[string]any, verify func() bool, tr http.RoundTripper) (json.RawMessage, error) {
	permit, ok := parent.Value(approvalKey{}).(approvedAction)
	a := permit.action
	if !ok || a.Plugin == nil || *a.Plugin != g || g.revision == "" || a.generation == "" || a.Operation != op || !sameMapArguments(a.Parameters, args) || verify == nil || tr == nil {
		return nil, ErrRestricted
	}
	endpoint, err := googleRoute(g, op, a.Parameters)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	if ctx.Err() != nil || !verify() {
		return nil, ErrRestricted
	}
	dispatch, err := s.authorizeGoogle(ctx, g, a.Credential, verify, tr)
	if err != nil {
		return nil, err
	}
	if ctx.Err() != nil || !permit.live() || !verify() {
		return nil, ErrRestricted
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, ErrRestricted
	}
	req.Header.Set("Authorization", "Bearer "+dispatch.access)
	client := http.Client{Transport: tr, CheckRedirect: noRedirect}
	resp, err := client.Do(req)
	if err != nil {
		return nil, ErrGoogleUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		// No automatic retry: a new action must approve the next refresh.
		s.invalidateGoogle(ctx, g, a.Credential, dispatch.stamp)
		return nil, ErrGoogleUnavailable
	}
	if resp.StatusCode != http.StatusOK {
		return nil, ErrGoogleUnavailable
	}
	const maxBytes = 256 << 10
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	defer zero(body)
	if err != nil || len(body) > maxBytes {
		return nil, ErrGoogleUnavailable
	}
	result, err := googleResponse(op, resp.Header.Get("Content-Type"), body, dispatch.guards...)
	if err != nil {
		return nil, err
	}
	if !googleResultMatches(req, op, result) {
		return nil, ErrGoogleUnavailable
	}
	stamp := dispatch.stamp
	// An authorized rotation invalidates every saved rule. Only this dispatch
	// can finish at its own new generation, never a later rebind or rotation.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, ErrRestricted
	}
	defer tx.Rollback()
	id, _, _, err := s.binding(ctx, tx, g)
	if err != nil || id != a.Credential || googleStamp(ctx, tx, id) != stamp || (stamp == a.generation && s.checkApproval(ctx, tx, id) != nil) || !permit.live() || !verify() || ctx.Err() != nil {
		return nil, ErrRestricted
	}
	return result, nil
}

func googleStamp(ctx context.Context, tx *sql.Tx, id string) string {
	var stamp string
	if tx.QueryRowContext(ctx, "SELECT updated_at FROM credentials WHERE id=?", id).Scan(&stamp) != nil {
		return ""
	}
	return stamp
}

func (s *Store) authorizeGoogle(ctx context.Context, g PluginGrant, id string, verify func() bool, tr http.RoundTripper) (googleDispatch, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return googleDispatch{}, ErrRestricted
	}
	defer tx.Rollback()
	actual, _, r, err := s.binding(ctx, tx, g)
	if err != nil || actual != id || r != googleRecipe(g.Name) || s.checkApproval(ctx, tx, id) != nil || !verify() {
		return googleDispatch{}, ErrRestricted
	}
	e, err := s.loadManaged(ctx, tx, id)
	if err != nil || e.Recipe != r || (e.State != "active" && e.State != "backoff") {
		return googleDispatch{}, ErrRestricted
	}
	if e.State == "backoff" && time.Now().Before(e.Retry) {
		return googleDispatch{}, ErrRetry
	}
	token := e.OAuth
	before := *token
	if !time.Now().Add(30 * time.Second).Before(token.Expires) {
		// Serialize refresh and rotated refresh-token persistence with revocation.
		// Request no additional scopes. exchange validates any returned scope set.
		next := *token
		refreshErr := next.exchange(ctx, tr, url.Values{
			"grant_type": {"refresh_token"}, "client_id": {token.ClientID}, "client_secret": {e.Value}, "refresh_token": {token.Refresh},
		})
		if refreshErr == nil {
			e.OAuth = &next
			if !e.valid(id) || !time.Now().Before(next.Expires) {
				e.OAuth = token
				refreshErr = ErrReauthorize
			}
		}
		if s.checkApproval(ctx, tx, id) != nil || !verify() {
			return googleDispatch{}, ErrRestricted
		}
		event := "rotated"
		switch refreshErr {
		case nil:
			e.State = "active"
			e.Failures = 0
			e.Retry = time.Time{}
		case ErrReauthorize:
			e.State = "reauthorize"
			event = e.State
		case ErrRevoked:
			e.State = "revoked"
			event = e.State
		default:
			e.State = "backoff"
			event = e.State
			e.Failures = min(8, e.Failures+1)
			e.Retry = time.Now().Add(time.Second << e.Failures)
		}
		if s.save(ctx, tx, id, e, event) != nil {
			return googleDispatch{}, ErrRestricted
		}
		if refreshErr != nil {
			if tx.Commit() != nil {
				return googleDispatch{}, ErrRestricted
			}
			return googleDispatch{}, refreshErr
		}
	}
	stamp := googleStamp(ctx, tx, id)
	if stamp == "" || audit(ctx, tx, id, "plugin_google_read") != nil || tx.Commit() != nil {
		return googleDispatch{}, ErrRestricted
	}
	return googleDispatch{e.OAuth.Access, stamp, []string{e.Value, e.OAuth.ClientID, e.OAuth.Refresh, e.OAuth.Access, before.Access, before.Refresh}}, nil
}

type googleDispatch struct {
	access, stamp string
	guards        []string
}

// Drop only the rejected access token, never overwrite a newer rotation,
// rebind or revocation. Even if storage fails, no second request is made.
func (s *Store) invalidateGoogle(ctx context.Context, g PluginGrant, id, stamp string) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer tx.Rollback()
	actual, _, r, err := s.binding(ctx, tx, g)
	if err != nil || id != actual || r != googleRecipe(g.Name) || googleStamp(ctx, tx, id) != stamp {
		return
	}
	e, err := s.loadManaged(ctx, tx, id)
	if err != nil || e.Recipe != r || e.State != "active" {
		return
	}
	e.OAuth.Access = ""
	e.OAuth.Expires = time.Time{}
	if s.save(ctx, tx, id, e, "access_rejected") == nil {
		_ = tx.Commit()
	}
}

func googleResultMatches(req *http.Request, op string, out json.RawMessage) bool {
	var result struct {
		ID              string
		Messages, Items []json.RawMessage
	}
	if json.Unmarshal(out, &result) != nil {
		return false
	}
	switch op {
	case "google_gmail_message", "google_calendar_event":
		return req.URL.Path[strings.LastIndexByte(req.URL.Path, '/')+1:] == result.ID
	default:
		limit, err := strconv.Atoi(req.URL.Query().Get("maxResults"))
		return err == nil && len(result.Messages)+len(result.Items) <= limit
	}
}
