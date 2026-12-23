package behavior

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

// Ingress is the authenticated event entry. Desktop posts focus events here.
// The runtime grant row is the only generation authority. A body without
// grant_generation is stored as generation 0 and is rejected.
type Ingress struct {
	Collector      *Collector
	Store          *Store
	ScopeID        string
	Token          string
	StatusProvider func() FocusProviderStatus
}

func (n *Ingress) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if n == nil || n.Collector == nil || n.Store == nil {
		http.Error(w, "behavior ingress is not configured", http.StatusServiceUnavailable)
		return
	}
	if !n.allow(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.URL.Path {
	case "/behavior/grant":
		n.grant(w, r)
	case "/behavior/grant/status":
		n.grantStatus(w, r)
	case "/behavior/status":
		n.queueStatus(w, r)
	case "/behavior/events":
		n.event(w, r)
	default:
		http.NotFound(w, r)
	}
}

// Token is the runtime API key. An empty token refuses every request, so a
// focus callback cannot authorize itself on an unconfigured ingress.
func (n *Ingress) allow(r *http.Request) bool {
	token := strings.TrimSpace(n.Token)
	if token == "" || r == nil {
		return false
	}
	got := strings.TrimSpace(r.Header.Get("Authorization"))
	got = strings.TrimPrefix(got, "Bearer ")
	return got == token
}

func (n *Ingress) grant(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Source   string `json:"source"`
		DeviceID string `json:"device_id"`
		Confirm  bool   `json:"confirm"`
		Revoke   bool   `json:"revoke"`
		Pause    bool   `json:"pause"`
		Resume   bool   `json:"resume"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	actions := 0
	if body.Revoke {
		actions++
	}
	if body.Pause {
		actions++
	}
	if body.Resume {
		actions++
	}
	if actions > 1 {
		http.Error(w, "conflicting grant actions", http.StatusBadRequest)
		return
	}
	kind := SourceKind(strings.TrimSpace(body.Source))
	if kind == "" {
		kind = SourceOwnFocus
	}
	if !IsSupportedSource(kind) {
		writeJSON(w, map[string]any{"generation": 0, "authorized": false, "reason": "unavailable"})
		return
	}
	if body.Pause {
		generation, ok, err := n.Collector.PauseDevice(r.Context(), n.ScopeID, kind, body.DeviceID, time.Now().UTC())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !ok {
			writeJSON(w, map[string]any{"generation": generation, "authorized": false, "paused": false, "reason": "not authorized"})
			return
		}
		writeJSON(w, map[string]any{"generation": generation, "authorized": false, "paused": true})
		return
	}
	if body.Resume {
		generation, ok, err := n.Collector.ResumeDevice(r.Context(), n.ScopeID, kind, body.DeviceID, time.Now().UTC())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !ok {
			writeJSON(w, map[string]any{"generation": generation, "authorized": false, "paused": false, "reason": "not authorized"})
			return
		}
		writeJSON(w, map[string]any{"generation": generation, "authorized": true, "paused": false})
		return
	}
	if body.Revoke {
		if !body.Confirm {
			writeJSON(w, map[string]any{"generation": 0, "authorized": false, "reason": "confirm is required"})
			return
		}
		generation, err := n.Collector.RevokeDevice(r.Context(), n.ScopeID, kind, body.DeviceID, time.Now().UTC())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, map[string]any{"generation": generation, "authorized": false, "revoked": true})
		return
	}
	if !body.Confirm {
		writeJSON(w, map[string]any{"generation": 0, "authorized": false, "reason": "confirm is required"})
		return
	}
	generation, err := n.Collector.AuthorizeDevice(r.Context(), n.ScopeID, kind, body.DeviceID, time.Now().UTC())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{"generation": generation, "authorized": true, "paused": false})
}

func (n *Ingress) grantStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		http.Error(w, "method", http.StatusMethodNotAllowed)
		return
	}
	deviceID := r.URL.Query().Get("device_id")
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	if (deviceID == "" || source == "") && r.Body != nil {
		var body struct {
			DeviceID string `json:"device_id"`
			Source   string `json:"source"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if deviceID == "" {
			deviceID = body.DeviceID
		}
		if source == "" {
			source = strings.TrimSpace(body.Source)
		}
	}
	if source == "all" {
		sources := map[string]any{}
		for _, k := range []SourceKind{SourceOwnFocus, SourceForegroundApp, SourceWindowTitle} {
			gen, auth, paused, err := n.Store.DeviceGrantState(r.Context(), n.ScopeID, string(k), deviceID)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			sources[string(k)] = map[string]any{
				"generation": gen, "authorized": auth, "paused": paused,
			}
		}
		payload := map[string]any{"device_id": deviceID, "sources": sources}
		if n.StatusProvider != nil {
			payload["platform"] = n.StatusProvider()
		}
		writeJSON(w, payload)
		return
	}
	if source == "" {
		source = string(SourceOwnFocus)
	}
	generation, authorized, paused, err := n.Store.DeviceGrantState(r.Context(), n.ScopeID, source, deviceID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{
		"source": source, "generation": generation, "authorized": authorized, "paused": paused,
	})
}

func (n *Ingress) queueStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method", http.StatusMethodNotAllowed)
		return
	}
	stats, err := n.Store.OpenStats(r.Context(), n.ScopeID, time.Now().UTC())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{
		"open_events":                   stats.Count,
		"oldest_open_event_age_seconds": int64(stats.OldestAge.Seconds()),
	})
}

func (n *Ingress) event(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		EventID         string `json:"event_id"`
		DeviceID        string `json:"device_id"`
		Source          string `json:"source"`
		AppID           string `json:"app_id"`
		Window          string `json:"window"`
		Summary         string `json:"summary"`
		ActivityState   string `json:"activity_state"`
		StartedAt       string `json:"started_at"`
		EndedAt         string `json:"ended_at"`
		DurationSec     int64  `json:"duration_sec"`
		GrantGeneration uint64 `json:"grant_generation"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if body.GrantGeneration == 0 {
		writeJSON(w, map[string]any{"accepted": false, "reason": "grant_generation is required"})
		return
	}
	src := SourceKind(strings.TrimSpace(body.Source))
	if src == SourceOwnFocus && (strings.TrimSpace(body.AppID) != "" || strings.TrimSpace(body.Window) != "") && !isOwnWindow(body.AppID, body.Window) {
		writeJSON(w, map[string]any{"accepted": false, "inserted": false, "reason": "own_focus_scope_violation"})
		return
	}
	now := time.Now().UTC()
	observedAt := now
	var startedAt, endedAt time.Time
	if s := strings.TrimSpace(body.StartedAt); s != "" {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			startedAt = t.UTC()
			observedAt = startedAt
		}
	}
	if s := strings.TrimSpace(body.EndedAt); s != "" {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			endedAt = t.UTC()
		}
	}
	inserted, err := n.Collector.Record(r.Context(), Observation{
		EventID: body.EventID, DeviceID: body.DeviceID, Source: src,
		AppID: body.AppID, Window: body.Window, Summary: body.Summary, ScopeID: n.ScopeID,
		ActivityState: body.ActivityState, StartedAt: startedAt, EndedAt: endedAt, DurationSec: body.DurationSec,
		GrantGeneration: body.GrantGeneration, ObservedAt: observedAt,
	}, now)
	var dropped DropError
	if errors.As(err, &dropped) {
		writeJSON(w, map[string]any{"accepted": false, "inserted": false, "reason": string(dropped.Reason)})
		return
	}
	if err != nil {
		writeJSON(w, map[string]any{"accepted": false, "inserted": false, "reason": err.Error()})
		return
	}
	if inserted {
		writeJSON(w, map[string]any{"accepted": true, "inserted": true})
		return
	}
	var rows int
	qerr := n.Store.db.QueryRowContext(r.Context(), `SELECT COUNT(*) FROM behavior_events WHERE scope_id = ? AND event_id = ?`, n.ScopeID, body.EventID).Scan(&rows)
	if qerr == nil && rows == 1 {
		writeJSON(w, map[string]any{"accepted": true, "inserted": false, "duplicate": true})
		return
	}
	writeJSON(w, map[string]any{"accepted": false, "inserted": false, "reason": "unauthorized_source"})
}

func writeJSON(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(payload)
}

// ListenAndServe runs the ingress until ctx is cancelled.
func (n *Ingress) ListenAndServe(ctx context.Context, addr string) error {
	server := &http.Server{Addr: addr, Handler: n}
	errCh := make(chan error, 1)
	go func() { errCh <- server.ListenAndServe() }()
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
