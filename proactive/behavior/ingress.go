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
	Collector *Collector
	Store     *Store
	ScopeID   string
}

func (n *Ingress) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if n == nil || n.Collector == nil || n.Store == nil {
		http.Error(w, "behavior ingress is not configured", http.StatusServiceUnavailable)
		return
	}
	switch r.URL.Path {
	case "/behavior/grant":
		n.grant(w, r)
	case "/behavior/events":
		n.event(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (n *Ingress) grant(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Source   string `json:"source"`
		DeviceID string `json:"device_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	kind := SourceKind(strings.TrimSpace(body.Source))
	if kind == "" {
		kind = SourceOwnFocus
	}
	if kind != SourceOwnFocus {
		writeJSON(w, map[string]any{"generation": 0, "authorized": false, "reason": "unavailable"})
		return
	}
	generation, err := n.Collector.AuthorizeDevice(r.Context(), n.ScopeID, kind, body.DeviceID, time.Now().UTC())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{"generation": generation, "authorized": true})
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
		Summary         string `json:"summary"`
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
	inserted, err := n.Collector.Record(r.Context(), Observation{
		EventID: body.EventID, DeviceID: body.DeviceID, Source: SourceKind(body.Source),
		AppID: body.AppID, Summary: body.Summary, ScopeID: n.ScopeID,
		GrantGeneration: body.GrantGeneration, ObservedAt: time.Now().UTC(),
	}, time.Now().UTC())
	if err != nil {
		writeJSON(w, map[string]any{"accepted": false, "reason": err.Error()})
		return
	}
	writeJSON(w, map[string]any{"accepted": inserted})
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
