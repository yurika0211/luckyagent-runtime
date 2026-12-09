package behavior

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestIngressFocusBecomesProposalWithoutManualSeal(t *testing.T) {
	store := openTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	collector := newCollector(t, store)
	llm := &recordingProvider{content: `{
		"project":"desktop","goal":"notice own focus","question":"which window was focused",
		"confidence":0.9,"evidence":["LuckyAgent window focused"],
		"acceptance_criteria":["proposal quotes the summary"]
	}`}
	model := &ProviderModel{Provider: llm, Store: store, IntentValid: time.Hour}
	size, tokens, conc := 1, 1000, 1
	ttl, valid, task := time.Hour, time.Hour, time.Hour
	controller, err := NewController(store, Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}, model, nil, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(time.Now().UTC())); err != nil {
		t.Fatal(err)
	}
	controller.SetIngress(&Ingress{Collector: collector, Store: store, ScopeID: "user-1", Token: "test-token"}, "127.0.0.1:0")
	if err := controller.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer controller.Stop()
	base := "http://" + controller.Addr()
	bare := postJSON(t, base+"/behavior/grant", "", `{"source":"own_focus","device_id":"desktop","confirm":true}`)
	if !bytes.Contains(bare, []byte("unauthorized")) && !bytes.Contains(bare, []byte("Unauthorized")) {
		t.Fatalf("missing token was accepted: %s", bare)
	}
	unconfirmed := postJSON(t, base+"/behavior/grant", "test-token", `{"source":"own_focus","device_id":"desktop"}`)
	if bytes.Contains(unconfirmed, []byte(`"authorized":true`)) || bytes.Contains(unconfirmed, []byte(`"authorized": true`)) {
		t.Fatalf("grant without confirm was created: %s", unconfirmed)
	}
	grantBody := postJSON(t, base+"/behavior/grant", "test-token", `{"source":"own_focus","device_id":"desktop","confirm":true}`)
	var grant struct {
		Generation uint64 `json:"generation"`
		Authorized bool   `json:"authorized"`
	}
	if err := json.Unmarshal(grantBody, &grant); err != nil || !grant.Authorized || grant.Generation == 0 {
		t.Fatalf("grant response %s err=%v", grantBody, err)
	}
	refused := postJSON(t, base+"/behavior/events", "test-token", `{"event_id":"missing","source":"own_focus","app_id":"lucky-agent","summary":"LuckyAgent window focused","grant_generation":0}`)
	if bytes.Contains(refused, []byte(`"accepted":true`)) || bytes.Contains(refused, []byte(`"accepted": true`)) {
		t.Fatalf("zero generation was accepted: %s", refused)
	}
	event := `{"event_id":"focus-http-1","device_id":"desktop","source":"own_focus","app_id":"lucky-agent","summary":"LuckyAgent window focused","grant_generation":` + itoa(grant.Generation) + `}`
	accepted := postJSON(t, base+"/behavior/events", "test-token", event)
	if !bytes.Contains(accepted, []byte(`"accepted":true`)) && !bytes.Contains(accepted, []byte(`"accepted": true`)) {
		t.Fatalf("event refused: %s", accepted)
	}
	deadline := time.Now().Add(3 * time.Second)
	var proposalID string
	for time.Now().Before(deadline) {
		_ = store.db.QueryRow(`SELECT proposal_id FROM behavior_proposals WHERE scope_id = 'user-1'`).Scan(&proposalID)
		if proposalID != "" && llm.calls == 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if proposalID == "" || llm.calls != 1 {
		t.Fatalf("loop did not finish the chain: proposal=%q calls=%d last=%v", proposalID, llm.calls, controller.LastError())
	}
	if _, err := collector.RevokeDevice(ctx, "user-1", SourceOwnFocus, "desktop", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	again := postJSON(t, base+"/behavior/events", "test-token", event)
	if bytes.Contains(again, []byte(`"inserted":true`)) || bytes.Contains(again, []byte(`"inserted": true`)) {
		t.Fatalf("revoked generation inserted a new event: %s", again)
	}
	fresh := postJSON(t, base+"/behavior/events", "test-token", `{"event_id":"focus-after-revoke","device_id":"desktop","source":"own_focus","app_id":"lucky-agent","summary":"LuckyAgent window focused","grant_generation":`+itoa(grant.Generation)+`}`)
	if bytes.Contains(fresh, []byte(`"accepted":true`)) || bytes.Contains(fresh, []byte(`"accepted": true`)) {
		t.Fatalf("new event after revoke was accepted: %s", fresh)
	}
	filtered := postJSON(t, base+"/behavior/events", "test-token", `{"event_id":"focus-secret","device_id":"desktop","source":"own_focus","app_id":"lucky-agent","summary":"api_key=abc","grant_generation":`+itoa(grant.Generation)+`}`)
	if !bytes.Contains(filtered, []byte("sensitive_text")) {
		t.Fatalf("filtered event was not named: %s", filtered)
	}
	if llm.calls != 1 {
		t.Fatalf("revoke started another model call: %d", llm.calls)
	}
}

func TestIngressPauseAndResumePersistAcrossRestart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "behavior.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	collector := newCollector(t, store)
	ingress := &Ingress{Collector: collector, Store: store, ScopeID: "user-1", Token: "tok"}
	srv := httptest.NewServer(ingress)
	defer srv.Close()

	// Pause before any grant must not invent an authorized grant.
	beforeGrant := postJSON(t, srv.URL+"/behavior/grant", "tok", `{"source":"own_focus","device_id":"desktop","pause":true}`)
	if !bytes.Contains(beforeGrant, []byte(`"reason":"not authorized"`)) {
		t.Fatalf("pause before grant = %s", beforeGrant)
	}

	// Conflicting grant actions return 400.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/behavior/grant", bytes.NewBufferString(`{"source":"own_focus","device_id":"desktop","pause":true,"resume":true}`))
	req.Header.Set("Authorization", "Bearer tok")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("conflicting actions status = %d, want 400", resp.StatusCode)
	}

	// Authorize -> generation 1.
	grantRaw := postJSON(t, srv.URL+"/behavior/grant", "tok", `{"source":"own_focus","device_id":"desktop","confirm":true}`)
	var grantResp struct {
		Generation uint64 `json:"generation"`
		Authorized bool   `json:"authorized"`
		Paused     bool   `json:"paused"`
		Revoked    bool   `json:"revoked"`
		Reason     string `json:"reason"`
	}
	if err := json.Unmarshal(grantRaw, &grantResp); err != nil || !grantResp.Authorized || grantResp.Paused || grantResp.Generation != 1 {
		t.Fatalf("authorize = %s err=%v", grantRaw, err)
	}

	// Pause -> keeps generation 1, sets authorized=false, paused=true.
	pauseRaw := postJSON(t, srv.URL+"/behavior/grant", "tok", `{"source":"own_focus","device_id":"desktop","pause":true}`)
	grantResp = struct {
		Generation uint64 `json:"generation"`
		Authorized bool   `json:"authorized"`
		Paused     bool   `json:"paused"`
		Revoked    bool   `json:"revoked"`
		Reason     string `json:"reason"`
	}{}
	if err := json.Unmarshal(pauseRaw, &grantResp); err != nil || grantResp.Authorized || !grantResp.Paused || grantResp.Generation != 1 {
		t.Fatalf("pause = %s err=%v", pauseRaw, err)
	}

	// Events while paused are rejected.
	pausedEv := postJSON(t, srv.URL+"/behavior/events", "tok", `{"event_id":"ev-paused","device_id":"desktop","source":"own_focus","app_id":"lucky-agent","summary":"focus","grant_generation":1}`)
	if bytes.Contains(pausedEv, []byte(`"accepted":true`)) {
		t.Fatalf("event accepted while paused: %s", pausedEv)
	}

	// Simulate restart: close and reopen SQLite.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	ingress.Store = reopened
	ingress.Collector = newCollector(t, reopened)

	statusRaw := postJSON(t, srv.URL+"/behavior/grant/status", "tok", `{"device_id":"desktop"}`)
	grantResp = struct {
		Generation uint64 `json:"generation"`
		Authorized bool   `json:"authorized"`
		Paused     bool   `json:"paused"`
		Revoked    bool   `json:"revoked"`
		Reason     string `json:"reason"`
	}{}
	if err := json.Unmarshal(statusRaw, &grantResp); err != nil || grantResp.Generation != 1 || grantResp.Authorized || !grantResp.Paused {
		t.Fatalf("status after restart = %s err=%v", statusRaw, err)
	}

	// Resume -> keeps generation 1, restores authorized=true, paused=false.
	resumeRaw := postJSON(t, srv.URL+"/behavior/grant", "tok", `{"source":"own_focus","device_id":"desktop","resume":true}`)
	grantResp = struct {
		Generation uint64 `json:"generation"`
		Authorized bool   `json:"authorized"`
		Paused     bool   `json:"paused"`
		Revoked    bool   `json:"revoked"`
		Reason     string `json:"reason"`
	}{}
	if err := json.Unmarshal(resumeRaw, &grantResp); err != nil || grantResp.Generation != 1 || !grantResp.Authorized || grantResp.Paused {
		t.Fatalf("resume = %s err=%v", resumeRaw, err)
	}

	// Event with generation 1 succeeds after resume.
	okEv := postJSON(t, srv.URL+"/behavior/events", "tok", `{"event_id":"ev-resumed","device_id":"desktop","source":"own_focus","app_id":"lucky-agent","summary":"focus","grant_generation":1}`)
	if !bytes.Contains(okEv, []byte(`"accepted":true`)) || !bytes.Contains(okEv, []byte(`"inserted":true`)) {
		t.Fatalf("event after resume = %s", okEv)
	}

	// Revoke -> resume must be refused afterwards.
	revokeRaw := postJSON(t, srv.URL+"/behavior/grant", "tok", `{"source":"own_focus","device_id":"desktop","revoke":true,"confirm":true}`)
	if !bytes.Contains(revokeRaw, []byte(`"revoked":true`)) {
		t.Fatalf("revoke = %s", revokeRaw)
	}
	resumeAfterRevoke := postJSON(t, srv.URL+"/behavior/grant", "tok", `{"source":"own_focus","device_id":"desktop","resume":true}`)
	if !bytes.Contains(resumeAfterRevoke, []byte(`"reason":"not authorized"`)) {
		t.Fatalf("resume after revoke = %s", resumeAfterRevoke)
	}
}

func TestIngressDuplicateLookupIsScoped(t *testing.T) {
	store := openTestStore(t)
	collector := newCollector(t, store)
	ctx := context.Background()
	now := time.Now().UTC()

	genA, err := collector.AuthorizeDevice(ctx, "scope-a", SourceOwnFocus, "desk", now)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := collector.Record(ctx, Observation{
		EventID: "shared-evt", DeviceID: "desk", Source: SourceOwnFocus,
		AppID: "lucky-agent", Summary: "focus-a", ScopeID: "scope-a",
		GrantGeneration: genA, ObservedAt: now,
	}, now); err != nil || !ok {
		t.Fatalf("scope-a record: ok=%v err=%v", ok, err)
	}

	// Scope B is NOT authorized yet; posting same event_id must NOT report duplicate=true.
	srvB := httptest.NewServer(&Ingress{Collector: collector, Store: store, ScopeID: "scope-b", Token: "tok-b"})
	defer srvB.Close()
	unauth := postJSON(t, srvB.URL+"/behavior/events", "tok-b", `{"event_id":"shared-evt","device_id":"desk","source":"own_focus","app_id":"lucky-agent","summary":"focus-b","grant_generation":1}`)
	if bytes.Contains(unauth, []byte(`"duplicate":true`)) || !bytes.Contains(unauth, []byte(`"unauthorized_source"`)) {
		t.Fatalf("scope-b leaked scope-a duplicate: %s", unauth)
	}

	// Once Scope B is authorized, it inserts its own copy of shared-evt and then detects its own duplicate.
	grantRaw := postJSON(t, srvB.URL+"/behavior/grant", "tok-b", `{"source":"own_focus","device_id":"desk","confirm":true}`)
	var grant struct {
		Generation uint64 `json:"generation"`
	}
	if err := json.Unmarshal(grantRaw, &grant); err != nil || grant.Generation == 0 {
		t.Fatalf("grant scope-b = %s err=%v", grantRaw, err)
	}
	firstB := postJSON(t, srvB.URL+"/behavior/events", "tok-b", `{"event_id":"shared-evt","device_id":"desk","source":"own_focus","app_id":"lucky-agent","summary":"focus-b","grant_generation":`+itoa(grant.Generation)+`}`)
	if !bytes.Contains(firstB, []byte(`"inserted":true`)) {
		t.Fatalf("scope-b first insert = %s", firstB)
	}
	dupB := postJSON(t, srvB.URL+"/behavior/events", "tok-b", `{"event_id":"shared-evt","device_id":"desk","source":"own_focus","app_id":"lucky-agent","summary":"focus-b","grant_generation":`+itoa(grant.Generation)+`}`)
	if !bytes.Contains(dupB, []byte(`"duplicate":true`)) {
		t.Fatalf("scope-b duplicate = %s", dupB)
	}
}

func TestIngressIndependentGrantsAndOwnFocusScope(t *testing.T) {
	store, err := Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	collector, err := NewCollector(store, &Filter{}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(&Ingress{Collector: collector, Store: store, ScopeID: "scope-ind", Token: "tok"})
	defer srv.Close()

	// 1. Authorize foreground_app independently from own_focus
	fgGrantRaw := postJSON(t, srv.URL+"/behavior/grant", "tok", `{"source":"foreground_app","device_id":"desk","confirm":true}`)
	var fgGrant struct {
		Generation uint64 `json:"generation"`
		Authorized bool   `json:"authorized"`
	}
	if err := json.Unmarshal(fgGrantRaw, &fgGrant); err != nil || !fgGrant.Authorized || fgGrant.Generation == 0 {
		t.Fatalf("foreground_app grant failed: %s", fgGrantRaw)
	}

	// 2. own_focus must still reject third-party app windows even if own_focus is authorized
	ownGrantRaw := postJSON(t, srv.URL+"/behavior/grant", "tok", `{"source":"own_focus","device_id":"desk","confirm":true}`)
	var ownGrant struct {
		Generation uint64 `json:"generation"`
	}
	_ = json.Unmarshal(ownGrantRaw, &ownGrant)
	leakResp := postJSON(t, srv.URL+"/behavior/events", "tok", `{"event_id":"e-leak","device_id":"desk","source":"own_focus","app_id":"zed","window":"secret.go","summary":"Active window zed","grant_generation":`+itoa(ownGrant.Generation)+`}`)
	if !bytes.Contains(leakResp, []byte(`"own_focus_scope_violation"`)) {
		t.Fatalf("expected own_focus_scope_violation, got %s", leakResp)
	}

	// 3. foreground_app accepts zed episode with started_at / ended_at / duration_sec
	okResp := postJSON(t, srv.URL+"/behavior/events", "tok", `{"event_id":"e-zed","device_id":"desk","source":"foreground_app","app_id":"zed","summary":"Active app zed","activity_state":"foreground_dwell","duration_sec":120,"grant_generation":`+itoa(fgGrant.Generation)+`}`)
	if !bytes.Contains(okResp, []byte(`"inserted":true`)) {
		t.Fatalf("expected foreground_app episode inserted, got %s", okResp)
	}

	// 4. grant/status?source=all reports independent states
	allStatus := postJSON(t, srv.URL+"/behavior/grant/status?source=all&device_id=desk", "tok", `{}`)
	if !bytes.Contains(allStatus, []byte(`"foreground_app"`)) || !bytes.Contains(allStatus, []byte(`"window_title"`)) {
		t.Fatalf("expected all sources in status, got %s", allStatus)
	}
}

func postJSON(t *testing.T, url, token, body string) []byte {
	t.Helper()
	var last error
	for i := 0; i < 20; i++ {
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewBufferString(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			last = err
			time.Sleep(20 * time.Millisecond)
			continue
		}
		defer resp.Body.Close()
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(resp.Body)
		return buf.Bytes()
	}
	t.Fatal(last)
	return nil
}
