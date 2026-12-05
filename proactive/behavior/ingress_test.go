package behavior

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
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
