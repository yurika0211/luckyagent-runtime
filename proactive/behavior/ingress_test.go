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
	controller.SetIngress(&Ingress{Collector: collector, Store: store, ScopeID: "user-1"}, "127.0.0.1:0")
	if err := controller.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer controller.Stop()
	base := "http://" + controller.Addr()
	grantBody := postJSON(t, base+"/behavior/grant", `{"source":"own_focus","device_id":"desktop"}`)
	var grant struct {
		Generation uint64 `json:"generation"`
		Authorized bool   `json:"authorized"`
	}
	if err := json.Unmarshal(grantBody, &grant); err != nil || !grant.Authorized || grant.Generation == 0 {
		t.Fatalf("grant response %s err=%v", grantBody, err)
	}
	refused := postJSON(t, base+"/behavior/events", `{"event_id":"missing","source":"own_focus","app_id":"lucky-agent","summary":"LuckyAgent window focused","grant_generation":0}`)
	if bytes.Contains(refused, []byte(`"accepted":true`)) || bytes.Contains(refused, []byte(`"accepted": true`)) {
		t.Fatalf("zero generation was accepted: %s", refused)
	}
	event := `{"event_id":"focus-http-1","device_id":"desktop","source":"own_focus","app_id":"lucky-agent","summary":"LuckyAgent window focused","grant_generation":` + itoa(grant.Generation) + `}`
	accepted := postJSON(t, base+"/behavior/events", event)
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
	again := postJSON(t, base+"/behavior/events", event)
	if bytes.Contains(again, []byte(`"accepted":true`)) || bytes.Contains(again, []byte(`"accepted": true`)) {
		t.Fatalf("revoked generation was accepted: %s", again)
	}
	if llm.calls != 1 {
		t.Fatalf("revoke started another model call: %d", llm.calls)
	}
}

func postJSON(t *testing.T, url, body string) []byte {
	t.Helper()
	var last error
	for i := 0; i < 20; i++ {
		resp, err := http.Post(url, "application/json", bytes.NewBufferString(body))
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
