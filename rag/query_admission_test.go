package rag

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/embedder"
)

func queryTestManager(t *testing.T, handler http.HandlerFunc) *RAGManager {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	m := NewRAGManager(embedder.NewOpenAIEmbedder(embedder.OpenAIEmbedderConfig{APIKey: "synthetic", BaseURL: srv.URL, Model: "test", Dimension: 2}), DefaultRAGConfig())
	for i, text := range []string{"ERR_ONLY_42 alpha", "SOME_UNRELATED_TOKEN beta"} {
		if _, err := m.IndexText(fmt.Sprintf("src%d", i), "unit", text); err != nil {
			t.Fatal(err)
		}
	}
	return m
}
func writeVector(w http.ResponseWriter) {
	fmt.Fprint(w, `{"data":[{"index":0,"embedding":[1,0]}]}`)
}
func TestQueryAdmissionPersistentConfig(t *testing.T) {
	var calls atomic.Int64
	m := queryTestManager(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			writeVector(w)
			return
		}
		w.WriteHeader(400)
		fmt.Fprint(w, `{"error":{"param":"dimensions","code":"unsupported_value","message":"sensitive-response-marker"}}`)
	})
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		got, err := m.SearchWithOptions(ctx, "ERR_ONLY_42", SearchOptions{TopK: 2})
		if err != nil || len(got) != 1 || got[0].DocSource != "src0" {
			t.Fatalf("lexical fallback %d hits=%d error=%v", i, len(got), err)
		}
	}
	if count := calls.Load() - 2; count != 1 {
		t.Fatalf("got %d vector requests after confirmed config fault; want one", count)
	}
}

func TestQueryAdmissionClassificationAndPrivacy(t *testing.T) {
	var calls atomic.Int64
	m := queryTestManager(t, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 3:
			w.WriteHeader(400)
			fmt.Fprint(w, `{"error":{"param":"input","message":"marker-server"}}`)
		case 5, 7:
			w.WriteHeader(400)
			fmt.Fprint(w, `{"error":{"message":"unsupported dimensions marker-server"}}`)
		default:
			writeVector(w)
		}
	})
	logPath := filepath.Join(t.TempDir(), "rag.jsonl")
	t.Setenv("LH_RAG_RETRIEVAL_LOG", logPath)
	ctx := context.Background()
	for i, q := range []string{"ERR_ONLY_42", "alpha", "marker-secret", "beta"} {
		got, err := m.Search(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if (i == 2) != (len(got) == 0) {
			t.Fatalf("query %d unexpected hits: %d", i, len(got))
		}
	}
	cfg := m.RetrieverConfig()
	cfg.UseHybrid = false
	m.UpdateRetrieverConfig(cfg)
	if _, err := m.Search(ctx, "marker-secret"); !errors.Is(err, embedder.ErrBadRequest) {
		t.Fatalf("expected recognizable error: %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := m.Search(canceled, "marker-secret"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	st := m.Retriever().QueryStats()
	if st.Queries != 6 || st.VectorCalls != 5 || st.HTTPAttempts != 5 || st.InputErrors != 1 || st.Unknown400 != 2 || st.ConfigErrors != 0 || st.Suppressed != 0 || st.Fallbacks != 2 || st.LexicalHits != 1 || st.Empty != 1 || st.Canceled != 1 || st.Failed != 1 || calls.Load() != 7 {
		t.Fatalf("totals: %+v calls=%d", st, calls.Load())
	}
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(raw, []byte("\n")) != 6 || bytes.Contains(raw, []byte("marker")) || bytes.Contains(raw, []byte("ERR_ONLY_42")) || bytes.Contains(raw, []byte("http://")) {
		t.Fatal("expected one sanitized record per query")
	}
}

func TestQueryAdmissionProbeAndReconfigure(t *testing.T) {
	var calls atomic.Int64
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unfreeze := func() { once.Do(func() { close(release) }) }
	defer unfreeze()
	m := queryTestManager(t, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 3, 6:
			w.WriteHeader(400)
			fmt.Fprint(w, `{"error":{"code":"model_not_found"}}`)
		case 4:
			close(entered)
			<-release
			writeVector(w)
		default:
			writeVector(w)
		}
	})
	var healthyCalls atomic.Int64
	clean := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { healthyCalls.Add(1); writeVector(w) }))
	defer clean.Close()
	good := embedder.NewOpenAIEmbedder(embedder.OpenAIEmbedderConfig{APIKey: "synthetic", BaseURL: clean.URL, Model: "test", Dimension: 2})
	isolated := NewRAGManager(good, DefaultRAGConfig())
	cfg := m.RetrieverConfig()
	cfg.UseHybrid = false
	m.UpdateRetrieverConfig(cfg)
	ctx := context.Background()
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	m.retriever.health.clock = func() time.Time { return now }
	if _, err := m.Search(ctx, "alpha"); !errors.Is(err, embedder.ErrConfigRejected) {
		t.Fatal(err)
	}
	if _, err := m.Search(ctx, "beta"); !errors.Is(err, ErrQueryCooldown) {
		t.Fatal(err)
	}
	if _, err := isolated.Search(ctx, "beta"); err != nil || healthyCalls.Load() != 1 {
		t.Fatal("another manager affected", err)
	}
	now = now.Add(time.Minute)
	done := make(chan error, 1)
	go func() { _, err := m.Search(ctx, "beta"); done <- err }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no probe")
	}
	for range 12 {
		if _, err := m.Search(ctx, "beta"); !errors.Is(err, ErrQueryCooldown) {
			t.Fatal("probe not exclusive", err)
		}
	}
	unfreeze()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := m.Search(ctx, "alpha"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Search(ctx, "alpha"); !errors.Is(err, embedder.ErrConfigRejected) {
		t.Fatal(err)
	}
	if err := m.ReconfigureEmbedder(good); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Search(ctx, "alpha"); err != nil || healthyCalls.Load() != 2 {
		t.Fatal("new configuration still blocked", err)
	}
	st := m.Retriever().QueryStats()
	if st.Probes != 1 || st.Suppressed != 13 || st.ConfigErrors != 2 || st.Fallbacks != 0 || calls.Load() != 6 {
		t.Fatalf("stats %+v calls %d", st, calls.Load())
	}
}
