package rag

import (
	"context"
	"errors"
	"time"

	"github.com/yurika0211/luckyagent-runtime/embedder"
	"github.com/yurika0211/luckyagent-runtime/logger"
)

var ErrQueryCooldown = errors.New("query embedding deferred after configuration rejection")
var ErrQueryEmbedding = errors.New("query embedding failed")

// QueryStats counts search calls separately from Embed invocations and the
// HTTP client attempts observed by the built-in embedders. No query keys.
type QueryStats struct {
	Queries, VectorCalls, HTTPAttempts                                  uint64
	InputErrors, ConfigErrors, Unknown400, OtherErrors                  uint64
	Suppressed, Probes, Fallbacks, LexicalHits, Empty, Failed, Canceled uint64
}

type queryHealth struct {
	stats      QueryStats
	clock      func() time.Time
	generation uint64
	retryAt    time.Time
	probing    bool
}

func (h *queryHealth) now() time.Time {
	if h.clock != nil {
		return h.clock()
	}
	return time.Now()
}

func (r *Retriever) QueryStats() QueryStats {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.health.stats
}

func (r *Retriever) replaceEmbedder(next embedder.Embedder) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.embedder = next
	r.health.generation++
	r.health.retryAt = time.Time{}
	r.health.probing = false
}

type queryObservation struct {
	started                 time.Time
	reason                  string
	http                    uint64
	called, probe, fallback bool
}

func (r *Retriever) queryVector(ctx context.Context, query string, o *queryObservation) ([]float64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	h := &r.health
	if !h.retryAt.IsZero() {
		if h.probing || h.now().Before(h.retryAt) {
			r.mu.Unlock()
			o.reason = "cooldown"
			return nil, ErrQueryCooldown
		}
		h.probing = true
		o.probe = true
	}
	current, generation := r.embedder, h.generation
	r.mu.Unlock()

	observed, count := embedder.CountHTTPAttempts(ctx)
	o.called = true
	vector, err := current.Embed(observed, query)
	o.http = count.Load()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err == nil && len(vector) == 0 {
		err = ErrQueryEmbedding
	}
	switch {
	case err == nil:
		o.reason = "ok"
	case errors.Is(err, context.Canceled) || ctx.Err() != nil:
		o.reason = "canceled"
	case errors.Is(err, embedder.ErrInputRejected):
		o.reason = "input"
	case errors.Is(err, embedder.ErrConfigRejected):
		o.reason = "config"
	case errors.Is(err, embedder.ErrBadRequest):
		o.reason = "unknown_400"
	default:
		o.reason = "other"
	}
	r.mu.Lock()
	if h.generation == generation {
		if o.probe {
			h.probing = false
		}
		if o.reason == "config" {
			h.retryAt = h.now().Add(time.Minute)
			// Older concurrent completions cannot move the new retry deadline.
			h.generation++
		} else if o.probe && o.reason != "canceled" {
			// A successful probe or a non-configuration rejection ends suppression.
			h.retryAt = time.Time{}
		}
	}
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return vector, nil
}

func (r *Retriever) recordQuery(o queryObservation, returned int, err error) {
	status := "completed"
	r.mu.Lock()
	s := &r.health.stats
	s.Queries++
	if o.called {
		s.VectorCalls++
	}
	if o.probe {
		s.Probes++
	}
	s.HTTPAttempts += o.http
	switch o.reason {
	case "input":
		s.InputErrors++
	case "config":
		s.ConfigErrors++
	case "unknown_400":
		s.Unknown400++
	case "other":
		s.OtherErrors++
	case "cooldown":
		s.Suppressed++
	}
	if o.fallback {
		s.Fallbacks++
	}
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		s.Canceled++
		status = "canceled"
	case err != nil:
		s.Failed++
		status = "failed"
	case returned == 0:
		s.Empty++
		status = "empty"
	case o.fallback:
		s.LexicalHits++
		status = "lexical_hit"
	}
	r.mu.Unlock()
	elapsed := time.Since(o.started).Milliseconds()
	logger.Info("rag retrieval completed", "status", status, "embedding", o.reason, "vector_call", o.called, "http_attempts", o.http, "fallback", o.fallback, "returned", returned, "duration_ms", elapsed)
	appendRAGRetrievalFileLog(map[string]any{"status": status, "embedding": o.reason, "vector_call": o.called, "http_attempts": o.http, "fallback": o.fallback, "returned": returned, "duration_ms": elapsed})
}
