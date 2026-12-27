package provider

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// HTTPObservation is opt-in and scoped to a single background model call.
// Attempts count native provider client.Do invocations, not model invocations,
// billing events, redirect hops or third-party transports.
type HTTPObservation struct {
	mu       sync.Mutex
	attempts int
	status   int
	wait     time.Duration
	probe    bool
}

type backgroundHTTPKey struct{}

func ObserveBackgroundHTTP(ctx context.Context, probe bool) (context.Context, *HTTPObservation) {
	o := &HTTPObservation{probe: probe}
	return context.WithValue(ctx, backgroundHTTPKey{}, o), o
}

func (o *HTTPObservation) Result() (int, int, time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.attempts, o.status, o.wait
}

func observingBackground(ctx context.Context) bool { return ctx.Value(backgroundHTTPKey{}) != nil }

func observedRequest(client *http.Client, req *http.Request) (*http.Response, error) {
	o, _ := req.Context().Value(backgroundHTTPKey{}).(*HTTPObservation)
	if o == nil {
		return client.Do(req)
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	o.mu.Lock()
	if o.wait > 0 || (o.probe && o.attempts > 0) {
		o.mu.Unlock()
		return nil, errors.New("background request deferred")
	}
	o.attempts++
	o.mu.Unlock()
	resp, err := client.Do(req)
	if resp != nil {
		o.mu.Lock()
		o.status = resp.StatusCode
		if resp.StatusCode == http.StatusTooManyRequests {
			value := strings.TrimSpace(resp.Header.Get("Retry-After"))
			if n, e := strconv.ParseUint(value, 10, 32); e == nil {
				o.wait = time.Duration(n) * time.Second
			} else if when, e := http.ParseTime(value); e == nil {
				o.wait = max(0, time.Until(when))
			}
		}
		o.mu.Unlock()
	}
	return resp, err
}
