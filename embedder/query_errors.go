package embedder

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
)

var (
	ErrInputRejected  = errors.New("embedding HTTP 400: invalid input")
	ErrConfigRejected = errors.New("embedding HTTP 400: incompatible configuration")
	ErrBadRequest     = errors.New("embedding HTTP 400: unclassified")
)

// Trust only structured, unambiguous error fields. Free-form provider text can
// contain arbitrary user data and is never an admission signal.
func classifyBadRequest(body []byte) error {
	var env struct {
		Error struct {
			Code  string
			Param string
		}
	}
	if jsonAPI.Unmarshal(body, &env) != nil {
		return ErrBadRequest
	}
	param := strings.ToLower(strings.TrimSpace(env.Error.Param))
	code := strings.ToLower(strings.TrimSpace(env.Error.Code))
	if param == "input" || strings.HasPrefix(param, "input[") || param == "prompt" {
		return ErrInputRejected
	}
	switch code {
	case "context_length_exceeded", "invalid_input", "input_too_long":
		return ErrInputRejected
	case "model_not_found", "unsupported_model", "unsupported_dimensions", "invalid_dimensions":
		return ErrConfigRejected
	case "invalid_value", "unsupported_value", "unsupported_parameter", "invalid_parameter":
		if param == "model" || param == "dimensions" || param == "encoding_format" {
			return ErrConfigRejected
		}
	}
	return ErrBadRequest
}

type httpAttemptKey struct{}

// CountHTTPAttempts observes native client invocations, including retries.
// A cache hit, a mock and a third-party embedder are not counted as HTTP.
func CountHTTPAttempts(ctx context.Context) (context.Context, *atomic.Uint64) {
	n := new(atomic.Uint64)
	return context.WithValue(ctx, httpAttemptKey{}, n), n
}
func recordHTTPAttempt(ctx context.Context) {
	if n, ok := ctx.Value(httpAttemptKey{}).(*atomic.Uint64); ok {
		n.Add(1)
	}
}
