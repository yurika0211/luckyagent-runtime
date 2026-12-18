package provider

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
)

const openAIProtocolAuto = "auto"

// A provider instance owns one endpoint, model, and credential route. Its
// protocol selection is shared by streaming and non-streaming calls.
func callWithOpenAIProtocol[T any](ctx context.Context, cfg Config, chatCompletionsOnly *atomic.Bool, messages []Message, opts CallOptions, call func(context.Context, Config, []Message, CallOptions) (T, error)) (T, error) {
	if normalizedOpenAIProtocol(cfg.LlmProvider.Protocol) != openAIProtocolAuto {
		return call(ctx, cfg, messages, opts)
	}
	if chatCompletionsOnly.Load() {
		cfg.LlmProvider.Protocol = openAIProtocolChatCompletions
		return call(ctx, cfg, messages, opts)
	}

	cfg.LlmProvider.Protocol = openAIProtocolResponses
	result, err := call(ctx, cfg, messages, opts)
	if !isResponsesEndpointUnsupported(err) {
		return result, err
	}

	if !chatCompletionsOnly.Swap(true) {
		log.Printf("[provider] auto protocol selected chat_completions: model=%s", cfg.LlmProvider.Model)
	}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	cfg.LlmProvider.Protocol = openAIProtocolChatCompletions
	return call(ctx, cfg, messages, opts)
}

type responsesHTTPError struct {
	status int
	body   []byte
}

func (e *responsesHTTPError) Error() string {
	return fmt.Sprintf("API error %d: %s", e.status, e.body)
}

// Only a rejection of the Responses route permits replaying the request.
// In particular, a model 404 is handled by the existing provider fallback.
func isResponsesEndpointUnsupported(err error) bool {
	var failure *responsesHTTPError
	if !errors.As(err, &failure) {
		return false
	}
	switch failure.status {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
	default:
		return false
	}

	var envelope struct {
		Error responsesAPIError `json:"error"`
	}
	_ = jsonAPI.Unmarshal(failure.body, &envelope)
	switch strings.ToLower(strings.TrimSpace(envelope.Error.Code)) {
	case "unsupported_endpoint", "endpoint_not_found", "route_not_found", "unsupported_protocol":
		return true
	case "model_not_found", "model_not_supported", "deployment_not_found":
		return false
	}
	if failure.status == http.StatusMethodNotAllowed {
		return true
	}

	message := strings.ToLower(strings.TrimSpace(envelope.Error.Message))
	if message == "" {
		message = strings.ToLower(strings.TrimSpace(string(failure.body)))
	}
	if failure.status == http.StatusNotFound && message == "404 page not found" {
		return true
	}
	if !strings.Contains(message, "/responses") {
		return false
	}
	return strings.Contains(message, "cannot post ") || strings.HasPrefix(message, "invalid url") ||
		strings.HasPrefix(message, "unknown endpoint") || strings.HasPrefix(message, "unsupported endpoint")
}
