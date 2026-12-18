package provider

import (
	"context"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestOpenAIAutoProtocolSharesSelectionAcrossCallModes(t *testing.T) {
	for _, firstStream := range []bool{false, true} {
		name := "chat_first"
		if firstStream {
			name = "stream_first"
		}
		t.Run(name, func(t *testing.T) {
			var paths []string
			setOpenAIProtocolTestTransport(t, func(req *http.Request) (*http.Response, error) {
				paths = append(paths, req.URL.Path)
				if req.URL.Path == "/v1/responses" {
					return protocolTestResponse(http.StatusMethodNotAllowed, "method not allowed"), nil
				}
				var body struct {
					Stream bool `json:"stream"`
				}
				if err := jsonAPI.NewDecoder(req.Body).Decode(&body); err != nil {
					t.Fatalf("decode Chat Completions request: %v", err)
				}
				if body.Stream {
					return protocolTestResponse(http.StatusOK, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n"), nil
				}
				return protocolTestResponse(http.StatusOK, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`), nil
			})

			p := NewOpenAICompatibleProvider(protocolTestConfig("auto")).(FunctionCallingProvider)
			messages := []Message{{Role: "user", Content: "hi"}}
			for _, streaming := range []bool{firstStream, !firstStream} {
				if streaming {
					ch, err := p.ChatStreamWithOptions(context.Background(), messages, CallOptions{})
					if err != nil {
						t.Fatal(err)
					}
					var got string
					for chunk := range ch {
						if chunk.Err != nil {
							t.Fatal(chunk.Err)
						}
						got += chunk.Content
					}
					if got != "ok" {
						t.Fatalf("stream text = %q, want ok", got)
					}
					continue
				}
				resp, err := p.ChatWithOptions(context.Background(), messages, CallOptions{})
				if err != nil || resp == nil || resp.Content != "ok" {
					t.Fatalf("ChatWithOptions = %#v, %v; want ok", resp, err)
				}
			}
			wantPaths := []string{"/v1/responses", "/v1/chat/completions", "/v1/chat/completions"}
			if !reflect.DeepEqual(paths, wantPaths) {
				t.Fatalf("request paths = %v, want %v", paths, wantPaths)
			}
		})
	}
}

func TestOpenAIAutoProtocolKeepsResponsesForOtherRoutes(t *testing.T) {
	var paths []string
	setOpenAIProtocolTestTransport(t, func(req *http.Request) (*http.Response, error) {
		paths = append(paths, req.URL.Path)
		if req.URL.Path == "/v1/responses" {
			if req.Header.Get("Authorization") == "Bearer test-primary" {
				return protocolTestResponse(http.StatusNotFound, `{"error":{"code":"endpoint_not_found"}}`), nil
			}
			return protocolTestResponse(http.StatusOK, `{"status":"completed","output_text":"responses"}`), nil
		}
		return protocolTestResponse(http.StatusOK, `{"choices":[{"message":{"content":"completions"}}]}`), nil
	})
	ctx := context.Background()
	messages := []Message{{Role: "user", Content: "hi"}}
	first := protocolTestConfig("auto")
	first.LlmProvider.APIKey = "test-primary"
	second := protocolTestConfig("auto")
	for _, tc := range []struct {
		provider Provider
		want     string
	}{
		{NewOpenAIProvider(first), "completions"},
		{NewOpenRouterProvider(second), "responses"},
	} {
		resp, err := tc.provider.Chat(ctx, messages)
		if err != nil || resp == nil || resp.Content != tc.want {
			t.Fatalf("Chat = %#v, %v; want %q", resp, err, tc.want)
		}
	}
	wantPaths := []string{"/v1/responses", "/v1/chat/completions", "/v1/responses"}
	if !reflect.DeepEqual(paths, wantPaths) {
		t.Fatalf("request paths = %v, want %v", paths, wantPaths)
	}
}

func TestOpenAIAutoProtocolPreservesOtherErrorsAndFixedProtocols(t *testing.T) {
	for _, tc := range []struct {
		name     string
		protocol string
		status   int
		body     string
		path     string
	}{
		{"unknown_model", "auto", http.StatusNotFound, `{"error":{"code":"model_not_found"}}`, "/v1/responses"},
		{"unauthorized", "auto", http.StatusUnauthorized, `{"error":{"code":"unsupported_endpoint"}}`, "/v1/responses"},
		{"rate_limit", "auto", http.StatusTooManyRequests, `{"error":{"code":"rate_limit_exceeded"}}`, "/v1/responses"},
		{"invalid_input", "auto", http.StatusBadRequest, `{"error":{"code":"invalid_value","message":"invalid tools"}}`, "/v1/responses"},
		{"fixed_responses", "responses", http.StatusMethodNotAllowed, "method not allowed", "/v1/responses"},
		{"fixed_chat", "chat_completions", http.StatusMethodNotAllowed, "method not allowed", "/v1/chat/completions"},
		{"legacy_default", "", http.StatusMethodNotAllowed, "method not allowed", "/v1/chat/completions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var paths []string
			setOpenAIProtocolTestTransport(t, func(req *http.Request) (*http.Response, error) {
				paths = append(paths, req.URL.Path)
				return protocolTestResponse(tc.status, tc.body), nil
			})
			p := NewOpenAIProvider(protocolTestConfig(tc.protocol))
			if _, err := p.Chat(context.Background(), []Message{{Role: "user", Content: "hi"}}); err == nil {
				t.Fatal("expected upstream error")
			}
			if !reflect.DeepEqual(paths, []string{tc.path}) {
				t.Fatalf("request paths = %v, want only %s", paths, tc.path)
			}
		})
	}
}

func TestOpenAIAutoProtocolDoesNotReplayAfterResponsesStarts(t *testing.T) {
	var paths []string
	setOpenAIProtocolTestTransport(t, func(req *http.Request) (*http.Response, error) {
		paths = append(paths, req.URL.Path)
		return protocolTestResponse(http.StatusOK, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\ndata: {\"type\":\"response.failed\",\"error\":{\"message\":\"unsupported endpoint\"}}\n\n"), nil
	})
	p := NewOpenAIProvider(protocolTestConfig("auto"))
	ch, err := p.ChatStream(context.Background(), []Message{{Role: "user", Content: "hi"}})
	if err != nil {
		t.Fatal(err)
	}
	var text, finish string
	for chunk := range ch {
		text += chunk.Content
		if chunk.Done {
			finish = chunk.FinishReason
		}
	}
	if text != "partial" || finish != "error" || !reflect.DeepEqual(paths, []string{"/v1/responses"}) {
		t.Fatalf("stream text = %q, finish = %q, paths = %v", text, finish, paths)
	}
}

func TestOpenAIAutoProtocolDoesNotTreatEmptyResponsesAsUnsupported(t *testing.T) {
	var paths []string
	setOpenAIProtocolTestTransport(t, func(req *http.Request) (*http.Response, error) {
		paths = append(paths, req.URL.Path)
		return protocolTestResponse(http.StatusOK, `{"status":"completed","output":[],"usage":{"output_tokens":20}}`), nil
	})
	p := NewOpenAIProvider(protocolTestConfig("auto"))
	resp, err := p.Chat(context.Background(), []Message{{Role: "user", Content: "hi"}})
	if err != nil || resp == nil || resp.Content != "" || !reflect.DeepEqual(paths, []string{"/v1/responses"}) {
		t.Fatalf("response = %#v, error = %v, paths = %v", resp, err, paths)
	}
}

func protocolTestConfig(protocol string) Config {
	return Config{LlmProvider: LlmProvider{
		APIKey: "test-key", BaseURL: "https://provider.test/v1", Model: "test-model", Protocol: protocol,
	}}
}

func protocolTestResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func setOpenAIProtocolTestTransport(t *testing.T, rt roundTripperFunc) {
	t.Helper()
	previous := openAIHTTPClient
	openAIHTTPClient = &http.Client{Transport: rt}
	t.Cleanup(func() { openAIHTTPClient = previous })
}
