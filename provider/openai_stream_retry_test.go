package provider

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestShouldRetryTransportErrorBadRecordMAC(t *testing.T) {
	cfg := Config{}
	err := fmt.Errorf("local error: tls: bad record MAC")
	if !shouldRetryTransportError(err, cfg) {
		t.Fatal("expected bad record MAC to be retryable")
	}
}

func TestDoOpenAIRequestRetriesOnTransportError(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	attempts := 0
	closeFlags := make([]bool, 0, 2)
	userAgents := make([]string, 0, 2)
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			attempts++
			closeFlags = append(closeFlags, req.Close)
			userAgents = append(userAgents, req.Header.Get("User-Agent"))
			if attempts == 1 {
				return nil, fmt.Errorf("local error: tls: bad record MAC")
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.boaiak.com/v1",
			APIKey:  "sk-test",
		},
		Retry: RetryConfig{
			Enabled:        true,
			MaxAttempts:    2,
			InitialDelayMs: 1,
			MaxDelayMs:     1,
		},
	}

	resp, err := doOpenAIRequest(context.Background(), cfg, []byte(`{"model":"x"}`))
	if err != nil {
		t.Fatalf("doOpenAIRequest returned error: %v", err)
	}
	defer resp.Body.Close()

	if attempts != 2 {
		t.Fatalf("expected 2 attempts, got %d", attempts)
	}
	if len(closeFlags) < 2 {
		t.Fatalf("expected 2 close flags, got %d", len(closeFlags))
	}
	if closeFlags[0] {
		t.Fatal("first attempt should not force close connection")
	}
	if !closeFlags[1] {
		t.Fatal("retry attempt should force close connection")
	}
	if len(userAgents) != 2 {
		t.Fatalf("expected 2 user agents, got %d", len(userAgents))
	}
	for i, ua := range userAgents {
		if ua != defaultOpenAIUserAgent {
			t.Fatalf("attempt %d user agent = %q, want %q", i+1, ua, defaultOpenAIUserAgent)
		}
	}
}

func TestDoOpenAIRequestAllowsUserAgentOverride(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var gotUserAgent string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			gotUserAgent = req.Header.Get("User-Agent")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.openai.com/v1",
			APIKey:  "sk-test",
		},
		ExtraHeaders: map[string]string{
			"User-Agent": "custom-agent",
		},
	}

	resp, err := doOpenAIRequest(context.Background(), cfg, []byte(`{"model":"x"}`))
	if err != nil {
		t.Fatalf("doOpenAIRequest returned error: %v", err)
	}
	defer resp.Body.Close()

	if gotUserAgent != "custom-agent" {
		t.Fatalf("user agent = %q, want %q", gotUserAgent, "custom-agent")
	}
}

func TestNewOpenAITransportKeepsHTTP2Enabled(t *testing.T) {
	rt := newOpenAITransport()
	tr, ok := rt.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", rt)
	}
	if !tr.ForceAttemptHTTP2 {
		t.Fatal("expected ForceAttemptHTTP2 to be enabled")
	}
}

func TestShouldPreferStreamFirst(t *testing.T) {
	if !shouldPreferStreamFirst("gpt-5.4-mini") {
		t.Fatal("expected gpt-5.4-mini to prefer stream-first")
	}
	if shouldPreferStreamFirst("gpt-4-turbo") {
		t.Fatal("did not expect gpt-4-turbo to prefer stream-first")
	}
}

func TestCallOpenAIUsesStreamFirstForMiniModel(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	streamCalls := 0
	nonStreamCalls := 0
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			body := string(bodyBytes)

			if strings.Contains(body, `"stream":true`) {
				streamCalls++
				sse := strings.Join([]string{
					`data: {"choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":""}]}`,
					`data: [DONE]`,
					"",
				}, "\n")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(sse)),
					Request:    req,
				}, nil
			}

			nonStreamCalls++
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"fallback"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.openai.com/v1",
			APIKey:  "sk-test",
			Model:   "gpt-5.4-mini",
		},
	}

	resp, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
	if err != nil {
		t.Fatalf("callOpenAI returned error: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if resp.Content != "hello" {
		t.Fatalf("expected streamed content 'hello', got %q", resp.Content)
	}
	if streamCalls != 1 {
		t.Fatalf("expected exactly 1 stream call, got %d", streamCalls)
	}
	if nonStreamCalls != 0 {
		t.Fatalf("expected non-stream not called, got %d", nonStreamCalls)
	}
}

func TestCallOpenAIParsesCachedUsage(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body: io.NopCloser(strings.NewReader(`{
					"choices":[{"index":0,"message":{"role":"assistant","content":"ok","reasoning_content":"step-by-step"},"finish_reason":"stop"}],
					"usage":{
						"prompt_tokens":1200,
						"completion_tokens":300,
						"total_tokens":1500,
						"input_tokens":1200,
						"output_tokens":300,
						"prompt_tokens_details":{"cached_tokens":800},
						"claude_cache_creation_5_m_tokens":100,
						"claude_cache_creation_1_h_tokens":50
					}
				}`)),
				Request: req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.openai.com/v1",
			APIKey:  "sk-test",
			Model:   "gpt-5.4-mini",
		},
	}

	resp, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
	if err != nil {
		t.Fatalf("callOpenAI returned error: %v", err)
	}
	if resp.Usage == nil {
		t.Fatal("expected usage details")
	}
	if resp.Usage.CachedPromptTokens != 800 {
		t.Fatalf("expected cached prompt tokens 800, got %d", resp.Usage.CachedPromptTokens)
	}
	if resp.Usage.CacheCreation5MTokens != 100 {
		t.Fatalf("expected cache creation 5m tokens 100, got %d", resp.Usage.CacheCreation5MTokens)
	}
	if resp.Usage.CacheCreation1HTokens != 50 {
		t.Fatalf("expected cache creation 1h tokens 50, got %d", resp.Usage.CacheCreation1HTokens)
	}
	if resp.ReasoningContent != "step-by-step" {
		t.Fatalf("expected reasoning content to be parsed, got %q", resp.ReasoningContent)
	}
}

func TestCallOpenAIStreamEmitsUsageChunk(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var capturedBody string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			capturedBody = string(body)
			sse := strings.Join([]string{
				`data: {"choices":[{"index":0,"delta":{"reasoning_content":"first-reasoning"},"finish_reason":""}]}`,
				`data: {"choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":""}]}`,
				`data: {"choices":[],"usage":{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000,"prompt_tokens_details":{"cached_tokens":600}}}`,
				`data: [DONE]`,
				"",
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(sse)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.openai.com/v1",
			APIKey:  "sk-test",
			Model:   "gpt-5.4-mini",
		},
	}

	ch, err := callOpenAIStream(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
	if err != nil {
		t.Fatalf("callOpenAIStream returned error: %v", err)
	}

	var sawUsage bool
	var sawReasoning bool
	for chunk := range ch {
		if chunk.ReasoningContent != "" {
			sawReasoning = true
			if chunk.ReasoningContent != "first-reasoning" {
				t.Fatalf("expected reasoning content first-reasoning, got %q", chunk.ReasoningContent)
			}
		}
		if chunk.Usage != nil {
			sawUsage = true
			if chunk.Usage.CachedPromptTokens != 600 {
				t.Fatalf("expected cached prompt tokens 600, got %d", chunk.Usage.CachedPromptTokens)
			}
		}
	}
	if !sawUsage {
		t.Fatal("expected a usage chunk")
	}
	if !sawReasoning {
		t.Fatal("expected a reasoning chunk")
	}
	if !strings.Contains(capturedBody, `"stream_options":{"include_usage":true}`) {
		t.Fatalf("expected stream usage option in request body, got %s", capturedBody)
	}
}

func TestCallOpenAIStreamReportsUnexpectedEOFWithoutTerminalEvent(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() { openAIHTTPClient = orig })

	openAIHTTPClient = &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"},\"finish_reason\":\"\"}]}\n")),
			Request:    req,
		}, nil
	})}
	cfg := Config{LlmProvider: LlmProvider{BaseURL: "https://api.openai.com/v1", APIKey: "sk-test", Model: "gpt-5.4-mini"}}
	ch, err := callOpenAIStream(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
	if err != nil {
		t.Fatalf("callOpenAIStream returned error: %v", err)
	}
	var sawContent bool
	var streamErr error
	for chunk := range ch {
		if chunk.Content == "partial" {
			sawContent = true
		}
		if chunk.Err != nil {
			streamErr = chunk.Err
		}
		if chunk.Done {
			t.Fatal("unexpected terminal chunk after incomplete SSE")
		}
	}
	if !sawContent {
		t.Fatal("expected partial content before stream failure")
	}
	if streamErr == nil || !errors.Is(streamErr, io.ErrUnexpectedEOF) {
		t.Fatalf("expected unexpected EOF stream error, got %v", streamErr)
	}
}

func TestCallOpenAIOmitsToolChoiceForDeepseekModels(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var capturedBody string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			capturedBody = string(bodyBytes)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.openai.com/v1",
			APIKey:  "sk-test",
			Model:   "deepseek-reasoner",
		},
	}

	opts := CallOptions{
		Tools: []map[string]any{
			{
				"type": "function",
				"function": map[string]any{
					"name":        "ping",
					"description": "test",
					"parameters": map[string]any{
						"type":       "object",
						"properties": map[string]any{},
						"required":   []string{},
					},
				},
			},
		},
		ToolChoice: "auto",
	}

	_, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, opts)
	if err != nil {
		t.Fatalf("callOpenAI returned error: %v", err)
	}
	if !strings.Contains(capturedBody, `"tools"`) {
		t.Fatalf("expected tools in request body, got %s", capturedBody)
	}
	if strings.Contains(capturedBody, `"tool_choice"`) {
		t.Fatalf("expected tool_choice to be omitted for deepseek, got %s", capturedBody)
	}
}

func TestCallOpenAIKeepsToolChoiceForOtherModels(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var capturedBody string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			capturedBody = string(bodyBytes)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.openai.com/v1",
			APIKey:  "sk-test",
			Model:   "gpt-5.4-mini",
		},
	}

	opts := CallOptions{
		Tools: []map[string]any{
			{
				"type": "function",
				"function": map[string]any{
					"name":        "ping",
					"description": "test",
					"parameters": map[string]any{
						"type":       "object",
						"properties": map[string]any{},
						"required":   []string{},
					},
				},
			},
		},
		ToolChoice: "auto",
	}

	_, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, opts)
	if err != nil {
		t.Fatalf("callOpenAI returned error: %v", err)
	}
	if !strings.Contains(capturedBody, `"tool_choice":"auto"`) {
		t.Fatalf("expected tool_choice to be preserved, got %s", capturedBody)
	}
}

func TestCallOpenAIIncludesReasoningContentForDeepseekMessages(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var capturedBody string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			capturedBody = string(bodyBytes)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.openai.com/v1",
			APIKey:  "sk-test",
			Model:   "deepseek-reasoner",
		},
	}

	_, err := callOpenAI(context.Background(), cfg, []Message{
		{Role: "assistant", Content: "", ReasoningContent: "preserve-me", ToolCalls: []ToolCall{{ID: "call_1", Name: "ping", Arguments: `{}`}}},
		{Role: "tool", Content: "ok", ToolCallID: "call_1", Name: "ping"},
	}, CallOptions{})
	if err != nil {
		t.Fatalf("callOpenAI returned error: %v", err)
	}
	if !strings.Contains(capturedBody, `"reasoning_content":"preserve-me"`) {
		t.Fatalf("expected reasoning_content to be included, got %s", capturedBody)
	}
}

func TestCallOpenAIRetriesReasoningContentErrorWithBackfilledAssistantHistory(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var bodies []string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			bodies = append(bodies, string(bodyBytes))
			if len(bodies) == 1 {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"The reasoning_content in the thinking mode must be passed back to the API."}}`)),
					Request:    req,
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.openai.com/v1",
			APIKey:  "sk-test",
			Model:   "deepseek-reasoner",
		},
	}

	resp, err := callOpenAI(context.Background(), cfg, []Message{
		{Role: "user", Content: "old question"},
		{Role: "assistant", Content: "old answer without reasoning"},
		{Role: "user", Content: "new question"},
	}, CallOptions{})
	if err != nil {
		t.Fatalf("callOpenAI returned error: %v", err)
	}
	if resp.Content != "ok" {
		t.Fatalf("expected retry response ok, got %q", resp.Content)
	}
	if len(bodies) != 2 {
		t.Fatalf("expected two requests, got %d", len(bodies))
	}
	if !strings.Contains(bodies[0], "old answer without reasoning") {
		t.Fatalf("expected first request to include old assistant history, got %s", bodies[0])
	}
	if !strings.Contains(bodies[1], "old answer without reasoning") {
		t.Fatalf("expected retry request to preserve old assistant history, got %s", bodies[1])
	}
	if !strings.Contains(bodies[1], `"reasoning_content":"`+missingReasoningContentPlaceholder+`"`) {
		t.Fatalf("expected retry request to backfill reasoning_content, got %s", bodies[1])
	}
	if !strings.Contains(bodies[1], "new question") {
		t.Fatalf("expected retry request to keep current user message, got %s", bodies[1])
	}
}

func TestCallOpenAIStreamRetriesReasoningContentErrorWithBackfilledAssistantHistory(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var bodies []string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			bodies = append(bodies, string(bodyBytes))
			if len(bodies) == 1 {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"The reasoning_content in the thinking mode must be passed back to the API."}}`)),
					Request:    req,
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body: io.NopCloser(strings.NewReader(
					"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"\"}]}\n\n" +
						"data: [DONE]\n\n",
				)),
				Request: req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.openai.com/v1",
			APIKey:  "sk-test",
			Model:   "deepseek-reasoner",
		},
	}

	ch, err := callOpenAIStream(context.Background(), cfg, []Message{
		{Role: "user", Content: "old question"},
		{Role: "assistant", Content: "old stream answer without reasoning"},
		{Role: "user", Content: "new question"},
	}, CallOptions{})
	if err != nil {
		t.Fatalf("callOpenAIStream returned error: %v", err)
	}
	var got strings.Builder
	for chunk := range ch {
		got.WriteString(chunk.Content)
	}
	if got.String() != "ok" {
		t.Fatalf("expected retry stream content ok, got %q", got.String())
	}
	if len(bodies) != 2 {
		t.Fatalf("expected two requests, got %d", len(bodies))
	}
	if !strings.Contains(bodies[0], "old stream answer without reasoning") {
		t.Fatalf("expected first request to include old assistant history, got %s", bodies[0])
	}
	if !strings.Contains(bodies[1], "old stream answer without reasoning") {
		t.Fatalf("expected retry request to preserve old assistant history, got %s", bodies[1])
	}
	if !strings.Contains(bodies[1], `"reasoning_content":"`+missingReasoningContentPlaceholder+`"`) {
		t.Fatalf("expected retry request to backfill reasoning_content, got %s", bodies[1])
	}
	if !strings.Contains(bodies[1], "new question") {
		t.Fatalf("expected retry request to keep current user message, got %s", bodies[1])
	}
}

func TestCallOpenAIRetriesWhenEndpointRejectsDisablingThinking(t *testing.T) {
	resetThinkingDisabledMemo(t)
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var bodies []string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			bodies = append(bodies, string(bodyBytes))
			if len(bodies) == 1 {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"Model does not support disabling thinking. Please use low, high, or max.","type":"invalid_request_error"}}`)),
					Request:    req,
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"logged-in cause"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL:         "https://api.example.com/v1",
			APIKey:          "sk-test",
			Model:           "deepseek-v4-flash",
			ReasoningEffort: "none",
		},
	}
	resp, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "why can't the game log in"}}, CallOptions{})
	if err != nil {
		t.Fatalf("callOpenAI returned error: %v", err)
	}
	if resp.Content != "logged-in cause" {
		t.Fatalf("expected retried answer, got %q", resp.Content)
	}
	if len(bodies) != 2 {
		t.Fatalf("expected two requests, got %d", len(bodies))
	}
	if !strings.Contains(bodies[0], `"reasoning_effort":"none"`) {
		t.Fatalf("first request should keep none, got %s", bodies[0])
	}
	if !strings.Contains(bodies[1], `"reasoning_effort":"low"`) {
		t.Fatalf("retry should use low, got %s", bodies[1])
	}
}

func TestCallOpenAIStreamRetriesWhenEndpointRejectsDisablingThinking(t *testing.T) {
	resetThinkingDisabledMemo(t)
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var bodies []string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			bodies = append(bodies, string(bodyBytes))
			if len(bodies) == 1 {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"Model does not support disabling thinking. Please use low, high, or max.","type":"invalid_request_error"}}`)),
					Request:    req,
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body: io.NopCloser(strings.NewReader(
					"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"stream-ok\"},\"finish_reason\":\"\"}]}\n\n" +
						"data: [DONE]\n\n",
				)),
				Request: req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL:         "https://api.example.com/v1",
			APIKey:          "sk-test",
			Model:           "deepseek-v4-flash",
			ReasoningEffort: "none",
		},
	}
	ch, err := callOpenAIStream(context.Background(), cfg, []Message{{Role: "user", Content: "why can't the game log in"}}, CallOptions{})
	if err != nil {
		t.Fatalf("callOpenAIStream returned error: %v", err)
	}
	var got strings.Builder
	for chunk := range ch {
		if chunk.Err != nil {
			t.Fatalf("stream chunk error: %v", chunk.Err)
		}
		got.WriteString(chunk.Content)
	}
	if got.String() != "stream-ok" {
		t.Fatalf("expected retried stream, got %q", got.String())
	}
	if len(bodies) != 2 {
		t.Fatalf("expected two requests, got %d", len(bodies))
	}
	if !strings.Contains(bodies[1], `"reasoning_effort":"low"`) {
		t.Fatalf("stream retry should use low, got %s", bodies[1])
	}
}

func TestCallOpenAIDoesNotRetryThinkingDisabledWhenAlreadyLow(t *testing.T) {
	resetThinkingDisabledMemo(t)
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var calls int
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			calls++
			_, _ = io.ReadAll(req.Body)
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"Model does not support disabling thinking. Please use low, high, or max.","type":"invalid_request_error"}}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL:         "https://api.example.com/v1",
			APIKey:          "sk-test",
			Model:           "deepseek-v4-flash",
			ReasoningEffort: "low",
		},
	}
	_, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
	if err == nil {
		t.Fatal("expected the rejected low request to fail")
	}
	if !strings.Contains(err.Error(), "does not support disabling thinking") {
		t.Fatalf("expected the endpoint message, got %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected one request, got %d", calls)
	}
}

const thinkingDisabledRejection = `{"error":{"message":"Model does not support disabling thinking. Please use low, high, or max.","type":"invalid_request_error"}}`

// resetThinkingDisabledMemo clears the process-wide memo so tests that share an
// endpoint and model do not see each other's rejections.
func resetThinkingDisabledMemo(t *testing.T) {
	t.Helper()
	clear := func() {
		thinkingDisabledRejections.Range(func(k, _ any) bool {
			thinkingDisabledRejections.Delete(k)
			return true
		})
	}
	clear()
	t.Cleanup(clear)
}

type thinkingReply struct {
	status int
	body   string
}

// scriptThinkingEndpoint installs a client that answers the n-th request with
// replies[n]; once the script runs out the last reply repeats. It records each
// request body and is safe for concurrent callers.
func scriptThinkingEndpoint(t *testing.T, replies ...thinkingReply) func() []string {
	t.Helper()
	orig := openAIHTTPClient
	t.Cleanup(func() { openAIHTTPClient = orig })
	var mu sync.Mutex
	var bodies []string
	openAIHTTPClient = &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		raw, _ := io.ReadAll(req.Body)
		mu.Lock()
		n := len(bodies)
		bodies = append(bodies, string(raw))
		mu.Unlock()
		if n >= len(replies) {
			n = len(replies) - 1
		}
		return &http.Response{StatusCode: replies[n].status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(replies[n].body)), Request: req}, nil
	})}
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), bodies...)
	}
}

// thinkingPaths are the four request paths that send reasoning effort. Each
// returns the assistant text so success and failure can be compared.
func thinkingPaths() []struct {
	name     string
	protocol string
	ok       thinkingReply
	call     func(cfg Config) (string, error)
} {
	chat := func(cfg Config) (string, error) {
		resp, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
		if err != nil {
			return "", err
		}
		return resp.Content, nil
	}
	stream := func(cfg Config) (string, error) {
		ch, err := callOpenAIStream(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
		if err != nil {
			return "", err
		}
		var out strings.Builder
		for chunk := range ch {
			if chunk.Err != nil {
				return "", chunk.Err
			}
			out.WriteString(chunk.Content)
		}
		return out.String(), nil
	}
	return []struct {
		name     string
		protocol string
		ok       thinkingReply
		call     func(cfg Config) (string, error)
	}{
		{"chat", "", thinkingReply{200, `{"choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`}, chat},
		{"chat stream", "", thinkingReply{200, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":\"\"}]}\n\ndata: [DONE]\n\n"}, stream},
		{"responses", "responses", thinkingReply{200, `{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`}, chat},
		{"responses stream", "responses", thinkingReply{200, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"done\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n"}, stream},
	}
}

func thinkingConfig(protocol, model, effort string) Config {
	return Config{LlmProvider: LlmProvider{
		BaseURL:         "https://api.example.com/v1",
		APIKey:          "sk-test",
		Model:           model,
		Protocol:        protocol,
		ReasoningEffort: effort,
	}}
}

func TestThinkingDisabledRetryOnEveryPath(t *testing.T) {
	for _, path := range thinkingPaths() {
		t.Run(path.name, func(t *testing.T) {
			resetThinkingDisabledMemo(t)
			bodies := scriptThinkingEndpoint(t, thinkingReply{400, thinkingDisabledRejection}, path.ok)
			got, err := path.call(thinkingConfig(path.protocol, "m-retry", "none"))
			if err != nil || got != "done" {
				t.Fatalf("got %q, %v", got, err)
			}
			sent := bodies()
			if len(sent) != 2 || !strings.Contains(sent[0], `effort":"none"`) || !strings.Contains(sent[1], `effort":"low"`) {
				t.Fatalf("requests %v", sent)
			}
		})
	}
}

func TestThinkingDisabledRetryHappensOnceWhenRetryAlsoFails(t *testing.T) {
	for _, path := range thinkingPaths() {
		t.Run(path.name, func(t *testing.T) {
			resetThinkingDisabledMemo(t)
			bodies := scriptThinkingEndpoint(t, thinkingReply{400, thinkingDisabledRejection})
			_, err := path.call(thinkingConfig(path.protocol, "m-twice", "none"))
			if err == nil || !strings.Contains(err.Error(), "API error 400") {
				t.Fatalf("want the endpoint's 400, got %v", err)
			}
			if sent := bodies(); len(sent) != 2 || !strings.Contains(sent[1], `effort":"low"`) {
				t.Fatalf("want exactly one retry at low, got %v", sent)
			}
		})
	}
}

func TestThinkingDisabledRetryIgnoresOtherErrors(t *testing.T) {
	replies := map[string]thinkingReply{
		"other 400":                    {400, `{"error":{"message":"Unsupported parameter: reasoning_effort"}}`},
		"matching text but status 500": {500, thinkingDisabledRejection},
	}
	for _, path := range thinkingPaths() {
		for name, reply := range replies {
			t.Run(path.name+"/"+name, func(t *testing.T) {
				resetThinkingDisabledMemo(t)
				bodies := scriptThinkingEndpoint(t, reply)
				_, err := path.call(thinkingConfig(path.protocol, "m-other", "none"))
				if err == nil || !strings.Contains(err.Error(), "API error") {
					t.Fatalf("want an API error, got %v", err)
				}
				if sent := bodies(); len(sent) != 1 {
					t.Fatalf("want a single request, got %v", sent)
				}
			})
		}
	}
}

// minimal is its own valid effort; only none is rewritten.
func TestThinkingDisabledRetryLeavesMinimalAlone(t *testing.T) {
	for _, path := range thinkingPaths() {
		t.Run(path.name, func(t *testing.T) {
			resetThinkingDisabledMemo(t)
			bodies := scriptThinkingEndpoint(t, thinkingReply{400, thinkingDisabledRejection})
			_, err := path.call(thinkingConfig(path.protocol, "m-minimal", "minimal"))
			if err == nil {
				t.Fatal("want the endpoint's 400")
			}
			if sent := bodies(); len(sent) != 1 || !strings.Contains(sent[0], `effort":"minimal"`) {
				t.Fatalf("want one request at minimal, got %v", sent)
			}
		})
	}
}

func TestThinkingDisabledRejectionIsRemembered(t *testing.T) {
	for _, path := range thinkingPaths() {
		t.Run(path.name, func(t *testing.T) {
			resetThinkingDisabledMemo(t)
			bodies := scriptThinkingEndpoint(t, thinkingReply{400, thinkingDisabledRejection}, path.ok)
			cfg := thinkingConfig(path.protocol, "m-memo", "none")
			for i := 0; i < 2; i++ {
				if got, err := path.call(cfg); err != nil || got != "done" {
					t.Fatalf("call %d: %q, %v", i, got, err)
				}
			}
			sent := bodies()
			if len(sent) != 3 || !strings.Contains(sent[2], `effort":"low"`) {
				t.Fatalf("second call should go straight to low, got %v", sent)
			}
			// Another model on the same endpoint has not been rejected.
			other := thinkingConfig(path.protocol, "m-memo-other", "none")
			bodies = scriptThinkingEndpoint(t, path.ok)
			if _, err := path.call(other); err != nil {
				t.Fatal(err)
			}
			if sent := bodies(); len(sent) != 1 || !strings.Contains(sent[0], `effort":"none"`) {
				t.Fatalf("a different model must still start at none, got %v", sent)
			}
		})
	}
}

func TestThinkingDisabledMemoIsConcurrencySafe(t *testing.T) {
	resetThinkingDisabledMemo(t)
	var mu sync.Mutex
	var sent []string
	orig := openAIHTTPClient
	t.Cleanup(func() { openAIHTTPClient = orig })
	openAIHTTPClient = &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		raw, _ := io.ReadAll(req.Body)
		mu.Lock()
		sent = append(sent, string(raw))
		mu.Unlock()
		if strings.Contains(string(raw), `"reasoning_effort":"none"`) {
			return &http.Response{StatusCode: 400, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(thinkingDisabledRejection)), Request: req}, nil
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(thinkingPaths()[0].ok.body)), Request: req}, nil
	})}
	cfg := thinkingConfig("", "m-concurrent", "none")
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{}); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	mu.Lock()
	before := len(sent)
	mu.Unlock()
	if _, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sent) != before+1 || !strings.Contains(sent[len(sent)-1], `"reasoning_effort":"low"`) {
		t.Fatalf("request after the burst should start at low: %v", sent[before:])
	}
}

func TestCallOpenAIKeepsNoneWhenEndpointAcceptsIt(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var body string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			body = string(bodyBytes)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL:         "https://api.deepseek.com/v1",
			APIKey:          "sk-test",
			Model:           "deepseek-v4-flash",
			ReasoningEffort: "none",
		},
	}
	if _, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{}); err != nil {
		t.Fatalf("callOpenAI returned error: %v", err)
	}
	if !strings.Contains(body, `"reasoning_effort":"none"`) {
		t.Fatalf("accepted endpoint should still receive none, got %s", body)
	}
}

func TestCallOpenAIOmitsUnsetReasoningEffort(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() {
		openAIHTTPClient = orig
	})

	var body string
	openAIHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			bodyBytes, _ := io.ReadAll(req.Body)
			body = string(bodyBytes)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)),
				Request:    req,
			}, nil
		}),
	}

	cfg := Config{
		LlmProvider: LlmProvider{
			BaseURL: "https://api.example.com/v1",
			APIKey:  "sk-test",
			Model:   "deepseek-v4-flash",
		},
	}
	if _, err := callOpenAI(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{}); err != nil {
		t.Fatalf("callOpenAI returned error: %v", err)
	}
	if strings.Contains(body, "reasoning_effort") {
		t.Fatalf("unset effort should be omitted, got %s", body)
	}
}

func TestConvertOpenAIUsageSupportsTerraCacheAliases(t *testing.T) {
	usage := &openaiUsage{
		PromptTokens:         1000,
		CompletionTokens:     50,
		TotalTokens:          1050,
		CachedInputTokens:    250,
		CacheReadInputTokens: 300,
		PromptTokensDetails: &struct {
			CachedTokens         int `json:"cached_tokens,omitempty"`
			CachedInputTokens    int `json:"cached_input_tokens,omitempty"`
			CacheReadInputTokens int `json:"cache_read_input_tokens,omitempty"`
			CacheReadTokens      int `json:"cache_read_tokens,omitempty"`
			PromptCacheHitTokens int `json:"prompt_cache_hit_tokens,omitempty"`
			TextTokens           int `json:"text_tokens,omitempty"`
			AudioTokens          int `json:"audio_tokens,omitempty"`
			ImageTokens          int `json:"image_tokens,omitempty"`
		}{CacheReadTokens: 800},
	}
	converted := convertOpenAIUsage(usage)
	if converted == nil || converted.CachedPromptTokens != 800 {
		t.Fatalf("cached prompt tokens = %#v, want 800", converted)
	}
}

func TestRetryWithStreamPreservesFinalUsage(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() { openAIHTTPClient = orig })
	openAIHTTPClient = &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		sse := strings.Join([]string{
			`data: {"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":""}]}`,
			`data: {"choices":[],"usage":{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000,"cached_input_tokens":600}}`,
			`data: {"choices":[],"usage":{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000}}`,
			`data: [DONE]`,
			"",
		}, "\n")
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(sse)), Request: req}, nil
	})}
	cfg := Config{LlmProvider: LlmProvider{BaseURL: "https://api.openai.com/v1", APIKey: "sk-test", Model: "gpt-5.6-terra"}}
	resp, err := retryWithStream(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
	if err != nil {
		t.Fatalf("retryWithStream: %v", err)
	}
	if resp.Usage == nil || resp.Usage.CachedPromptTokens != 600 || resp.TokensUsed != 1000 {
		t.Fatalf("unexpected retry usage: %#v tokens=%d", resp.Usage, resp.TokensUsed)
	}
}

func TestOpenAIStreamsPreserveReasoningDeltaWhitespaceAndRepeats(t *testing.T) {
	orig := openAIHTTPClient
	t.Cleanup(func() { openAIHTTPClient = orig })

	t.Run("chat_completions", func(t *testing.T) {
		openAIHTTPClient = &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			sse := strings.Join([]string{
				`data: {"choices":[{"index":0,"delta":{"reasoning_content":"First"},"finish_reason":""}]}`,
				`data: {"choices":[{"index":0,"delta":{"reasoning_content":" line"},"finish_reason":""}]}`,
				`data: {"choices":[{"index":0,"delta":{"reasoning_content":"\n\n- step"},"finish_reason":""}]}`,
				`data: {"choices":[{"index":0,"delta":{"reasoning_content":"哈哈"},"finish_reason":""}]}`,
				`data: {"choices":[{"index":0,"delta":{"reasoning_content":"哈哈"},"finish_reason":""}]}`,
				`data: {"choices":[{"index":0,"delta":{"content":"done"},"finish_reason":"stop"}]}`,
				`data: [DONE]`,
				"",
			}, "\n")
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(sse)), Request: req}, nil
		})}

		cfg := Config{LlmProvider: LlmProvider{BaseURL: "https://api.openai.com/v1", APIKey: "sk-test", Model: "gpt-5.4-mini"}}
		ch, err := callOpenAIStream(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
		if err != nil {
			t.Fatalf("callOpenAIStream error = %v", err)
		}
		var deltas []string
		for chunk := range ch {
			if chunk.Err != nil {
				t.Fatalf("unexpected chunk err: %v", chunk.Err)
			}
			if chunk.ReasoningContent != "" {
				deltas = append(deltas, chunk.ReasoningContent)
			}
		}
		want := []string{"First", " line", "\n\n- step", "哈哈", "哈哈"}
		if strings.Join(deltas, "") != "First line\n\n- step哈哈哈哈" || len(deltas) != len(want) {
			t.Fatalf("chat completions reasoning deltas = %#v, want %#v", deltas, want)
		}
	})

	t.Run("responses_api", func(t *testing.T) {
		openAIHTTPClient = &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			sse := strings.Join([]string{
				`event: response.reasoning_summary_text.delta`,
				`data: {"type":"response.reasoning_summary_text.delta","delta":"Plan"}`,
				``,
				`event: response.reasoning_summary_text.delta`,
				`data: {"type":"response.reasoning_summary_text.delta","delta":" next"}`,
				``,
				`event: response.reasoning_summary_text.delta`,
				`data: {"type":"response.reasoning_summary_text.delta","delta":"\n\n  * detail"}`,
				``,
				`event: response.completed`,
				`data: {"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[]}}`,
				``,
			}, "\n")
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(sse)), Request: req}, nil
		})}

		cfg := Config{LlmProvider: LlmProvider{BaseURL: "https://api.openai.com/v1", APIKey: "sk-test", Model: "gpt-5.4", Protocol: "openai_responses"}}
		ch, err := callOpenAIResponsesStream(context.Background(), cfg, []Message{{Role: "user", Content: "hi"}}, CallOptions{})
		if err != nil {
			t.Fatalf("callOpenAIResponsesStream error = %v", err)
		}
		var got strings.Builder
		for chunk := range ch {
			if chunk.Err != nil {
				t.Fatalf("unexpected chunk err: %v", chunk.Err)
			}
			got.WriteString(chunk.ReasoningContent)
		}
		if got.String() != "Plan next\n\n  * detail" {
			t.Fatalf("responses reasoning = %q, want %q", got.String(), "Plan next\n\n  * detail")
		}
	})
}
