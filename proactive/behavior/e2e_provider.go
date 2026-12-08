package behavior

import (
	"context"
	"encoding/json"
	"os"
	"sync"

	"github.com/yurika0211/luckyagent-runtime/provider"
)

// RecordingFileProvider is the CI acceptance model. It writes one JSON line
// per Chat call and returns a proposal whose evidence quotes the prompt.
// It does not call a remote provider and does not read production config.
type RecordingFileProvider struct {
	Path  string
	mu    sync.Mutex
	calls int
	usage int
	seen  bool
}

func (p *RecordingFileProvider) Name() string { return "behavior-e2e" }

func (p *RecordingFileProvider) Chat(_ context.Context, messages []provider.Message) (*provider.Response, error) {
	p.mu.Lock()
	p.calls++
	p.usage = 3
	p.seen = true
	content := ""
	if len(messages) > 0 {
		content = messages[0].Content
	}
	record := map[string]any{"call": p.calls, "content": content}
	line, _ := json.Marshal(record)
	p.mu.Unlock()
	if p.Path != "" {
		f, err := os.OpenFile(p.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err == nil {
			_, _ = f.Write(append(line, '\n'))
			_ = f.Close()
		}
	}
	body := `{"project":"desktop","goal":"notice own focus","question":"which window was focused","confidence":0.9,"evidence":["LuckyAgent window focused"],"acceptance_criteria":["proposal quotes the summary"]}`
	return &provider.Response{Content: body, Model: "behavior-e2e", TokensUsed: 3, Usage: &provider.UsageDetails{TotalTokens: 3}}, nil
}

func (p *RecordingFileProvider) ChatStream(context.Context, []provider.Message) (<-chan provider.StreamChunk, error) {
	return nil, nil
}

func (p *RecordingFileProvider) Validate() error { return nil }

func (p *RecordingFileProvider) LastTokenUsage() (int, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.usage, p.seen
}
