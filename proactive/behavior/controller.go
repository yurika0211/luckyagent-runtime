package behavior

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/yurika0211/luckyagent-runtime/provider"
)

// ContextLine is one recent session line the model may see. The caller
// redacts it before Run. This package does not read the session store.
type ContextLine struct {
	Role string
	Text string
}

// ContextSource supplies recent redacted lines for one scope. A nil source
// sends no session context.
type ContextSource interface {
	Recent(ctx context.Context, scopeID string, limit int) ([]ContextLine, error)
}

// Controller seals full batches and publishes them through the production
// provider. Cancel stops the loop. Close stops it and closes the store.
type Controller struct {
	store    *Store
	settings Settings
	model    Model
	context  ContextSource
	upload   bool
	scopeID  string
	now      func() time.Time

	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	running bool
}

// NewController requires a store, a model, and settings that pass Validate.
func NewController(store *Store, settings Settings, model Model, source ContextSource, upload bool, scopeID string) (*Controller, error) {
	if store == nil {
		return nil, fmt.Errorf("behavior: controller store is required")
	}
	if model == nil {
		return nil, fmt.Errorf("behavior: controller model is required")
	}
	if err := settings.Validate(); err != nil {
		return nil, err
	}
	if !settings.LoopRuns() {
		return nil, fmt.Errorf("behavior: controller requires enabled settings")
	}
	scopeID = strings.TrimSpace(scopeID)
	if scopeID == "" {
		return nil, fmt.Errorf("behavior: controller scope_id is required")
	}
	return &Controller{
		store: store, settings: settings, model: model, context: source,
		upload: upload, scopeID: scopeID, now: func() time.Time { return time.Now().UTC() },
	}, nil
}

// Start launches one loop. A second Start while the loop is running returns
// an error. Stop and Close cancel it.
func (c *Controller) Start(parent context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.running {
		return fmt.Errorf("behavior: controller is already running")
	}
	ctx, cancel := context.WithCancel(parent)
	c.cancel = cancel
	c.done = make(chan struct{})
	c.running = true
	go c.loop(ctx)
	return nil
}

// Stop cancels the loop and waits for it to leave Run.
func (c *Controller) Stop() {
	c.mu.Lock()
	cancel, done, running := c.cancel, c.done, c.running
	c.mu.Unlock()
	if !running {
		return
	}
	cancel()
	<-done
}

// Close stops the loop and closes the store.
func (c *Controller) Close() error {
	c.Stop()
	return c.store.Close()
}

func (c *Controller) loop(ctx context.Context) {
	defer func() {
		c.mu.Lock()
		c.running = false
		close(c.done)
		c.mu.Unlock()
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if err := c.RunOnce(ctx); err != nil && ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// RunOnce seals one full batch when enough events exist, then publishes every
// sealed batch once. An empty buffer does not call the model.
func (c *Controller) RunOnce(ctx context.Context) error {
	now := c.now()
	n := *c.settings.BatchSize
	if _, err := c.store.Seal(ctx, c.scopeID, n, now); err != nil && !isNotEnough(err) {
		return err
	}
	batches, err := c.store.SealedBatches(ctx, c.scopeID)
	if err != nil {
		return err
	}
	if len(batches) == 0 {
		return nil
	}
	for _, batch := range batches {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		recovered, err := c.store.RecoverProcessing(ctx, batch.BatchID, now.Add(-2*time.Minute))
		if err != nil {
			return err
		}
		_ = recovered
		grant := Grant{UploadEnabled: c.upload, Now: c.now}
		if _, err := c.store.Publish(ctx, grant, c.model, batch, now); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	return nil
}

func isNotEnough(err error) bool {
	_, ok := err.(ErrNotEnoughEvents)
	return ok
}

// SealedBatches lists sealed batches for the scope in seq order.
func (s *Store) SealedBatches(ctx context.Context, scopeID string) ([]BehaviorBatch, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT seq FROM behavior_batches
		WHERE scope_id = ? AND state = ?
		ORDER BY seq`, scopeID, BatchSealed)
	if err != nil {
		return nil, err
	}
	var seqs []uint64
	for rows.Next() {
		var seq uint64
		if err := rows.Scan(&seq); err != nil {
			_ = rows.Close()
			return nil, err
		}
		seqs = append(seqs, seq)
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil {
		return nil, err
	}
	var out []BehaviorBatch
	for _, seq := range seqs {
		batch, ok, err := s.BatchBySeq(ctx, scopeID, seq)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, batch)
		}
	}
	return out, nil
}

// ProviderModel calls the production Provider.Chat. The prompt contains the
// sanitized event summaries and the recent context lines. It does not send
// event ids as the only input.
type ProviderModel struct {
	Provider      provider.Provider
	Store         *Store
	Context       ContextSource
	IntentValid   time.Duration
	ObservedUntil time.Time
	// LastInput is the last prompt sent. Tests read it after Recognize.
	LastInput string
	LastRaw   string
}

func (m *ProviderModel) Recognize(ctx context.Context, batch BehaviorBatch) (IntentSnapshot, error) {
	if m.Provider == nil || m.Store == nil {
		return IntentSnapshot{}, fmt.Errorf("behavior: provider model is incomplete")
	}
	summaries, err := m.Store.BatchSummaries(ctx, batch.BatchID)
	if err != nil {
		return IntentSnapshot{}, err
	}
	var lines []ContextLine
	if m.Context != nil {
		lines, err = m.Context.Recent(ctx, batch.ScopeID, 8)
		if err != nil {
			return IntentSnapshot{}, err
		}
	}
	prompt := buildPrompt(batch, summaries, lines)
	m.LastInput = prompt
	resp, err := m.Provider.Chat(ctx, []provider.Message{{Role: "user", Content: prompt}})
	if err != nil {
		return IntentSnapshot{}, err
	}
	m.LastRaw = resp.Content
	return parseModelContent(resp.Content, m.IntentValid, m.ObservedUntil)
}

// BatchSummaries reads the stored sanitized summaries for one batch, in order.
func (s *Store) BatchSummaries(ctx context.Context, batchID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT e.summary FROM behavior_batch_events b
		JOIN behavior_events e ON e.event_id = b.event_id
		WHERE b.batch_id = ?
		ORDER BY b.position`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var summary string
		if err := rows.Scan(&summary); err != nil {
			return nil, err
		}
		out = append(out, summary)
	}
	return out, rows.Err()
}

func stringOrList(raw json.RawMessage) []string {
	raw = json.RawMessage(strings.TrimSpace(string(raw)))
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		return list
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil && strings.TrimSpace(text) != "" {
		return []string{text}
	}
	return nil
}

func buildPrompt(batch BehaviorBatch, summaries []string, lines []ContextLine) string {
	var b strings.Builder
	b.WriteString("Read the sanitized behavior summaries and recent context. ")
	b.WriteString("Reply with one JSON object: project, goal, question, confidence, evidence, acceptance_criteria. ")
	b.WriteString("evidence must quote the summaries. Do not invent secrets.\n")
	b.WriteString("source: " + batch.Source + "\n")
	b.WriteString("summaries:\n")
	for _, summary := range summaries {
		b.WriteString("- " + summary + "\n")
	}
	if len(lines) > 0 {
		b.WriteString("recent context:\n")
		for _, line := range lines {
			b.WriteString("- " + line.Role + ": " + line.Text + "\n")
		}
	}
	return b.String()
}

func parseModelContent(content string, valid time.Duration, observed time.Time) (IntentSnapshot, error) {
	content = strings.TrimSpace(content)
	start := strings.Index(content, "{")
	end := strings.LastIndex(content, "}")
	if start < 0 || end < start {
		return IntentSnapshot{}, fmt.Errorf("behavior: model content has no JSON object")
	}
	var wire struct {
		Project            string          `json:"project"`
		Goal               string          `json:"goal"`
		Question           string          `json:"question"`
		Confidence         float64         `json:"confidence"`
		Evidence           json.RawMessage `json:"evidence"`
		AcceptanceCriteria json.RawMessage `json:"acceptance_criteria"`
		Unknown            bool            `json:"unknown"`
	}
	if err := json.Unmarshal([]byte(content[start:end+1]), &wire); err != nil {
		return IntentSnapshot{}, err
	}
	evidence := stringOrList(wire.Evidence)
	acceptance := stringOrList(wire.AcceptanceCriteria)
	if observed.IsZero() {
		observed = time.Now().UTC()
	}
	if valid <= 0 {
		return IntentSnapshot{}, fmt.Errorf("behavior: intent validity is required")
	}
	return IntentSnapshot{
		SnapshotID:    uuid.NewString(),
		ObservedUntil: observed,
		ValidUntil:    observed.Add(valid),
		Intents: []Intent{{
			Project: wire.Project, Goal: wire.Goal, Question: wire.Question,
			Confidence: wire.Confidence, Evidence: evidence,
			AcceptanceCriteria: acceptance, Unknown: wire.Unknown,
		}},
	}, nil
}
