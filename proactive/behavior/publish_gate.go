package behavior

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/yurika0211/luckyagent-runtime/provider"
)

// PublishStats are process-local counters for this controller. Skips count
// scheduling passes, not batches. HTTPAttempts covers instrumented providers.
type PublishStats struct {
	Sealed, Considered, ModelCalls, HTTPAttempts, Skipped, Backoffs, Probes, Recoveries, Published uint64
}

func (c *Controller) PublishStats() PublishStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

type publishGate struct {
	owner, reason string
	failures      int
	next          int64
}

// A lease coordinates controllers using separate handles to the same file.
// The lease, like a processing claim, is recoverable after a crashed worker.
func (c *Controller) admit(ctx context.Context, now time.Time) (publishGate, bool, error) {
	var g publishGate
	var held int64
	err := c.store.db.QueryRowContext(ctx, `SELECT reason, failures, retry_ns, lease_ns
 FROM behavior_publish_gate WHERE scope_id=?`, c.scopeID).Scan(&g.reason, &g.failures, &g.next, &held)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return g, false, err
	}
	if held > now.UnixNano() || g.next > now.UnixNano() {
		c.skipPublish(now, g.reason)
		return g, false, nil
	}
	// No write for idle scopes. RecoverStaleProcessing runs before admission.
	var ready bool
	if err := c.store.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM behavior_batches WHERE scope_id=? AND state=?)`, c.scopeID, BatchSealed).Scan(&ready); err != nil || !ready {
		return g, false, err
	}
	g.owner = uuid.NewString()
	err = c.store.db.QueryRowContext(ctx, `INSERT INTO behavior_publish_gate(scope_id,owner,lease_ns) VALUES(?,?,?)
 ON CONFLICT(scope_id) DO UPDATE SET owner=excluded.owner, lease_ns=excluded.lease_ns
 WHERE lease_ns<=? AND retry_ns<=?
 RETURNING reason,failures,retry_ns`, c.scopeID, g.owner, now.Add(2*time.Minute).UnixNano(), now.UnixNano(), now.UnixNano()).Scan(&g.reason, &g.failures, &g.next)
	if errors.Is(err, sql.ErrNoRows) {
		c.skipPublish(now, g.reason)
		return g, false, nil
	}
	return g, err == nil, err
}

func (c *Controller) skipPublish(now time.Time, reason string) {
	c.mu.Lock()
	c.stats.Skipped++
	c.suppressed++
	if c.lastSummary.IsZero() {
		c.lastSummary = now
	}
	if now.Sub(c.lastSummary) < 5*time.Minute {
		c.mu.Unlock()
		return
	}
	count := c.suppressed
	c.lastSummary = now
	c.suppressed = 0
	c.mu.Unlock()
	slog.Info("behavior publish skips", "reason", reason, "passes", count)
}

func (c *Controller) finishGate(ctx context.Context, g publishGate) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	result, err := c.store.db.ExecContext(cleanup, `UPDATE behavior_publish_gate SET reason=?, failures=?, retry_ns=?, owner='',lease_ns=0 WHERE scope_id=? AND owner=?`, g.reason, g.failures, g.next, c.scopeID, g.owner)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return errors.New("behavior: publish lease superseded")
	}
	return nil
}

func (c *Controller) block(g *publishGate, reason string, wait time.Duration) {
	now := c.now().UTC()
	changed := g.reason != reason
	if changed {
		g.failures = 0
	}
	g.reason = reason
	g.failures = min(10, g.failures+1)
	delay := min(2*time.Minute, (5*time.Second)<<(g.failures-1))
	switch reason {
	case "auth":
		delay = min(15*time.Minute, (time.Minute)<<(g.failures-1))
	case "budget":
		delay = min(time.Minute, now.Truncate(24*time.Hour).Add(24*time.Hour).Sub(now))
	case "rate":
		delay = max(wait, delay)
	}
	// Keep UTC nanosecond timestamps representable even for invalid headers.
	until := now.Add(delay)
	if until.After(time.Unix(0, 1<<63-1)) {
		until = time.Unix(0, 1<<63-1)
	}
	g.next = until.UnixNano()
	c.mu.Lock()
	c.lastErr = fmt.Errorf("behavior: publish deferred (%s)", reason)
	c.stats.Backoffs++
	if changed {
		c.lastSummary = now
		c.suppressed = 0
	}
	c.mu.Unlock()
	if changed {
		slog.Warn("behavior publish deferred", "reason", reason, "delay_ms", delay.Milliseconds())
	}
}

func (c *Controller) recovered(g *publishGate) {
	c.mu.Lock()
	c.lastErr = nil
	if g.reason != "" {
		c.stats.Recoveries++
	}
	c.mu.Unlock()
	if g.reason != "" {
		slog.Info("behavior publish resumed", "reason", g.reason)
	}
	g.reason = ""
	g.failures = 0
	g.next = 0
}

func publishFailure(err error, status int) string {
	switch status {
	case 401, 403:
		return "auth"
	case 429:
		return "rate"
	}
	// Older circuit and fallback implementations wrap fixed messages with %w.
	// Never log the original error or search response bodies for status codes.
	for e := err; e != nil; e = errors.Unwrap(e) {
		msg := e.Error()
		switch {
		case strings.HasPrefix(msg, "circuit breaker is open"), strings.HasPrefix(msg, "circuit breaker is half-open"):
			return "circuit"
		case msg == "all providers in fallback chain are unavailable":
			return "unavailable"
		case strings.HasPrefix(msg, "rate limit exceeded:"), strings.HasPrefix(msg, "API error 429:"):
			return "rate"
		case strings.HasPrefix(msg, "API error 401:"), strings.HasPrefix(msg, "API error 403:"):
			return "auth"
		}
	}
	return "provider"
}

type publishAttempt struct {
	model   Model
	started bool
	failure error
}

func (a *publishAttempt) Recognize(ctx context.Context, b BehaviorBatch) (IntentSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return IntentSnapshot{}, err
	}
	a.started = true
	result, err := a.model.Recognize(ctx, b)
	a.failure = err
	return result, err
}

// A reservation has exactly one exit, even when Publish loses the claim or
// cancellation invalidates the parent context. A charged result remains
// chargeable if the grant was withdrawn before the snapshot commit.
func (c *Controller) publishReserved(ctx context.Context, b BehaviorBatch, now time.Time, reserve, limit int, g *publishGate, remaining *int) (bool, error) {
	attempt := &publishAttempt{model: c.model}
	observed, httpStats := provider.ObserveBackgroundHTTP(ctx, g.reason != "")
	published, err := c.store.Publish(observed, Grant{UploadEnabled: true, Now: c.now}, attempt, b, now)
	attempts, status, wait := httpStats.Result()
	actual := 0
	if attempt.started && attempt.failure == nil {
		actual = -1
		if r, ok := c.model.(TokenReporter); ok {
			if used, reported := r.LastTokenUsage(); reported && used >= 0 {
				actual = used
			}
		}
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	settleErr := c.store.SettleBudget(cleanup, c.scopeID, reserve, actual, limit, now)
	c.mu.Lock()
	if attempt.started {
		*remaining--
		c.stats.ModelCalls++
		if g.reason != "" {
			c.stats.Probes++
		}
	}
	c.stats.HTTPAttempts += uint64(attempts)
	if published {
		c.stats.Published++
	}
	c.mu.Unlock()
	if settleErr != nil {
		return true, settleErr
	}
	if ctx.Err() != nil {
		return true, ctx.Err()
	}
	if err != nil {
		var rejected ErrModelRejected
		var revoked ErrGrantRevoked
		var disabled ErrUploadDisabled
		switch {
		case errors.As(err, &rejected), errors.As(err, &revoked):
			return false, nil
		case errors.As(err, &disabled):
			c.note(ErrUploadDisabled{})
			return true, nil
		case attempt.failure != nil:
			c.block(g, publishFailure(attempt.failure, status), wait)
			return true, nil
		default:
			return true, err
		}
	}
	if attempt.started {
		c.recovered(g)
	}
	if published {
		return false, c.consumeDecided(ctx, c.now())
	}
	return false, nil
}

func (c *Controller) publishReady(ctx context.Context, now time.Time) (retErr error) {
	g, owned, err := c.admit(ctx, now)
	if err != nil || !owned {
		return err
	}
	defer func() { retErr = errors.Join(retErr, c.finishGate(ctx, g)) }()
	remaining := 4
	if g.reason != "" {
		remaining = 1
	}
	upload, err := c.store.UploadEnabled(ctx, c.scopeID)
	if err != nil {
		return err
	}
	if !upload {
		c.note(ErrUploadDisabled{})
		return nil
	}
	limit := 0
	if c.settings.DailyTokenLimit != nil {
		limit = *c.settings.DailyTokenLimit
	}
	// Keep paging past revoked or concurrently claimed rows. They cannot
	// consume the only recovery probe and starve newer, authorized batches.
	var after uint64
	for remaining > 0 {
		batches, err := c.store.sealedBatches(ctx, c.scopeID, after, remaining)
		if err != nil || len(batches) == 0 {
			return err
		}
		for _, batch := range batches {
			after = batch.Seq
			if err := ctx.Err(); err != nil {
				return err
			}
			c.mu.Lock()
			c.stats.Considered++
			input, output := max(c.inputTokens, 0), c.outputLimit
			c.mu.Unlock()
			if output <= 0 {
				c.note(errors.New("behavior: output token limit is required before a model call"))
				return nil
			}
			at := c.now()
			if at.Sub(now) >= 2*time.Minute {
				return nil
			}
			if input > limit-output {
				c.block(&g, "budget", 0)
				return nil
			}
			reserve := input + output
			allowed, err := c.store.TryConsumeBudget(ctx, c.scopeID, reserve, limit, at)
			if err != nil {
				return err
			}
			if !allowed {
				c.block(&g, "budget", 0)
				return nil
			}
			stop, err := c.publishReserved(ctx, batch, at, reserve, limit, &g, &remaining)

			if err != nil || stop {
				return err
			}
		}
	}
	return nil
}
