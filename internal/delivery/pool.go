// Package delivery forwards stored events to their targets.
package delivery

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/aamfahrur/webhook-relay/internal/metrics"
	"github.com/aamfahrur/webhook-relay/internal/store"
)

const (
	pollInterval = time.Second
	dbTimeout    = 5 * time.Second
	// leaseMargin is how much longer than the HTTP timeout a claim lasts, so a
	// slow but healthy worker never loses its event.
	leaseMargin = 30 * time.Second
)

type Queue interface {
	Claim(ctx context.Context, lease time.Duration) (*store.Job, error)
	Finish(ctx context.Context, j *store.Job, r store.Result) error
}

type Config struct {
	Workers     int
	Timeout     time.Duration // for one delivery
	MaxAttempts int           // before an event is marked failed
	RetryBase   time.Duration // delay before the first retry; doubles each time
	RetryMax    time.Duration // upper bound for the delay
}

type Pool struct {
	queue   Queue
	log     *slog.Logger
	metrics *metrics.Metrics
	cfg     Config
	client  *http.Client
	wake    chan struct{}
}

func NewPool(q Queue, log *slog.Logger, m *metrics.Metrics, cfg Config) *Pool {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = cfg.Workers
	return &Pool{
		queue: q, log: log, metrics: m, cfg: cfg,
		client: &http.Client{
			Transport: transport,
			Timeout:   cfg.Timeout,
			// Following a redirect could turn the POST into a GET and lose the body.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		wake: make(chan struct{}, cfg.Workers),
	}
}

// Notify wakes an idle worker. It never blocks. Polling picks up anything a
// dropped notification misses.
func (p *Pool) Notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Run delivers events until ctx is cancelled, then waits for deliveries in
// flight to finish.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range p.cfg.Workers {
		wg.Go(func() { p.work(ctx) })
	}
	wg.Wait()
}

func (p *Pool) work(ctx context.Context) {
	for ctx.Err() == nil {
		job, err := p.queue.Claim(ctx, p.cfg.Timeout+leaseMargin)
		if err != nil && ctx.Err() == nil {
			p.log.Error("claim failed", "error", err)
		}
		if job != nil {
			// Shutdown must not abort a request the target may already be processing.
			p.process(context.WithoutCancel(ctx), job)
			continue
		}
		select {
		case <-ctx.Done():
		case <-p.wake:
		case <-time.After(pollInterval):
		}
	}
}

func (p *Pool) process(ctx context.Context, j *store.Job) {
	start := time.Now()
	res := p.send(ctx, j)
	if res.Err != nil && j.Try < p.cfg.MaxAttempts {
		res.RetryIn = backoff(j.Try, p.cfg.RetryBase, p.cfg.RetryMax)
	}
	elapsed := time.Since(start)
	log := p.log.With("event_id", j.EventID, "attempt", j.Attempt, "status", res.Status, "duration_ms", elapsed.Milliseconds())
	switch {
	case res.Err == nil:
		p.metrics.Attempt("delivered", elapsed)
		log.Info("delivered")
	case res.RetryIn > 0:
		p.metrics.Attempt("retry", elapsed)
		log.Warn("delivery failed, will retry", "error", res.Err, "retry_in", res.RetryIn.String())
	default:
		p.metrics.Attempt("failed", elapsed)
		log.Error("delivery failed for good", "error", res.Err)
	}

	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	if err := p.queue.Finish(ctx, j, res); err != nil {
		// The lease will expire and the event will be sent again.
		log.Error("could not record result", "error", err)
	}
}

func (p *Pool) send(ctx context.Context, j *store.Job) store.Result {
	target, err := url.Parse(j.TargetURL)
	if err != nil {
		return store.Result{Err: err}
	}
	if j.RawQuery != "" {
		if target.RawQuery != "" {
			target.RawQuery += "&"
		}
		target.RawQuery += j.RawQuery
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(j.Body))
	if err != nil {
		return store.Result{Err: err}
	}
	if j.Headers != nil {
		req.Header = j.Headers.Clone()
	}
	// Delivery is at-least-once, so receivers need an ID to deduplicate on.
	req.Header.Set("X-Relay-Event-Id", j.EventID)

	resp, err := p.client.Do(req)
	if err != nil {
		return store.Result{Err: err}
	}
	defer resp.Body.Close()
	_, _ = io.CopyN(io.Discard, resp.Body, 64<<10) // lets the connection be reused
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return store.Result{Status: resp.StatusCode, Err: fmt.Errorf("target returned %s", resp.Status)}
	}
	return store.Result{Status: resp.StatusCode}
}
