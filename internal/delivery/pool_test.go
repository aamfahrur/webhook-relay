package delivery_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aamfahrur/webhook-relay/internal/delivery"
	"github.com/aamfahrur/webhook-relay/internal/metrics"
	"github.com/aamfahrur/webhook-relay/internal/store"
)

// memQueue hands out the queued jobs and reports results on a channel.
type memQueue struct {
	jobs    chan *store.Job
	results chan store.Result
}

func (q *memQueue) Claim(context.Context, time.Duration) (*store.Job, error) {
	select {
	case j := <-q.jobs:
		return j, nil
	default:
		return nil, nil
	}
}

func (q *memQueue) Finish(ctx context.Context, _ *store.Job, r store.Result) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.results <- r
	return nil
}

func start(t *testing.T, j *store.Job, timeout time.Duration) (q *memQueue, stop context.CancelFunc, done chan struct{}) {
	t.Helper()
	q = &memQueue{jobs: make(chan *store.Job, 1), results: make(chan store.Result, 1)}
	q.jobs <- j
	ctx, cancel := context.WithCancel(context.Background())
	done = make(chan struct{})
	p := delivery.NewPool(q, slog.New(slog.DiscardHandler), metrics.New(), delivery.Config{
		Workers: 1, Timeout: timeout, MaxAttempts: 3, RetryBase: time.Minute, RetryMax: time.Hour,
	})
	go func() { defer close(done); p.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return q, cancel, done
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
		panic("unreachable")
	}
}

func TestForwardsRequestUnchanged(t *testing.T) {
	body := []byte("{ \"spacing\":  \"matters\" }\x00\xff")
	got := make(chan *http.Request, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(b))
		got <- r
	}))
	t.Cleanup(target.Close)

	q, _, _ := start(t, &store.Job{EventID: "evt_1", TargetURL: target.URL + "/hook?key=1", Payload: store.Payload{
		Headers: http.Header{"X-Hub-Signature-256": {"sha256=abc"}}, RawQuery: "a=2", Body: body,
	}}, time.Second)

	r := wait(t, got)
	b, _ := io.ReadAll(r.Body)
	if !bytes.Equal(b, body) {
		t.Errorf("body = %q, want %q", b, body)
	}
	if r.Method != http.MethodPost || r.URL.String() != "/hook?key=1&a=2" {
		t.Errorf("request = %s %s", r.Method, r.URL)
	}
	if v := r.Header.Get("X-Hub-Signature-256"); v != "sha256=abc" {
		t.Errorf("signature header = %q", v)
	}
	if v := r.Header.Get("X-Relay-Event-Id"); v != "evt_1" {
		t.Errorf("event ID header = %q", v)
	}
	if res := wait(t, q.results); res.Err != nil || res.Status != 200 {
		t.Errorf("result = %+v", res)
	}
}

func TestFailures(t *testing.T) {
	tests := []struct {
		name       string
		handler    http.HandlerFunc
		wantStatus int
	}{
		{"server error", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }, 500},
		{"redirect is not followed", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/other", http.StatusFound) }, 302},
		{"timeout", func(_ http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body) // needed for the server to notice the disconnect
			<-r.Context().Done()
		}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := httptest.NewServer(tt.handler)
			t.Cleanup(target.Close)
			q, _, _ := start(t, &store.Job{TargetURL: target.URL}, 200*time.Millisecond)
			if res := wait(t, q.results); res.Err == nil || res.Status != tt.wantStatus {
				t.Errorf("result = %+v, want an error with status %d", res, tt.wantStatus)
			}
		})
	}
}

func TestRetriesUntilAttemptsRunOut(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
	t.Cleanup(target.Close)
	for _, tt := range []struct {
		name      string
		job       store.Job
		wantRetry bool
	}{
		{"tries left", store.Job{Attempt: 2, Try: 2}, true},
		{"last try", store.Job{Attempt: 3, Try: 3}, false},
		{"replay has a fresh budget", store.Job{Attempt: 4, Try: 1}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.job.TargetURL = target.URL
			q, _, _ := start(t, &tt.job, time.Second)
			if res := wait(t, q.results); (res.RetryIn > 0) != tt.wantRetry {
				t.Errorf("RetryIn = %v, want retry: %v", res.RetryIn, tt.wantRetry)
			}
		})
	}
}

func TestShutdownWaitsForInFlightDelivery(t *testing.T) {
	arrived, release := make(chan struct{}), make(chan struct{})
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(arrived)
		<-release
	}))
	t.Cleanup(target.Close)

	q, stop, done := start(t, &store.Job{TargetURL: target.URL}, 5*time.Second)
	wait(t, arrived)
	stop()
	select {
	case <-done:
		t.Error("pool stopped before the delivery finished")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	wait(t, done)
	if res := wait(t, q.results); res.Err != nil {
		t.Errorf("in-flight delivery failed: %v", res.Err)
	}
}
