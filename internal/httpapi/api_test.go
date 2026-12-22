package httpapi_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aamfahrur/webhook-relay/internal/delivery"
	"github.com/aamfahrur/webhook-relay/internal/httpapi"
	"github.com/aamfahrur/webhook-relay/internal/metrics"
	"github.com/aamfahrur/webhook-relay/internal/testdb"
)

const token = "test-token"

func do(h http.Handler, method, path, auth, body string, headers ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if auth != "" {
		r.Header.Set("Authorization", "Bearer "+auth)
	}
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// Every request here must be rejected before it reaches the store, which is nil.
func TestRejectsBadRequests(t *testing.T) {
	h := httpapi.New(nil, slog.New(slog.DiscardHandler), metrics.New(), token, func() {})
	tests := []struct {
		name, method, path, auth, body string
		want                           int
	}{
		{"no token", "GET", "/v1/events", "", "", 401},
		{"wrong token", "GET", "/v1/events", "nope", "", 401},
		{"malformed JSON", "POST", "/v1/endpoints", token, "{", 400},
		{"unknown field", "POST", "/v1/endpoints", token, `{"name":"a","target_url":"http://x","z":1}`, 400},
		{"blank name", "POST", "/v1/endpoints", token, `{"name":" ","target_url":"http://x"}`, 400},
		{"relative target", "POST", "/v1/endpoints", token, `{"name":"a","target_url":"/x"}`, 400},
		{"non-HTTP target", "POST", "/v1/endpoints", token, `{"name":"a","target_url":"file:///etc/passwd"}`, 400},
		{"limit too high", "GET", "/v1/events?limit=201", token, "", 400},
		{"stats without token", "GET", "/v1/stats", "", "", 401},
		{"unknown path", "GET", "/nope", "", "", 404},
		{"unknown status", "GET", "/v1/events?status=dead", token, "", 400},
		{"replay without token", "POST", "/v1/events/evt_A/replay", "", "", 401},
		{"bulk replay without token", "POST", "/v1/endpoints/ep_A/replay-failed", "", "", 401},
		{"NUL in endpoint ID", "POST", "/in/ep_%00", "", "", 404},
		{"NUL in event ID", "GET", "/v1/events/evt_%00", token, "", 404},
		{"body too large", "POST", "/in/ep_A", "", strings.Repeat("x", 1<<20+1), 413},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if w := do(h, tt.method, tt.path, tt.auth, tt.body); w.Code != tt.want {
				t.Errorf("status = %d, want %d: %s", w.Code, tt.want, w.Body)
			}
		})
	}
}

type server struct {
	http.Handler
	t       *testing.T
	metrics *metrics.Metrics
}

func newServer(t *testing.T, cfg delivery.Config) server {
	t.Helper()
	st, _ := testdb.New(t)
	log := slog.New(slog.DiscardHandler)
	m := metrics.New()
	m.WatchQueue(st.Stats)
	pool := delivery.NewPool(st, log, m, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); pool.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return server{httpapi.New(st, log, m, token, pool.Notify), t, m}
}

// call makes an admin request, checks the status and decodes the response.
func (s server) call(method, path, body string, want int, out any) {
	s.t.Helper()
	w := do(s, method, path, token, body)
	if w.Code != want {
		s.t.Fatalf("%s %s: status = %d, want %d: %s", method, path, w.Code, want, w.Body)
	}
	if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
		s.t.Fatal(err)
	}
}

type endpoint struct {
	ID         string
	IngestPath string `json:"ingest_path"`
}

type event struct {
	ID       string
	Status   string
	Attempts int
}

func (s server) register(targetURL string) (ep endpoint) {
	s.t.Helper()
	s.call("POST", "/v1/endpoints", `{"name":"demo","target_url":"`+targetURL+`"}`, 201, &ep)
	return ep
}

func (s server) waitForStatus(id, want string) (e event) {
	s.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		s.call("GET", "/v1/events/"+id, "", 200, &e)
		if e.Status == want {
			return e
		}
	}
	s.t.Fatalf("event = %+v, want status %s", e, want)
	return e
}

func TestWebhookReachesTarget(t *testing.T) {
	type delivered struct {
		body   string
		header http.Header
	}
	got := make(chan delivered, 1)
	target := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- delivered{string(b), r.Header}
	}))
	t.Cleanup(target.Close)
	s := newServer(t, delivery.Config{Workers: 2, Timeout: time.Second, MaxAttempts: 1})
	ep := s.register(target.URL)

	if w := do(s, "POST", "/in/ep_missing", "", "x"); w.Code != 404 {
		t.Errorf("unknown endpoint: status = %d, want 404", w.Code)
	}
	w := do(s, "POST", ep.IngestPath, "", `{"paid":true}`, "X-Signature", "abc", "Connection", "X-Hop", "X-Hop", "1")
	if w.Code != 202 {
		t.Fatalf("ingest: %d %s", w.Code, w.Body)
	}
	var ev event
	if err := json.Unmarshal(w.Body.Bytes(), &ev); err != nil {
		t.Fatal(err)
	}

	select {
	case d := <-got:
		if d.body != `{"paid":true}` || d.header.Get("X-Signature") != "abc" {
			t.Errorf("target got %+v", d)
		}
		if d.header.Get("X-Hop") != "" {
			t.Error("hop-by-hop header was forwarded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("webhook never arrived")
	}
	s.waitForStatus(ev.ID, "delivered")
}

func TestOutageRetryDeadLetterAndReplay(t *testing.T) {
	var up atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !up.Load() {
			w.WriteHeader(503)
		}
	}))
	t.Cleanup(target.Close)
	s := newServer(t, delivery.Config{
		Workers: 2, Timeout: time.Second, MaxAttempts: 2, RetryBase: time.Millisecond, RetryMax: time.Millisecond,
	})
	ep := s.register(target.URL)

	var ev event
	s.call("POST", ep.IngestPath, "x", 202, &ev)
	if e := s.waitForStatus(ev.ID, "failed"); e.Attempts != 2 {
		t.Errorf("attempts = %d, want 2", e.Attempts)
	}
	var dead []event
	s.call("GET", "/v1/events?status=failed", "", 200, &dead)
	if len(dead) != 1 || dead[0].ID != ev.ID {
		t.Errorf("dead letters = %+v, want the event", dead)
	}

	s.call("POST", "/v1/events/"+ev.ID+"/replay", "", 202, &ev)
	if e := s.waitForStatus(ev.ID, "failed"); e.Attempts != 4 {
		t.Errorf("attempts after replay = %d, want 4", e.Attempts)
	}

	var stats map[string]int
	s.call("GET", "/v1/stats", "", 200, &stats)
	if want := map[string]int{"pending": 0, "delivering": 0, "failed": 1}; !maps.Equal(stats, want) {
		t.Errorf("stats = %v, want %v", stats, want)
	}
	scrape := do(s.metrics.Handler(), "GET", "/metrics", "", "").Body.String()
	for _, line := range []string{
		"relay_events_received_total 1",
		`relay_delivery_attempts_total{result="retry"} 2`,
		`relay_delivery_attempts_total{result="failed"} 2`,
		"relay_delivery_duration_seconds_count 4",
		`relay_queue_events{status="failed"} 1`,
	} {
		if !strings.Contains(scrape, line+"\n") {
			t.Errorf("metrics lack %q", line)
		}
	}

	up.Store(true)
	var res struct{ Replayed int }
	s.call("POST", "/v1/endpoints/"+ep.ID+"/replay-failed", "", 202, &res)
	if res.Replayed != 1 {
		t.Errorf("replayed = %d, want 1", res.Replayed)
	}
	s.waitForStatus(ev.ID, "delivered")
}

func TestDashboardIsServed(t *testing.T) {
	h := httpapi.New(nil, slog.New(slog.DiscardHandler), metrics.New(), token, func() {})
	for path, contentType := range map[string]string{
		"/": "text/html", "/assets/app.js": "text/javascript", "/assets/style.css": "text/css",
	} {
		w := do(h, "GET", path, "", "")
		if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Type"), contentType) {
			t.Errorf("%s: %d %s", path, w.Code, w.Header().Get("Content-Type"))
		}
		if w.Header().Get("Content-Security-Policy") == "" {
			t.Errorf("%s: no Content-Security-Policy", path)
		}
	}
}
