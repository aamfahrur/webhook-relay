package store_test

import (
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/aamfahrur/webhook-relay/internal/store"
	"github.com/aamfahrur/webhook-relay/internal/testdb"
)

func enqueue(t *testing.T, st *store.Store, n int) (endpointID string) {
	t.Helper()
	ep, err := st.CreateEndpoint(t.Context(), "test", "http://example.com")
	if err != nil {
		t.Fatal(err)
	}
	for range n {
		if _, err := st.Enqueue(t.Context(), ep.ID, store.Payload{Headers: http.Header{}, Body: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	return ep.ID
}

// claim fails the test unless an event is due.
func claim(t *testing.T, st *store.Store) *store.Job {
	t.Helper()
	j, err := st.Claim(t.Context(), time.Minute)
	if err != nil || j == nil {
		t.Fatalf("claim: %v, %v; want a job", j, err)
	}
	return j
}

func finish(t *testing.T, st *store.Store, j *store.Job, r store.Result) store.Event {
	t.Helper()
	if err := st.Finish(t.Context(), j, r); err != nil {
		t.Fatal(err)
	}
	e, err := st.GetEvent(t.Context(), j.EventID)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestRetryWaitsUntilDue(t *testing.T) {
	st, db := testdb.New(t)
	enqueue(t, st, 1)
	e := finish(t, st, claim(t, st), store.Result{Status: 503, Err: errors.New("down"), RetryIn: time.Minute})
	if e.Status != "pending" || e.FinishedAt != nil {
		t.Errorf("event = %+v, want pending", e)
	}
	if j, err := st.Claim(t.Context(), time.Minute); err != nil || j != nil {
		t.Fatalf("claim before the retry is due: got %v, %v; want nil, nil", j, err)
	}
	if _, err := db.Exec(t.Context(), `UPDATE events SET due_at = now()`); err != nil {
		t.Fatal(err)
	}
	j := claim(t, st)
	if j.Attempt != 2 || j.Try != 2 {
		t.Errorf("attempt %d, try %d; want 2, 2", j.Attempt, j.Try)
	}
	if e := finish(t, st, j, store.Result{Status: 200}); e.Status != "delivered" || e.LastError != nil {
		t.Errorf("event = %+v, want delivered with no error", e)
	}
}

func TestReplay(t *testing.T) {
	st, _ := testdb.New(t)
	enqueue(t, st, 1)
	first := claim(t, st)
	if _, err := st.Replay(t.Context(), first.EventID); !errors.Is(err, store.ErrInFlight) {
		t.Errorf("replay in flight: got %v, want ErrInFlight", err)
	}
	if _, err := st.Replay(t.Context(), "evt_missing"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("replay unknown: got %v, want ErrNotFound", err)
	}
	if e := finish(t, st, first, store.Result{Err: errors.New("down")}); e.Status != "failed" {
		t.Fatalf("status = %s, want failed", e.Status)
	}
	if e, err := st.Replay(t.Context(), first.EventID); err != nil || e.Status != "pending" || e.FinishedAt != nil {
		t.Fatalf("replay: %+v, %v", e, err)
	}
	if j := claim(t, st); j.Attempt != 2 || j.Try != 1 {
		t.Errorf("attempt %d, try %d; want 2, 1", j.Attempt, j.Try)
	}
}

func TestReplayFailedOnlyTouchesItsEndpoint(t *testing.T) {
	st, _ := testdb.New(t)
	epA, epB := enqueue(t, st, 3), enqueue(t, st, 1)
	for range 4 {
		j := claim(t, st)
		finish(t, st, j, store.Result{Err: errors.New("down")})
	}
	if n, err := st.ReplayFailed(t.Context(), epA); err != nil || n != 3 {
		t.Fatalf("replayed %d, %v; want 3", n, err)
	}
	failed, err := st.ListEvents(t.Context(), "failed", 10)
	if err != nil || len(failed) != 1 || failed[0].EndpointID != epB {
		t.Errorf("still failed: %+v, %v; want only the other endpoint's event", failed, err)
	}
	if _, err := st.ReplayFailed(t.Context(), "ep_missing"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown endpoint: got %v, want ErrNotFound", err)
	}
}

func TestEnqueueUnknownEndpoint(t *testing.T) {
	st, _ := testdb.New(t)
	_, err := st.Enqueue(t.Context(), "ep_missing", store.Payload{Headers: http.Header{}, Body: []byte{}})
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
}

func TestConcurrentClaimsNeverOverlap(t *testing.T) {
	st, _ := testdb.New(t)
	const events = 100
	enqueue(t, st, events)

	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for {
				j, err := st.Claim(t.Context(), time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if j == nil {
					return
				}
				mu.Lock()
				seen[j.EventID]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	if len(seen) != events {
		t.Errorf("claimed %d distinct events, want %d", len(seen), events)
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("%s claimed %d times", id, n)
		}
	}
}

func TestExpiredLeaseIsReclaimedAndFenced(t *testing.T) {
	st, db := testdb.New(t)
	enqueue(t, st, 1)

	first, err := st.Claim(t.Context(), time.Minute)
	if err != nil || first == nil {
		t.Fatalf("first claim: %v, %v", first, err)
	}
	if j, err := st.Claim(t.Context(), time.Minute); err != nil || j != nil {
		t.Fatalf("claim under an active lease: got %v, %v; want nil, nil", j, err)
	}

	// Stand in for a worker that crashed long ago.
	if _, err := db.Exec(t.Context(), `UPDATE events SET due_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	second, err := st.Claim(t.Context(), time.Minute)
	if err != nil || second == nil {
		t.Fatalf("second claim: %v, %v", second, err)
	}
	if second.Attempt != 2 {
		t.Errorf("attempt = %d, want 2", second.Attempt)
	}

	if err := st.Finish(t.Context(), first, store.Result{Status: 500, Err: errors.New("late")}); !errors.Is(err, store.ErrLeaseLost) {
		t.Errorf("stale finish: got %v, want ErrLeaseLost", err)
	}
	if err := st.Finish(t.Context(), second, store.Result{Status: 200}); err != nil {
		t.Fatal(err)
	}
	e, err := st.GetEvent(t.Context(), first.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if e.Status != "delivered" || e.FinishedAt == nil {
		t.Errorf("event = %+v, want delivered", e)
	}
}
