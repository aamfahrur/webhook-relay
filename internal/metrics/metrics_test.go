package metrics_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aamfahrur/webhook-relay/internal/metrics"
	"github.com/aamfahrur/webhook-relay/internal/store"
)

func TestDatabaseOutageKeepsOtherMetrics(t *testing.T) {
	m := metrics.New()
	m.WatchQueue(func(context.Context) (store.Stats, error) { return store.Stats{}, errors.New("down") })
	m.EventReceived()
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "relay_events_received_total 1") {
		t.Errorf("got %d:\n%s", w.Code, w.Body)
	}
}
