// Package metrics defines the Prometheus metrics of the relay.
package metrics

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/aamfahrur/webhook-relay/internal/store"
)

const statsTimeout = 5 * time.Second

type Metrics struct {
	registry *prometheus.Registry
	received prometheus.Counter
	attempts *prometheus.CounterVec
	duration prometheus.Histogram
}

func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		received: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_events_received_total",
			Help: "Webhooks accepted and stored.",
		}),
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_delivery_attempts_total",
			Help: "Delivery attempts by result: delivered, retry (will be tried again) or failed (given up).",
		}, []string{"result"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "relay_delivery_duration_seconds",
			Help:    "Time spent on one delivery attempt.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
		}),
	}
	for _, result := range []string{"delivered", "retry", "failed"} {
		m.attempts.WithLabelValues(result) // export 0 instead of nothing
	}
	m.registry.MustRegister(m.received, m.attempts, m.duration,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

func (m *Metrics) EventReceived() { m.received.Inc() }

func (m *Metrics) Attempt(result string, d time.Duration) {
	m.attempts.WithLabelValues(result).Inc()
	m.duration.Observe(d.Seconds())
}

// WatchQueue exports the queue size, read from the database at each scrape. It
// is shared by all replicas, so aggregate it with max, not sum.
func (m *Metrics) WatchQueue(stats func(context.Context) (store.Stats, error)) {
	m.registry.MustRegister(queueCollector{
		desc:  prometheus.NewDesc("relay_queue_events", "Undelivered events by status.", []string{"status"}, nil),
		stats: stats,
	})
}

func (m *Metrics) Handler() http.Handler {
	// ContinueOnError: a database outage must not hide the other metrics.
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError})
}

type queueCollector struct {
	desc  *prometheus.Desc
	stats func(context.Context) (store.Stats, error)
}

func (c queueCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), statsTimeout)
	defer cancel()
	s, err := c.stats(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.desc, err)
		return
	}
	for status, n := range map[string]int64{"pending": s.Pending, "delivering": s.Delivering, "failed": s.Failed} {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(n), status)
	}
}
