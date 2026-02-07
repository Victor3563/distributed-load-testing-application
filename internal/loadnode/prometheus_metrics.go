package loadnode

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type PrometheusMetrics struct {
	registry        *prometheus.Registry
	requestsTotal   *prometheus.CounterVec
	requestDuration *prometheus.HistogramVec
	requestErrors   *prometheus.CounterVec
}

func NewPrometheusMetrics() *PrometheusMetrics {
	registry := prometheus.NewRegistry()

	requestsTotal := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "loadtest_requests_total",
			Help: "Total number of completed HTTP requests grouped by run, node, task, method, url and status code.",
		},
		[]string{"run_id", "node_id", "task", "method", "status_code", "url"},
	)

	requestDuration := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "loadtest_request_duration_seconds",
			Help:    "HTTP request duration grouped by run, node, task, method, url and status code.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"run_id", "node_id", "task", "method", "status_code", "url"},
	)

	requestErrors := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "loadtest_requests_errors",
			Help: "Total number of failed HTTP request attempts grouped by run, node, task, method, url and error type.",
		},
		[]string{"run_id", "node_id", "task", "method", "status_code", "url"},
	)

	registry.MustRegister(requestsTotal, requestDuration, requestErrors)

	return &PrometheusMetrics{
		registry:        registry,
		requestsTotal:   requestsTotal,
		requestDuration: requestDuration,
		requestErrors:   requestErrors,
	}
}

func (m *PrometheusMetrics) Registry() *prometheus.Registry {
	return m.registry
}

func (m *PrometheusMetrics) ObserveResponse(runID, nodeID, task, method, rawURL string, statusCode int, duration time.Duration) {
	labels := []string{runID, nodeID, task, method, strconv.Itoa(statusCode), rawURL}
	m.requestsTotal.WithLabelValues(labels...).Inc()
	m.requestDuration.WithLabelValues(labels...).Observe(duration.Seconds())
}

func (m *PrometheusMetrics) ObserveError(runID, nodeID, task, method, rawURL, errorCode string) {
	m.requestErrors.WithLabelValues(runID, nodeID, task, method, errorCode, rawURL).Inc()
}
