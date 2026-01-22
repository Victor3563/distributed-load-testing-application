package metrics

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

// Готов к диалогу о том какие метрики нам нужны
type Metrics struct {
	ShotsTotal         *prometheus.CounterVec
	ShotErrorsTotal    *prometheus.CounterVec
	ShotLatencySeconds *prometheus.HistogramVec
	LastTimestampMs    *prometheus.GaugeVec
}

func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		ShotsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "shots_total",
				Help: "Total number of shot results received",
			},
			[]string{"test_id", "name", "code"},
		),
		ShotErrorsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "shot_errors_total",
				Help: "Total number of shot results with error field set",
			},
			[]string{"test_id", "name"},
		),
		ShotLatencySeconds: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "shot_latency_seconds",
				Help:    "Shot latency in seconds",
				Buckets: prometheus.DefBuckets,
			},
			[]string{"test_id", "name"},
		),
		LastTimestampMs: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "shooting_last_timestamp_ms",
				Help: "Last received timestamp (ms) per test_id",
			},
			[]string{"test_id"},
		),
	}

	reg.MustRegister(m.ShotsTotal, m.ShotErrorsTotal, m.ShotLatencySeconds, m.LastTimestampMs)
	return m
}

func CodeLabel(statusCode int32, err string) string {
	if err != "" {
		return "error"
	}
	if statusCode <= 0 {
		return "unknown"
	}
	return strconv.Itoa(int(statusCode))
}
