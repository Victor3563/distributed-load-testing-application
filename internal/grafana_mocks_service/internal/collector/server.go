package collector

import (
	"context"
	"log"
	"time"

	shootingv1 "github.com/FoggGhostt/distributed-load-testing-application/internal/grafana_mocks_service/gen/shooting/v1"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/grafana_mocks_service/internal/metrics"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/grafana_mocks_service/internal/reporting"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	shootingv1.UnimplementedShootingCollectorServer
	m  *metrics.Metrics
	rw *reporting.JSONLWriter
}

func NewServer(m *metrics.Metrics, rw *reporting.JSONLWriter) *Server {
	return &Server{m: m, rw: rw}
}

// ReportBatch - принимаем protobuf с ответами
// req уже распарсен из protobuf в Go-структуру ReportBatchRequest
// ответ тоже протобаф ReportBatchResponse
func (s *Server) ReportBatch(ctx context.Context, req *shootingv1.ReportBatchRequest) (*shootingv1.ReportBatchResponse, error) {
	testID := req.GetTestId() // бля, спасибо людям которые создали автогенерацию кода
	if testID == "" {
		return nil, status.Error(codes.InvalidArgument, "test_id is none")
	}

	//Момент стрельбы обновляем на каждый батч
	nowMs := time.Now().UnixMilli()
	s.m.LastTimestampMs.WithLabelValues(testID).Set(float64(nowMs))

	accepted := 0
	for _, r := range req.GetResults() {
		name := r.GetName()
		if name == "" {
			name = "unknown"
		}

		codeLabel := metrics.CodeLabel(r.GetStatusCode(), r.GetError())
		s.m.ShotsTotal.WithLabelValues(testID, name, codeLabel).Inc()

		if r.GetError() != "" {
			s.m.ShotErrorsTotal.WithLabelValues(testID, name).Inc()
		}

		latSec := float64(r.GetLatencyMs()) / 1000.0
		if latSec >= 0 {
			s.m.ShotLatencySeconds.WithLabelValues(testID, name).Observe(latSec)
		}

		// отчёт в файл
		if err := s.rw.Write(testID, map[string]any{
			"timestamp_ms": r.GetTimestampMs(),
			"name":         name,
			"method":       r.GetMethod(),
			"url":          r.GetUrl(),
			"status_code":  r.GetStatusCode(),
			"latency_ms":   r.GetLatencyMs(),
			"bytes_in":     r.GetBytesIn(),
			"error":        r.GetError(),
		}); err != nil {
			log.Printf("report write error (test_id=%s): %v", testID, err)
		}

		accepted++
	}

	return &shootingv1.ReportBatchResponse{Accepted: int32(accepted)}, nil
}
