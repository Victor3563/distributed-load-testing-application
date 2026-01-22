package main

import (
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	shootingv1 "github.com/FoggGhostt/distributed-load-testing-application/internal/grafana_mocks_service/gen/shooting/v1"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/grafana_mocks_service/internal/collector"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/grafana_mocks_service/internal/metrics"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/grafana_mocks_service/internal/reporting"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	grpcAddr := env("GRPC_ADDR", ":50051")
	metricsAddr := env("METRICS_ADDR", ":9090")
	reportsDir := env("REPORTS_DIR", "./reports")

	// отдельный registry в /metrics будут только наши метрики
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	rw := reporting.NewJSONLWriter(reportsDir)

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen grpc: %v", err)
	}

	g := grpc.NewServer()
	shootingv1.RegisterShootingCollectorServer(g, collector.NewServer(m, rw))
	reflection.Register(g)

	// /metrics endpoint
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	httpSrv := &http.Server{Addr: metricsAddr, Handler: mux}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("gRPC listening on %s", grpcAddr)
		if err := g.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	go func() {
		log.Printf("metrics at http://localhost%s/metrics", metricsAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http serve: %v", err)
		}
	}()

	<-stop
	log.Println("shutting down...")

	g.GracefulStop()
	_ = httpSrv.Close()
	_ = rw.Close()
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
