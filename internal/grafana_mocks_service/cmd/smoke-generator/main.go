package main

import (
	"context"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	shootingv1 "github.com/FoggGhostt/distributed-load-testing-application/internal/grafana_mocks_service/gen/shooting/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type endpoint struct {
	name   string
	method string
	url    string
}

var smokeEndpoints = []endpoint{
	{name: "get_home", method: "GET", url: "https://demo.local/"},
	{name: "list_targets", method: "GET", url: "https://demo.local/api/targets"},
	{name: "start_test", method: "POST", url: "https://demo.local/api/tests"},
	{name: "get_report", method: "GET", url: "https://demo.local/api/reports/latest"},
}

func main() {
	collectorAddr := env("COLLECTOR_ADDR", "collector:50051")
	testID := env("SMOKE_TEST_ID", "smoke-demo")
	batchSize := envInt("SMOKE_BATCH_SIZE", 12)
	interval := envDuration("SMOKE_INTERVAL", 2*time.Second)
	requestTimeout := envDuration("SMOKE_REQUEST_TIMEOUT", 5*time.Second)

	conn := dialCollector(collectorAddr)
	defer conn.Close()

	client := shootingv1.NewShootingCollectorClient(conn)
	rnd := rand.New(rand.NewSource(time.Now().UnixNano()))

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	log.Printf("smoke generator started: collector=%s test_id=%s batch_size=%d interval=%s", collectorAddr, testID, batchSize, interval)

	for {
		if err := sendBatch(client, rnd, testID, batchSize, requestTimeout); err != nil {
			log.Printf("smoke batch failed: %v", err)
		}

		select {
		case <-stop:
			log.Println("smoke generator shutting down")
			return
		case <-ticker.C:
		}
	}
}

func dialCollector(addr string) *grpc.ClientConn {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		conn, err := grpc.DialContext(
			ctx,
			addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		cancel()
		if err == nil {
			return conn
		}

		log.Printf("waiting for collector at %s: %v", addr, err)
		time.Sleep(2 * time.Second)
	}
}

func sendBatch(client shootingv1.ShootingCollectorClient, rnd *rand.Rand, testID string, batchSize int, timeout time.Duration) error {
	results := make([]*shootingv1.ShotResult, 0, batchSize)
	now := time.Now()

	for i := 0; i < batchSize; i++ {
		ep := smokeEndpoints[rnd.Intn(len(smokeEndpoints))]
		latencyMs, statusCode, errText, bytesIn := randomOutcome(rnd)

		results = append(results, &shootingv1.ShotResult{
			TimestampMs: now.Add(-time.Duration(rnd.Intn(1500)) * time.Millisecond).UnixMilli(),
			Name:        ep.name,
			Method:      ep.method,
			Url:         ep.url,
			StatusCode:  statusCode,
			LatencyMs:   latencyMs,
			BytesIn:     bytesIn,
			Error:       errText,
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	resp, err := client.ReportBatch(ctx, &shootingv1.ReportBatchRequest{
		TestId:  testID,
		Results: results,
	})
	if err != nil {
		return err
	}

	log.Printf("sent smoke batch: accepted=%d", resp.GetAccepted())
	return nil
}

func randomOutcome(rnd *rand.Rand) (latencyMs int64, statusCode int32, errText string, bytesIn int64) {
	p := rnd.Float64()

	switch {
	case p < 0.78:
		return int64(40 + rnd.Intn(180)), 200, "", int64(512 + rnd.Intn(4096))
	case p < 0.90:
		return int64(180 + rnd.Intn(320)), 201, "", int64(1024 + rnd.Intn(4096))
	case p < 0.96:
		return int64(400 + rnd.Intn(600)), 429, "", int64(256 + rnd.Intn(1024))
	default:
		return int64(700 + rnd.Intn(1400)), 0, "upstream timeout", int64(64 + rnd.Intn(256))
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	v := env(key, "")
	if v == "" {
		return def
	}

	parsed, err := strconv.Atoi(v)
	if err != nil || parsed <= 0 {
		log.Printf("invalid %s=%q, using default %d", key, v, def)
		return def
	}
	return parsed
}

func envDuration(key string, def time.Duration) time.Duration {
	v := env(key, "")
	if v == "" {
		return def
	}

	parsed, err := time.ParseDuration(v)
	if err != nil || parsed <= 0 {
		log.Printf("invalid %s=%q, using default %s", key, v, def)
		return def
	}
	return parsed
}
