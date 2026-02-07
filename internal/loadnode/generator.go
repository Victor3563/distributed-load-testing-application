package loadnode

import (
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// minPacingTick is the minimum wall-clock interval between scheduler wake-ups.
// When TargetRPS would imply a per-request spacing smaller than this (high RPS),
// the scheduler emits multiple tickets per tick and keeps fractional remainder in
// ticketsAcc so the average rate matches TargetRPS.
const minPacingTick = time.Millisecond

// Metrics holds runtime counters collected during load generation.
type Metrics struct {
	TotalRequests int64         `json:"totalRequests"`
	TotalErrors   int64         `json:"totalErrors"`
	StatusCodes   map[int]int64 `json:"statusCodes"`
}

type GeneratorConfig struct {
	Concurrency int
}

// Generator dispatches HTTP requests according to PreparedPlan and
// the associated load profiles.
type Generator struct {
	concurrency   int
	totalRequests atomic.Int64
	totalErrors   atomic.Int64
	statusCodes   sync.Map // int -> *atomic.Int64
	nodeID        string
	prometheus    *PrometheusMetrics
}

func NewGenerator(cfg GeneratorConfig) *Generator {
	c := cfg.Concurrency
	if c <= 0 {
		c = 64
	}
	return &Generator{
		concurrency: c,
		prometheus:  NewPrometheusMetrics(),
	}
}

func (g *Generator) SetNodeID(nodeID string) {
	g.nodeID = nodeID
}

func (g *Generator) PrometheusMetrics() *PrometheusMetrics {
	return g.prometheus
}

func (g *Generator) Metrics() Metrics {
	codes := make(map[int]int64)
	g.statusCodes.Range(func(key, val interface{}) bool {
		codes[key.(int)] = val.(*atomic.Int64).Load()
		return true
	})
	return Metrics{
		TotalRequests: g.totalRequests.Load(),
		TotalErrors:   g.totalErrors.Load(),
		StatusCodes:   codes,
	}
}

// Run executes all methods from the plan in parallel; each method
// is rate-limited independently according to its LoadProfile. The call
// blocks until every method's profile duration has elapsed.
func (g *Generator) Run(ctx context.Context, plan *PreparedPlan) error {
	g.totalRequests.Store(0)
	g.totalErrors.Store(0)
	g.statusCodes = sync.Map{}

	var wg sync.WaitGroup
	errs := make(chan error, len(plan.Methods))

	for _, m := range plan.Methods {
		wg.Add(1)
		go func(method *PreparedMethod) {
			defer wg.Done()
			if err := g.runMethod(ctx, plan.RunID, method); err != nil {
				errs <- err
			}
		}(m)
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (g *Generator) runMethod(ctx context.Context, runID string, method *PreparedMethod) error {
	rc, err := NewRateController(method.LoadProfile)
	if err != nil {
		return err
	}
	totalDuration := rc.TotalDuration()

	client := &http.Client{
		Transport: method.Transport,
		Timeout:   30 * time.Second,
	}
	defer client.CloseIdleConnections()

	tickets := make(chan struct{}, g.concurrency*2)

	var workerWg sync.WaitGroup
	for i := 0; i < g.concurrency; i++ {
		workerWg.Add(1)
		go func() {
			defer workerWg.Done()
			for range tickets {
				g.sendRequest(ctx, client, runID, method)
			}
		}()
	}

	start := time.Now()
	lastTick := start
	var ticketsAcc float64

	for {
		elapsed := time.Since(start)
		if elapsed >= totalDuration {
			break
		}

		rps := rc.TargetRPS(elapsed)
		if rps <= 0 {
			select {
			case <-ctx.Done():
				close(tickets)
				workerWg.Wait()
				return ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
			lastTick = time.Now()
			continue
		}

		nextBoundary := lastTick.Add(minPacingTick)
		wait := time.Until(nextBoundary)
		if wait > 0 {
			select {
			case <-ctx.Done():
				close(tickets)
				workerWg.Wait()
				return ctx.Err()
			case <-time.After(wait):
			}
		}

		now := time.Now()
		dt := now.Sub(lastTick)
		if dt > time.Second {
			dt = time.Second
		}
		lastTick = now

		rps = rc.TargetRPS(time.Since(start))
		if rps <= 0 {
			continue
		}

		ticketsAcc += rps * dt.Seconds()
		n := int(ticketsAcc)
		ticketsAcc -= float64(n)

		for i := 0; i < n; i++ {
			select {
			case tickets <- struct{}{}:
			case <-ctx.Done():
				close(tickets)
				workerWg.Wait()
				return ctx.Err()
			}
		}
	}

	close(tickets)
	workerWg.Wait()
	return nil
}

func (g *Generator) sendRequest(ctx context.Context, client *http.Client, runID string, method *PreparedMethod) {
	req, err := method.BuildRequest(ctx)
	if err != nil {
		g.totalErrors.Add(1)
		g.prometheus.ObserveError(runID, g.nodeID, method.TaskName, method.HTTPMethod, method.URL, "build_error")
		return
	}

	startedAt := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		g.totalErrors.Add(1)
		g.prometheus.ObserveError(runID, g.nodeID, method.TaskName, method.HTTPMethod, method.URL, "transport_error")
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	g.totalRequests.Add(1)
	g.incrStatus(resp.StatusCode)
	g.prometheus.ObserveResponse(
		runID,
		g.nodeID,
		method.TaskName,
		method.HTTPMethod,
		method.URL,
		resp.StatusCode,
		time.Since(startedAt),
	)
}

func (g *Generator) incrStatus(code int) {
	val, _ := g.statusCodes.LoadOrStore(code, &atomic.Int64{})
	val.(*atomic.Int64).Add(1)
}
