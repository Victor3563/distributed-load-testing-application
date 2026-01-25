package loadnode

import (
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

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
}

func NewGenerator(cfg GeneratorConfig) *Generator {
	c := cfg.Concurrency
	if c <= 0 {
		c = 64
	}
	return &Generator{concurrency: c}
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
			if err := g.runMethod(ctx, method); err != nil {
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

func (g *Generator) runMethod(ctx context.Context, method *PreparedMethod) error {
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
				g.sendRequest(ctx, client, method)
			}
		}()
	}

	start := time.Now()
	nextSend := start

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
				continue
			}
		}

		interval := time.Duration(float64(time.Second) / rps)
		if interval < time.Microsecond {
			interval = time.Microsecond
		}
		nextSend = nextSend.Add(interval)

		// Prevent excessive burst after stall: cap catch-up to 1 s
		now := time.Now()
		if nextSend.Before(now.Add(-time.Second)) {
			nextSend = now
		}

		wait := time.Until(nextSend)
		if wait > 0 {
			select {
			case <-ctx.Done():
				close(tickets)
				workerWg.Wait()
				return ctx.Err()
			case <-time.After(wait):
			}
		}

		select {
		case tickets <- struct{}{}:
		case <-ctx.Done():
			close(tickets)
			workerWg.Wait()
			return ctx.Err()
		}
	}

	close(tickets)
	workerWg.Wait()
	return nil
}

func (g *Generator) sendRequest(ctx context.Context, client *http.Client, method *PreparedMethod) {
	req, err := method.BuildRequest(ctx)
	if err != nil {
		g.totalErrors.Add(1)
		return
	}

	resp, err := client.Do(req)
	if err != nil {
		g.totalErrors.Add(1)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	g.totalRequests.Add(1)
	g.incrStatus(resp.StatusCode)
}

func (g *Generator) incrStatus(code int) {
	val, _ := g.statusCodes.LoadOrStore(code, &atomic.Int64{})
	val.(*atomic.Int64).Add(1)
}
