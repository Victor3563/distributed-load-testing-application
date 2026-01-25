package loadnode

import (
	"fmt"
	"time"
)

// RateController computes the target RPS at any point in time for a given
// load profile.
type RateController interface {
	TargetRPS(elapsed time.Duration) float64
	TotalDuration() time.Duration
}

func NewRateController(p LoadProfile) (RateController, error) {
	switch p.ProfileType {
	case "uniform":
		return &uniformRate{
			rps:      *p.TargetRPS,
			duration: secDur(*p.DurationSeconds),
		}, nil

	case "stepped":
		return &steppedRate{
			startRps:  *p.StartRPS,
			endRps:    *p.EndRPS,
			stepCount: *p.StepCount,
			stepWidth: secDur(*p.StepWidthSeconds),
		}, nil

	case "linear_ramp":
		hold := time.Duration(0)
		if p.HoldDurationSeconds != nil {
			hold = secDur(*p.HoldDurationSeconds)
		}
		return &linearRampRate{
			startRps:     *p.StartRPS,
			endRps:       *p.EndRPS,
			rampDuration: secDur(*p.RampDurationSeconds),
			holdDuration: hold,
		}, nil

	case "spike":
		var total time.Duration
		if p.DurationSeconds != nil {
			total = secDur(*p.DurationSeconds)
		} else {
			total = secDur(*p.SpikeDurationSeconds) + secDur(*p.CooldownDurationSeconds)
		}
		return &spikeRate{
			baseRps:       *p.BaseRPS,
			spikeRps:      *p.SpikeRPS,
			spikeDuration: secDur(*p.SpikeDurationSeconds),
			cooldown:      secDur(*p.CooldownDurationSeconds),
			total:         total,
		}, nil

	default:
		return nil, fmt.Errorf("unsupported profile type: %q", p.ProfileType)
	}
}

func secDur(s float64) time.Duration {
	return time.Duration(s * float64(time.Second))
}

// --------------- uniform ---------------

type uniformRate struct {
	rps      float64
	duration time.Duration
}

func (r *uniformRate) TargetRPS(elapsed time.Duration) float64 {
	if elapsed >= r.duration {
		return 0
	}
	return r.rps
}

func (r *uniformRate) TotalDuration() time.Duration { return r.duration }

// --------------- stepped ---------------

type steppedRate struct {
	startRps  float64
	endRps    float64
	stepCount int
	stepWidth time.Duration
}

func (r *steppedRate) TargetRPS(elapsed time.Duration) float64 {
	if elapsed >= r.TotalDuration() {
		return 0
	}
	step := int(elapsed / r.stepWidth)
	if step >= r.stepCount {
		return 0
	}
	if r.stepCount == 1 {
		return r.startRps
	}
	return r.startRps + (r.endRps-r.startRps)*float64(step)/float64(r.stepCount-1)
}

func (r *steppedRate) TotalDuration() time.Duration {
	return time.Duration(r.stepCount) * r.stepWidth
}

// --------------- linear_ramp ---------------

type linearRampRate struct {
	startRps     float64
	endRps       float64
	rampDuration time.Duration
	holdDuration time.Duration
}

func (r *linearRampRate) TargetRPS(elapsed time.Duration) float64 {
	if elapsed >= r.TotalDuration() {
		return 0
	}
	if elapsed < r.rampDuration {
		frac := elapsed.Seconds() / r.rampDuration.Seconds()
		return r.startRps + (r.endRps-r.startRps)*frac
	}
	return r.endRps
}

func (r *linearRampRate) TotalDuration() time.Duration {
	return r.rampDuration + r.holdDuration
}

// --------------- spike ---------------

type spikeRate struct {
	baseRps       float64
	spikeRps      float64
	spikeDuration time.Duration
	cooldown      time.Duration
	total         time.Duration
}

func (r *spikeRate) TargetRPS(elapsed time.Duration) float64 {
	if elapsed >= r.total {
		return 0
	}
	spikeEnd := r.spikeDuration
	cooldownEnd := spikeEnd + r.cooldown

	if elapsed < spikeEnd {
		return r.spikeRps
	}
	if elapsed < cooldownEnd {
		frac := (elapsed - spikeEnd).Seconds() / r.cooldown.Seconds()
		return r.spikeRps + (r.baseRps-r.spikeRps)*frac
	}
	return r.baseRps
}

func (r *spikeRate) TotalDuration() time.Duration { return r.total }
