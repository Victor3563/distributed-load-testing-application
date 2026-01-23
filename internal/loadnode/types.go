package loadnode

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
)

type LoadConfiguration struct {
	Tasks []Task `json:"tasks"`
}

func (c LoadConfiguration) Validate() error {
	if len(c.Tasks) == 0 {
		return errorsf("tasks must not be empty")
	}

	for i, task := range c.Tasks {
		if err := task.Validate(); err != nil {
			return fmt.Errorf("tasks[%d]: %w", i, err)
		}
	}

	return nil
}

type Task struct {
	Name        string   `json:"name"`
	Description string   `json:"description"`
	URL         string   `json:"url"`
	Methods     []Method `json:"methods"`
}

func (t Task) Validate() error {
	if strings.TrimSpace(t.Name) == "" {
		return errorsf("name must not be empty")
	}

	if strings.TrimSpace(t.Description) == "" {
		return errorsf("description must not be empty")
	}

	if strings.TrimSpace(t.URL) == "" {
		return errorsf("url must not be empty")
	}

	if _, err := url.ParseRequestURI(t.URL); err != nil {
		return fmt.Errorf("url must be a valid URI: %w", err)
	}

	if len(t.Methods) == 0 {
		return errorsf("methods must not be empty")
	}

	for i, method := range t.Methods {
		if err := method.Validate(); err != nil {
			return fmt.Errorf("methods[%d]: %w", i, err)
		}
	}

	return nil
}

type Method struct {
	Method          string           `json:"method"`
	QueryParameters []QueryParameter `json:"queryParameters,omitempty"`
	Body            json.RawMessage  `json:"body"`
	Headers         []Header         `json:"headers"`
	LoadProfile     LoadProfile      `json:"loadProfile"`
}

func (m Method) Validate() error {
	switch m.Method {
	case "GET", "POST", "PUT", "PATCH", "DELETE":
	default:
		return fmt.Errorf("unsupported method %q", m.Method)
	}

	if m.Body == nil {
		return errorsf("body must be present")
	}

	for i, queryParameter := range m.QueryParameters {
		if err := queryParameter.Validate(); err != nil {
			return fmt.Errorf("queryParameters[%d]: %w", i, err)
		}
	}

	for i, header := range m.Headers {
		if err := header.Validate(); err != nil {
			return fmt.Errorf("headers[%d]: %w", i, err)
		}
	}

	if err := m.LoadProfile.Validate(); err != nil {
		return fmt.Errorf("loadProfile: %w", err)
	}

	return nil
}

type QueryParameter struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

func (q QueryParameter) Validate() error {
	if strings.TrimSpace(q.Name) == "" {
		return errorsf("name must not be empty")
	}

	if strings.TrimSpace(q.Value) == "" {
		return errorsf("value must not be empty")
	}

	return nil
}

type Header struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

func (h Header) Validate() error {
	if strings.TrimSpace(h.Name) == "" {
		return errorsf("name must not be empty")
	}

	return nil
}

type LoadProfile struct {
	ProfileType             string   `json:"profileType"`
	TargetRPS               *float64 `json:"targetRps,omitempty"`
	DurationSeconds         *float64 `json:"durationSeconds,omitempty"`
	StepWidthSeconds        *float64 `json:"stepWidthSeconds,omitempty"`
	StepCount               *int     `json:"stepCount,omitempty"`
	StartRPS                *float64 `json:"startRps,omitempty"`
	EndRPS                  *float64 `json:"endRps,omitempty"`
	RampDurationSeconds     *float64 `json:"rampDurationSeconds,omitempty"`
	HoldDurationSeconds     *float64 `json:"holdDurationSeconds,omitempty"`
	BaseRPS                 *float64 `json:"baseRps,omitempty"`
	SpikeRPS                *float64 `json:"spikeRps,omitempty"`
	SpikeDurationSeconds    *float64 `json:"spikeDurationSeconds,omitempty"`
	CooldownDurationSeconds *float64 `json:"cooldownDurationSeconds,omitempty"`
}

func (p LoadProfile) Validate() error {
	switch p.ProfileType {
	case "uniform":
		if p.TargetRPS == nil {
			return errorsf("targetRps must be present")
		}
		if p.DurationSeconds == nil {
			return errorsf("durationSeconds must be present")
		}
	case "stepped":
		if p.StepWidthSeconds == nil {
			return errorsf("stepWidthSeconds must be present")
		}
		if p.StepCount == nil {
			return errorsf("stepCount must be present")
		}
		if p.StartRPS == nil {
			return errorsf("startRps must be present")
		}
		if p.EndRPS == nil {
			return errorsf("endRps must be present")
		}
	case "linear_ramp":
		if p.RampDurationSeconds == nil {
			return errorsf("rampDurationSeconds must be present")
		}
		if p.StartRPS == nil {
			return errorsf("startRps must be present")
		}
		if p.EndRPS == nil {
			return errorsf("endRps must be present")
		}
	case "spike":
		if p.BaseRPS == nil {
			return errorsf("baseRps must be present")
		}
		if p.SpikeRPS == nil {
			return errorsf("spikeRps must be present")
		}
		if p.SpikeDurationSeconds == nil {
			return errorsf("spikeDurationSeconds must be present")
		}
		if p.CooldownDurationSeconds == nil {
			return errorsf("cooldownDurationSeconds must be present")
		}
	default:
		return fmt.Errorf("unsupported profileType %q", p.ProfileType)
	}

	return nil
}

func errorsf(format string, args ...any) error {
	return fmt.Errorf(format, args...)
}
