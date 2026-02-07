package cli

import (
	"bytes"
	"fmt"
	"io"
	"net/url"
	"strings"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"gopkg.in/yaml.v3"
)

type LoadConfiguration struct {
	Tasks []Task `json:"tasks" yaml:"tasks"`
}

type Task struct {
	Name        string   `json:"name" yaml:"name"`
	Description string   `json:"description" yaml:"description"`
	URL         string   `json:"url" yaml:"url"`
	Methods     []Method `json:"methods" yaml:"methods"`
}

type Method struct {
	Method          string           `json:"method" yaml:"method"`
	QueryParameters []QueryParameter `json:"queryParameters,omitempty" yaml:"queryParameters,omitempty"`
	Body            any              `json:"body" yaml:"body"`
	Headers         []Header         `json:"headers" yaml:"headers"`
	LoadProfile     LoadProfile      `json:"loadProfile" yaml:"loadProfile"`
}

type QueryParameter struct {
	Name  string `json:"name" yaml:"name"`
	Value string `json:"value" yaml:"value"`
}

type Header struct {
	Name  string `json:"name" yaml:"name"`
	Value string `json:"value" yaml:"value"`
}

type LoadProfile struct {
	ProfileType             string   `json:"profileType" yaml:"profileType"`
	TargetRPS               *float64 `json:"targetRps,omitempty" yaml:"targetRps,omitempty"`
	DurationSeconds         *float64 `json:"durationSeconds,omitempty" yaml:"durationSeconds,omitempty"`
	StepWidthSeconds        *float64 `json:"stepWidthSeconds,omitempty" yaml:"stepWidthSeconds,omitempty"`
	StepCount               *int     `json:"stepCount,omitempty" yaml:"stepCount,omitempty"`
	StartRPS                *float64 `json:"startRps,omitempty" yaml:"startRps,omitempty"`
	EndRPS                  *float64 `json:"endRps,omitempty" yaml:"endRps,omitempty"`
	RampDurationSeconds     *float64 `json:"rampDurationSeconds,omitempty" yaml:"rampDurationSeconds,omitempty"`
	HoldDurationSeconds     *float64 `json:"holdDurationSeconds,omitempty" yaml:"holdDurationSeconds,omitempty"`
	BaseRPS                 *float64 `json:"baseRps,omitempty" yaml:"baseRps,omitempty"`
	SpikeRPS                *float64 `json:"spikeRps,omitempty" yaml:"spikeRps,omitempty"`
	SpikeDurationSeconds    *float64 `json:"spikeDurationSeconds,omitempty" yaml:"spikeDurationSeconds,omitempty"`
	CooldownDurationSeconds *float64 `json:"cooldownDurationSeconds,omitempty" yaml:"cooldownDurationSeconds,omitempty"`
}

func ParseLoadConfigurationYAML(data []byte) (LoadConfiguration, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)

	var cfg LoadConfiguration
	if err := decoder.Decode(&cfg); err != nil {
		return LoadConfiguration{}, fmt.Errorf("decode yaml configuration: %w", err)
	}

	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return LoadConfiguration{}, fmt.Errorf("yaml must contain a single document")
	}

	return cfg, nil
}

func (c LoadConfiguration) Validate() error {
	if len(c.Tasks) == 0 {
		return fmt.Errorf("tasks must contain at least one task")
	}

	for i, task := range c.Tasks {
		if err := task.Validate(); err != nil {
			return fmt.Errorf("tasks[%d]: %w", i, err)
		}
	}

	return nil
}

func (c LoadConfiguration) ToAPIRequest() (controllerapi.LoadConfigurationRequest, error) {
	if err := c.Validate(); err != nil {
		return controllerapi.LoadConfigurationRequest{}, err
	}

	tasks := make([]controllerapi.Task, 0, len(c.Tasks))
	for _, task := range c.Tasks {
		methods := make([]controllerapi.Method, 0, len(task.Methods))
		for _, method := range task.Methods {
			apiMethod, err := method.toAPI()
			if err != nil {
				return controllerapi.LoadConfigurationRequest{}, err
			}
			methods = append(methods, apiMethod)
		}

		tasks = append(tasks, controllerapi.Task{
			Name:        task.Name,
			Description: task.Description,
			Url:         task.URL,
			Methods:     methods,
		})
	}

	return controllerapi.LoadConfigurationRequest{Tasks: tasks}, nil
}

func (t Task) Validate() error {
	if strings.TrimSpace(t.Name) == "" {
		return fmt.Errorf("name is required")
	}
	if strings.TrimSpace(t.Description) == "" {
		return fmt.Errorf("description is required")
	}
	if strings.TrimSpace(t.URL) == "" {
		return fmt.Errorf("url is required")
	}
	if _, err := url.ParseRequestURI(t.URL); err != nil {
		return fmt.Errorf("url must be a valid URI: %w", err)
	}
	if len(t.Methods) == 0 {
		return fmt.Errorf("methods must contain at least one method")
	}

	for i, method := range t.Methods {
		if err := method.Validate(); err != nil {
			return fmt.Errorf("methods[%d]: %w", i, err)
		}
	}

	return nil
}

func (m Method) Validate() error {
	switch strings.ToUpper(strings.TrimSpace(m.Method)) {
	case string(controllerapi.GET), string(controllerapi.POST), string(controllerapi.PUT), string(controllerapi.PATCH), string(controllerapi.DELETE):
	default:
		return fmt.Errorf("method is invalid")
	}

	if m.Body == nil {
		return fmt.Errorf("body is required")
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

func (m Method) toAPI() (controllerapi.Method, error) {
	profile, err := m.LoadProfile.toAPI()
	if err != nil {
		return controllerapi.Method{}, err
	}

	headers := make([]controllerapi.Header, 0, len(m.Headers))
	for _, header := range m.Headers {
		headers = append(headers, controllerapi.Header{Name: header.Name, Value: header.Value})
	}

	apiMethod := controllerapi.Method{
		Method:      controllerapi.MethodMethod(strings.ToUpper(strings.TrimSpace(m.Method))),
		Body:        m.Body,
		Headers:     headers,
		LoadProfile: profile,
	}

	if len(m.QueryParameters) > 0 {
		queryParameters := make([]controllerapi.QueryParameter, 0, len(m.QueryParameters))
		for _, queryParameter := range m.QueryParameters {
			queryParameters = append(queryParameters, controllerapi.QueryParameter{
				Name:  queryParameter.Name,
				Value: queryParameter.Value,
			})
		}
		apiMethod.QueryParameters = &queryParameters
	}

	return apiMethod, nil
}

func (q QueryParameter) Validate() error {
	if strings.TrimSpace(q.Name) == "" {
		return fmt.Errorf("name is required")
	}
	if strings.TrimSpace(q.Value) == "" {
		return fmt.Errorf("value is required")
	}
	return nil
}

func (h Header) Validate() error {
	if strings.TrimSpace(h.Name) == "" {
		return fmt.Errorf("name is required")
	}
	return nil
}

func (p LoadProfile) Validate() error {
	switch strings.TrimSpace(p.ProfileType) {
	case "uniform":
		if err := requirePositive("targetRps", p.TargetRPS, true); err != nil {
			return err
		}
		if err := requirePositive("durationSeconds", p.DurationSeconds, false); err != nil {
			return err
		}
	case "stepped":
		if err := requirePositive("stepWidthSeconds", p.StepWidthSeconds, false); err != nil {
			return err
		}
		if p.StepCount == nil || *p.StepCount < 1 {
			return fmt.Errorf("stepCount must be at least 1")
		}
		if err := requirePositive("startRps", p.StartRPS, true); err != nil {
			return err
		}
		if err := requirePositive("endRps", p.EndRPS, true); err != nil {
			return err
		}
	case "linear_ramp":
		if err := requirePositive("rampDurationSeconds", p.RampDurationSeconds, false); err != nil {
			return err
		}
		if err := requirePositive("startRps", p.StartRPS, true); err != nil {
			return err
		}
		if err := requirePositive("endRps", p.EndRPS, true); err != nil {
			return err
		}
		if p.HoldDurationSeconds != nil && *p.HoldDurationSeconds < 0 {
			return fmt.Errorf("holdDurationSeconds must be at least 0")
		}
	case "spike":
		if err := requirePositive("baseRps", p.BaseRPS, true); err != nil {
			return err
		}
		if err := requirePositive("spikeRps", p.SpikeRPS, true); err != nil {
			return err
		}
		if err := requirePositive("spikeDurationSeconds", p.SpikeDurationSeconds, false); err != nil {
			return err
		}
		if err := requirePositive("cooldownDurationSeconds", p.CooldownDurationSeconds, false); err != nil {
			return err
		}
	default:
		return fmt.Errorf("profileType is unsupported")
	}

	return nil
}

func (p LoadProfile) toAPI() (controllerapi.LoadProfile, error) {
	var profile controllerapi.LoadProfile

	switch strings.TrimSpace(p.ProfileType) {
	case "uniform":
		if err := profile.FromUniformLoadProfile(controllerapi.UniformLoadProfile{
			TargetRps:       float32(*p.TargetRPS),
			DurationSeconds: float32(*p.DurationSeconds),
		}); err != nil {
			return controllerapi.LoadProfile{}, fmt.Errorf("encode uniform profile: %w", err)
		}
	case "stepped":
		if err := profile.FromSteppedLoadProfile(controllerapi.SteppedLoadProfile{
			StepWidthSeconds: float32(*p.StepWidthSeconds),
			StepCount:        *p.StepCount,
			StartRps:         float32(*p.StartRPS),
			EndRps:           float32(*p.EndRPS),
		}); err != nil {
			return controllerapi.LoadProfile{}, fmt.Errorf("encode stepped profile: %w", err)
		}
	case "linear_ramp":
		apiProfile := controllerapi.LinearRampLoadProfile{
			RampDurationSeconds: float32(*p.RampDurationSeconds),
			StartRps:            float32(*p.StartRPS),
			EndRps:              float32(*p.EndRPS),
		}
		if p.HoldDurationSeconds != nil {
			hold := float32(*p.HoldDurationSeconds)
			apiProfile.HoldDurationSeconds = &hold
		}
		if err := profile.FromLinearRampLoadProfile(apiProfile); err != nil {
			return controllerapi.LoadProfile{}, fmt.Errorf("encode linear_ramp profile: %w", err)
		}
	case "spike":
		apiProfile := controllerapi.SpikeLoadProfile{
			BaseRps:                 float32(*p.BaseRPS),
			SpikeRps:                float32(*p.SpikeRPS),
			SpikeDurationSeconds:    float32(*p.SpikeDurationSeconds),
			CooldownDurationSeconds: float32(*p.CooldownDurationSeconds),
		}
		if p.DurationSeconds != nil {
			duration := float32(*p.DurationSeconds)
			apiProfile.DurationSeconds = &duration
		}
		if err := profile.FromSpikeLoadProfile(apiProfile); err != nil {
			return controllerapi.LoadProfile{}, fmt.Errorf("encode spike profile: %w", err)
		}
	default:
		return controllerapi.LoadProfile{}, fmt.Errorf("profileType is unsupported")
	}

	return profile, nil
}

func requirePositive(field string, value *float64, allowZero bool) error {
	if value == nil {
		return fmt.Errorf("%s is required", field)
	}
	if allowZero {
		if *value < 0 {
			return fmt.Errorf("%s must be at least 0", field)
		}
		return nil
	}
	if *value <= 0 {
		return fmt.Errorf("%s must be greater than 0", field)
	}
	return nil
}
