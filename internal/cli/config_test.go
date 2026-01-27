package cli

import (
	"testing"
)

func TestParseLoadConfigurationYAMLAndConvertToAPI(t *testing.T) {
	t.Parallel()

	cfg, err := ParseLoadConfigurationYAML([]byte(`
tasks:
  - name: healthcheck
    description: Check service health
    url: https://example.com/api/health
    methods:
      - method: get
        queryParameters:
          - name: region
            value: eu
        body: {}
        headers:
          - name: X-Test
            value: smoke
        loadProfile:
          profileType: uniform
          targetRps: 12
          durationSeconds: 30
`))
	if err != nil {
		t.Fatalf("ParseLoadConfigurationYAML() error = %v", err)
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}

	request, err := cfg.ToAPIRequest()
	if err != nil {
		t.Fatalf("ToAPIRequest() error = %v", err)
	}

	if len(request.Tasks) != 1 {
		t.Fatalf("len(request.Tasks) = %d, want 1", len(request.Tasks))
	}

	method := request.Tasks[0].Methods[0]
	if got := string(method.Method); got != "GET" {
		t.Fatalf("method.Method = %q, want %q", got, "GET")
	}
	if method.QueryParameters == nil || len(*method.QueryParameters) != 1 {
		t.Fatalf("query parameters were not preserved: %#v", method.QueryParameters)
	}

	profile, err := method.LoadProfile.AsUniformLoadProfile()
	if err != nil {
		t.Fatalf("AsUniformLoadProfile() error = %v", err)
	}
	if profile.TargetRps != 12 {
		t.Fatalf("profile.TargetRps = %v, want 12", profile.TargetRps)
	}
	if profile.DurationSeconds != 30 {
		t.Fatalf("profile.DurationSeconds = %v, want 30", profile.DurationSeconds)
	}
}

func TestParseLoadConfigurationYAMLRejectsUnknownField(t *testing.T) {
	t.Parallel()

	_, err := ParseLoadConfigurationYAML([]byte(`
tasks:
  - name: task
    description: desc
    url: https://example.com
    unexpected: true
    methods:
      - method: GET
        body: {}
        headers: []
        loadProfile:
          profileType: uniform
          targetRps: 1
          durationSeconds: 1
`))
	if err == nil {
		t.Fatal("expected parse error, got nil")
	}
}

func TestValidateRejectsMissingProfileFields(t *testing.T) {
	t.Parallel()

	cfg, err := ParseLoadConfigurationYAML([]byte(`
tasks:
  - name: task
    description: desc
    url: https://example.com
    methods:
      - method: GET
        body: {}
        headers: []
        loadProfile:
          profileType: stepped
          stepWidthSeconds: 10
          startRps: 1
          endRps: 3
`))
	if err != nil {
		t.Fatalf("ParseLoadConfigurationYAML() error = %v", err)
	}

	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error, got nil")
	}
}
