package loadnode

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/FoggGhostt/distributed-load-testing-application/internal/loadnode/fixture"
)

// PreparedPlan is the complete result of the preparation phase.
// It holds pre-built request templates for every task×method pair,
// ready to be consumed by the Generator.
type PreparedPlan struct {
	RunID   string
	Methods []*PreparedMethod
}

// DynamicField pairs a header / query-param name with a Fixture
// that generates its value per-request.
type DynamicField struct {
	Name    string
	Fixture fixture.Fixture
}

// PreparedMethod holds everything needed to build an HTTP request for a
// single task×method combination as fast as possible during load generation.
type PreparedMethod struct {
	TaskName    string
	HTTPMethod  string
	URL         string // base URL with static query params already appended
	LoadProfile LoadProfile

	StaticHeaders http.Header
	StaticBody    []byte // pre-serialized JSON; nil when body is absent

	DynHeaders  []DynamicField
	DynQuery    []DynamicField
	BodyBuilder *BodyBuilder // non-nil only when body contains fixtures

	IsFullyStatic bool
	Transport     *http.Transport
}

// BuildRequest produces an *http.Request. For fully-static methods most of
// the work was already done during preparation; for dynamic ones fixtures
// are resolved and the body is re-serialized on every call.
func (m *PreparedMethod) BuildRequest(ctx context.Context) (*http.Request, error) {
	reqURL := m.buildURL()

	bodyBytes, err := m.buildBody()
	if err != nil {
		return nil, err
	}

	var req *http.Request
	if len(bodyBytes) > 0 {
		req, err = http.NewRequestWithContext(ctx, m.HTTPMethod, reqURL, bytes.NewReader(bodyBytes))
	} else {
		req, err = http.NewRequestWithContext(ctx, m.HTTPMethod, reqURL, nil)
	}
	if err != nil {
		return nil, err
	}

	for k, vs := range m.StaticHeaders {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	for _, dh := range m.DynHeaders {
		req.Header.Set(dh.Name, fmt.Sprint(dh.Fixture.Generate()))
	}
	if len(bodyBytes) > 0 && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

func (m *PreparedMethod) buildURL() string {
	if len(m.DynQuery) == 0 {
		return m.URL
	}
	params := url.Values{}
	for _, dq := range m.DynQuery {
		params.Set(dq.Name, fmt.Sprint(dq.Fixture.Generate()))
	}
	sep := "?"
	if strings.Contains(m.URL, "?") {
		sep = "&"
	}
	return m.URL + sep + params.Encode()
}

func (m *PreparedMethod) buildBody() ([]byte, error) {
	if m.BodyBuilder != nil {
		return m.BodyBuilder.Build()
	}
	return m.StaticBody, nil
}
