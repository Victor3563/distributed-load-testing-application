package loadnode

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/FoggGhostt/distributed-load-testing-application/internal/loadnode/fixture"
)

// DefaultPreparer implements Preparer by building a PreparedPlan
// from the assignment configuration and storing it in the Node.
type DefaultPreparer struct {
	node *Node
}

func NewDefaultPreparer(node *Node) *DefaultPreparer {
	return &DefaultPreparer{node: node}
}

func (p *DefaultPreparer) Prepare(ctx context.Context, assignment Assignment) error {
	plan, err := BuildPreparedPlan(assignment)
	if err != nil {
		return err
	}
	p.node.SetPreparedPlan(plan)
	return nil
}

func BuildPreparedPlan(assignment Assignment) (*PreparedPlan, error) {
	var methods []*PreparedMethod
	for _, task := range assignment.Configuration.Tasks {
		for _, method := range task.Methods {
			pm, err := prepareMethod(task.Name, task.URL, method)
			if err != nil {
				return nil, fmt.Errorf("task %q method %s: %w", task.Name, method.Method, err)
			}
			methods = append(methods, pm)
		}
	}
	return &PreparedPlan{RunID: assignment.RunID, Methods: methods}, nil
}

func prepareMethod(taskName, baseURL string, method Method) (*PreparedMethod, error) {
	parsedURL := baseURL
	staticParams := url.Values{}
	var dynQuery []DynamicField

	for _, qp := range method.QueryParameters {
		f, ok, err := fixture.Parse(qp.Value)
		if err != nil {
			return nil, fmt.Errorf("query param %q: %w", qp.Name, err)
		}
		if ok {
			dynQuery = append(dynQuery, DynamicField{Name: qp.Name, Fixture: f})
		} else {
			staticParams.Set(qp.Name, qp.Value)
		}
	}
	if len(staticParams) > 0 {
		sep := "?"
		if strings.Contains(parsedURL, "?") {
			sep = "&"
		}
		parsedURL += sep + staticParams.Encode()
	}

	staticHeaders := make(http.Header)
	var dynHeaders []DynamicField

	for _, h := range method.Headers {
		f, ok, err := fixture.Parse(h.Value)
		if err != nil {
			return nil, fmt.Errorf("header %q: %w", h.Name, err)
		}
		if ok {
			dynHeaders = append(dynHeaders, DynamicField{Name: h.Name, Fixture: f})
		} else {
			staticHeaders.Set(h.Name, h.Value)
		}
	}

	var staticBody []byte
	var bodyBuilder *BodyBuilder

	bodyPresent := len(method.Body) > 0 && string(method.Body) != "null"
	if bodyPresent {
		bb, err := NewBodyBuilder(method.Body)
		if err != nil {
			return nil, fmt.Errorf("body: %w", err)
		}
		if bb.HasFixtures() {
			bodyBuilder = bb
		} else {
			staticBody = method.Body
		}
	}

	fullyStatic := bodyBuilder == nil && len(dynHeaders) == 0 && len(dynQuery) == 0

	transport := &http.Transport{
		MaxIdleConnsPerHost: 512,
		MaxConnsPerHost:     512,
		IdleConnTimeout:     90 * time.Second,
	}

	return &PreparedMethod{
		TaskName:      taskName,
		HTTPMethod:    method.Method,
		URL:           parsedURL,
		LoadProfile:   method.LoadProfile,
		StaticHeaders: staticHeaders,
		StaticBody:    staticBody,
		DynHeaders:    dynHeaders,
		DynQuery:      dynQuery,
		BodyBuilder:   bodyBuilder,
		IsFullyStatic: fullyStatic,
		Transport:     transport,
	}, nil
}
