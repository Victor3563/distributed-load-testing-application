package loadnode

import (
	"encoding/json"
	"fmt"

	"github.com/FoggGhostt/distributed-load-testing-application/internal/loadnode/fixture"
)

// BodyBuilder holds a parsed JSON body tree that may contain fixture
// expressions. Call Build() to produce concrete JSON bytes — fixture
// slots are resolved on every invocation.
type BodyBuilder struct {
	root       bodyNode
	hasDynamic bool
}

func NewBodyBuilder(raw json.RawMessage) (*BodyBuilder, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return &BodyBuilder{root: &bliteral{value: nil}}, nil
	}

	var parsed interface{}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("unmarshal body template: %w", err)
	}

	node, dynamic, err := buildBodyNode(parsed)
	if err != nil {
		return nil, err
	}
	return &BodyBuilder{root: node, hasDynamic: dynamic}, nil
}

func (b *BodyBuilder) Build() ([]byte, error) {
	return json.Marshal(b.root.resolve())
}

func (b *BodyBuilder) HasFixtures() bool {
	return b.hasDynamic
}

// --- body node tree ---

type bodyNode interface {
	resolve() interface{}
}

type bliteral struct{ value interface{} }

func (n *bliteral) resolve() interface{} { return n.value }

type bfixture struct{ f fixture.Fixture }

func (n *bfixture) resolve() interface{} { return n.f.Generate() }

type bobject struct{ pairs []bpair }
type bpair struct {
	key string
	val bodyNode
}

func (n *bobject) resolve() interface{} {
	m := make(map[string]interface{}, len(n.pairs))
	for _, p := range n.pairs {
		m[p.key] = p.val.resolve()
	}
	return m
}

type barray struct{ items []bodyNode }

func (n *barray) resolve() interface{} {
	out := make([]interface{}, len(n.items))
	for i, item := range n.items {
		out[i] = item.resolve()
	}
	return out
}

func buildBodyNode(v interface{}) (bodyNode, bool, error) {
	switch val := v.(type) {
	case map[string]interface{}:
		obj := &bobject{}
		dynamic := false
		for k, child := range val {
			cn, cd, err := buildBodyNode(child)
			if err != nil {
				return nil, false, fmt.Errorf("key %q: %w", k, err)
			}
			obj.pairs = append(obj.pairs, bpair{key: k, val: cn})
			dynamic = dynamic || cd
		}
		return obj, dynamic, nil

	case []interface{}:
		arr := &barray{items: make([]bodyNode, len(val))}
		dynamic := false
		for i, item := range val {
			cn, cd, err := buildBodyNode(item)
			if err != nil {
				return nil, false, fmt.Errorf("index %d: %w", i, err)
			}
			arr.items[i] = cn
			dynamic = dynamic || cd
		}
		return arr, dynamic, nil

	case string:
		f, ok, err := fixture.Parse(val)
		if err != nil {
			return nil, false, fmt.Errorf("fixture %q: %w", val, err)
		}
		if ok {
			return &bfixture{f: f}, true, nil
		}
		return &bliteral{value: val}, false, nil

	default:
		return &bliteral{value: val}, false, nil
	}
}
