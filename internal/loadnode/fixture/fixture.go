package fixture

import (
	"crypto/rand"
	"fmt"
	mrand "math/rand/v2"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Fixture generates a dynamic value on each invocation.
// The returned type matches the fixture semantics:
// int-based fixtures return int64, string-based return string, etc.
type Fixture interface {
	Generate() interface{}
}

// Parse checks whether raw is a fixture expression (starts with "$").
// Returns (fixture, true, nil) for a valid expression,
// (nil, false, nil) for a static literal,
// or (nil, false, err) when the expression is malformed.
func Parse(raw string) (Fixture, bool, error) {
	if !strings.HasPrefix(raw, "$") {
		return nil, false, nil
	}
	f, err := parseExpr(raw)
	if err != nil {
		return nil, false, err
	}
	return f, true, nil
}

func parseExpr(expr string) (Fixture, error) {
	open := strings.Index(expr, "(")
	if open < 0 || !strings.HasSuffix(expr, ")") {
		return nil, fmt.Errorf("invalid fixture syntax: %q", expr)
	}
	name := expr[1:open]
	argsRaw := expr[open+1 : len(expr)-1]
	args := splitArgs(argsRaw)

	switch name {
	case "rand":
		return parseRand(args)
	case "interval":
		return parseInterval(args)
	case "uuid":
		return &uuidFixture{}, nil
	case "timestamp":
		return &timestampFixture{}, nil
	case "seq":
		return parseSeq(args)
	case "choice":
		return parseChoice(args)
	default:
		return nil, fmt.Errorf("unknown fixture function %q", name)
	}
}

func splitArgs(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		out = append(out, strings.TrimSpace(p))
	}
	return out
}

// --------------- $rand ---------------

func parseRand(args []string) (Fixture, error) {
	if len(args) < 2 {
		return nil, fmt.Errorf("$rand requires at least 2 args: type and params")
	}
	switch args[0] {
	case "int":
		if len(args) != 3 {
			return nil, fmt.Errorf("$rand(int, min, max) requires exactly 3 args")
		}
		min, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("$rand int min: %w", err)
		}
		max, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("$rand int max: %w", err)
		}
		if min > max {
			return nil, fmt.Errorf("$rand(int): min %d > max %d", min, max)
		}
		return &randIntFixture{min: min, max: max}, nil

	case "string":
		if len(args) != 2 {
			return nil, fmt.Errorf("$rand(string, length) requires exactly 2 args")
		}
		length, err := strconv.Atoi(args[1])
		if err != nil {
			return nil, fmt.Errorf("$rand string length: %w", err)
		}
		if length <= 0 {
			return nil, fmt.Errorf("$rand(string): length must be > 0")
		}
		return &randStringFixture{length: length}, nil

	default:
		return nil, fmt.Errorf("$rand: unsupported type %q", args[0])
	}
}

type randIntFixture struct{ min, max int64 }

func (f *randIntFixture) Generate() interface{} {
	if f.min == f.max {
		return f.min
	}
	return f.min + mrand.Int64N(f.max-f.min+1)
}

const alphanumeric = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

type randStringFixture struct{ length int }

func (f *randStringFixture) Generate() interface{} {
	buf := make([]byte, f.length)
	for i := range buf {
		buf[i] = alphanumeric[mrand.IntN(len(alphanumeric))]
	}
	return string(buf)
}

// --------------- $interval ---------------
// Deterministic round-robin through [min, max].

func parseInterval(args []string) (Fixture, error) {
	if len(args) != 3 {
		return nil, fmt.Errorf("$interval(type, min, max) requires exactly 3 args")
	}
	switch args[0] {
	case "int":
		min, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("$interval min: %w", err)
		}
		max, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("$interval max: %w", err)
		}
		if min > max {
			return nil, fmt.Errorf("$interval(int): min %d > max %d", min, max)
		}
		return &intervalFixture{min: min, rangeSize: max - min + 1}, nil
	default:
		return nil, fmt.Errorf("$interval: unsupported type %q", args[0])
	}
}

type intervalFixture struct {
	min       int64
	rangeSize int64
	counter   atomic.Int64
}

func (f *intervalFixture) Generate() interface{} {
	idx := f.counter.Add(1) - 1
	return f.min + (idx % f.rangeSize)
}

// --------------- $uuid ---------------

type uuidFixture struct{}

func (f *uuidFixture) Generate() interface{} {
	var buf [16]byte
	_, _ = rand.Read(buf[:])
	buf[6] = (buf[6] & 0x0f) | 0x40 // version 4
	buf[8] = (buf[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		buf[0:4], buf[4:6], buf[6:8], buf[8:10], buf[10:16])
}

// --------------- $timestamp ---------------

type timestampFixture struct{}

func (f *timestampFixture) Generate() interface{} {
	return time.Now().Unix()
}

// --------------- $seq ---------------

func parseSeq(args []string) (Fixture, error) {
	if len(args) < 1 {
		return nil, fmt.Errorf("$seq requires type argument")
	}
	switch args[0] {
	case "int":
		start := int64(0)
		if len(args) >= 2 {
			v, err := strconv.ParseInt(args[1], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("$seq start: %w", err)
			}
			start = v
		}
		sf := &seqFixture{}
		sf.counter.Store(start)
		return sf, nil
	default:
		return nil, fmt.Errorf("$seq: unsupported type %q", args[0])
	}
}

type seqFixture struct{ counter atomic.Int64 }

func (f *seqFixture) Generate() interface{} {
	return f.counter.Add(1) - 1
}

// --------------- $choice ---------------

func parseChoice(args []string) (Fixture, error) {
	if len(args) < 2 {
		return nil, fmt.Errorf("$choice requires at least 2 options")
	}
	return &choiceFixture{options: args}, nil
}

type choiceFixture struct{ options []string }

func (f *choiceFixture) Generate() interface{} {
	return f.options[mrand.IntN(len(f.options))]
}
