package fixture

import (
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ────────────────────────── Parse ──────────────────────────

func TestParse_StaticLiterals(t *testing.T) {
	cases := []string{"hello", "123", "", "no-dollar", "almost$not-fixture"}
	for _, input := range cases {
		f, ok, err := Parse(input)
		assert.NoError(t, err, "input=%q", input)
		assert.False(t, ok, "input=%q", input)
		assert.Nil(t, f, "input=%q", input)
	}
}

func TestParse_ValidExpressions(t *testing.T) {
	exprs := []string{
		"$rand(int, 1, 100)",
		"$rand(string, 10)",
		"$interval(int, 0, 9)",
		"$uuid()",
		"$timestamp()",
		"$seq(int)",
		"$seq(int, 42)",
		"$choice(a, b, c)",
	}
	for _, expr := range exprs {
		t.Run(expr, func(t *testing.T) {
			f, ok, err := Parse(expr)
			require.NoError(t, err)
			assert.True(t, ok)
			require.NotNil(t, f)
			assert.NotNil(t, f.Generate())
		})
	}
}

func TestParse_Errors(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"missing parens", "$rand"},
		{"unclosed paren", "$rand(int, 1, 100"},
		{"unknown function", "$unknown()"},
		{"rand no args", "$rand()"},
		{"rand int missing max", "$rand(int, 1)"},
		{"rand int min > max", "$rand(int, 100, 1)"},
		{"rand int bad min", "$rand(int, abc, 10)"},
		{"rand int bad max", "$rand(int, 1, abc)"},
		{"rand string no length", "$rand(string)"},
		{"rand string bad length", "$rand(string, abc)"},
		{"rand string zero length", "$rand(string, 0)"},
		{"rand string negative", "$rand(string, -5)"},
		{"rand unsupported type", "$rand(float, 1.0, 2.0)"},
		{"interval missing arg", "$interval(int, 1)"},
		{"interval bad min", "$interval(int, abc, 10)"},
		{"interval bad max", "$interval(int, 1, abc)"},
		{"interval min > max", "$interval(int, 100, 1)"},
		{"interval unsupported type", "$interval(float, 1, 10)"},
		{"seq unsupported type", "$seq(float)"},
		{"seq bad start", "$seq(int, abc)"},
		{"choice too few options", "$choice(only_one)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, ok, err := Parse(tc.input)
			assert.Error(t, err)
			assert.False(t, ok)
			assert.Nil(t, f)
		})
	}
}

// ────────────────────────── $seq — deterministic ──────────────────────────

func TestSeq_DefaultStart(t *testing.T) {
	f, ok, err := Parse("$seq(int)")
	require.NoError(t, err)
	require.True(t, ok)

	for want := int64(0); want < 10; want++ {
		assert.Equal(t, want, f.Generate(), "call #%d", want+1)
	}
}

func TestSeq_CustomStart(t *testing.T) {
	f, ok, err := Parse("$seq(int, 100)")
	require.NoError(t, err)
	require.True(t, ok)

	for want := int64(100); want < 110; want++ {
		assert.Equal(t, want, f.Generate(), "call #%d", want-99)
	}
}

func TestSeq_NegativeStart(t *testing.T) {
	f, ok, err := Parse("$seq(int, -5)")
	require.NoError(t, err)
	require.True(t, ok)

	for want := int64(-5); want < 5; want++ {
		assert.Equal(t, want, f.Generate())
	}
}

func TestSeq_ReturnsInt64(t *testing.T) {
	f, ok, err := Parse("$seq(int)")
	require.NoError(t, err)
	require.True(t, ok)

	_, isInt64 := f.Generate().(int64)
	assert.True(t, isInt64)
}

// ────────────────────────── $interval — deterministic ──────────────────────────

func TestInterval_CyclesThroughRange(t *testing.T) {
	f, ok, err := Parse("$interval(int, 5, 7)")
	require.NoError(t, err)
	require.True(t, ok)

	expected := []int64{5, 6, 7, 5, 6, 7}
	for i, want := range expected {
		assert.Equal(t, want, f.Generate(), "call #%d", i+1)
	}
}

func TestInterval_SingleValue(t *testing.T) {
	f, ok, err := Parse("$interval(int, 42, 42)")
	require.NoError(t, err)
	require.True(t, ok)

	for i := 0; i < 5; i++ {
		assert.Equal(t, int64(42), f.Generate(), "call #%d", i+1)
	}
}

func TestInterval_NegativeRange(t *testing.T) {
	f, ok, err := Parse("$interval(int, -3, -1)")
	require.NoError(t, err)
	require.True(t, ok)

	expected := []int64{-3, -2, -1, -3, -2, -1}
	for i, want := range expected {
		assert.Equal(t, want, f.Generate(), "call #%d", i+1)
	}
}

func TestInterval_LargeRange(t *testing.T) {
	f, ok, err := Parse("$interval(int, 0, 99)")
	require.NoError(t, err)
	require.True(t, ok)

	for i := int64(0); i < 200; i++ {
		assert.Equal(t, i%100, f.Generate(), "call #%d", i+1)
	}
}

func TestInterval_ReturnsInt64(t *testing.T) {
	f, ok, err := Parse("$interval(int, 1, 3)")
	require.NoError(t, err)
	require.True(t, ok)

	_, isInt64 := f.Generate().(int64)
	assert.True(t, isInt64)
}

// ────────────────────────── $rand int — non-deterministic ──────────────────────────

func TestRandInt_WithinRange(t *testing.T) {
	f, ok, err := Parse("$rand(int, 10, 20)")
	require.NoError(t, err)
	require.True(t, ok)

	for i := 0; i < 1000; i++ {
		v := f.Generate().(int64)
		assert.GreaterOrEqual(t, v, int64(10), "call #%d", i+1)
		assert.LessOrEqual(t, v, int64(20), "call #%d", i+1)
	}
}

func TestRandInt_EqualMinMax_Deterministic(t *testing.T) {
	f, ok, err := Parse("$rand(int, 7, 7)")
	require.NoError(t, err)
	require.True(t, ok)

	for i := 0; i < 100; i++ {
		assert.Equal(t, int64(7), f.Generate(), "call #%d", i+1)
	}
}

func TestRandInt_NegativeRange(t *testing.T) {
	f, ok, err := Parse("$rand(int, -50, -10)")
	require.NoError(t, err)
	require.True(t, ok)

	for i := 0; i < 1000; i++ {
		v := f.Generate().(int64)
		assert.GreaterOrEqual(t, v, int64(-50))
		assert.LessOrEqual(t, v, int64(-10))
	}
}

func TestRandInt_CoversBoundaries(t *testing.T) {
	f, ok, err := Parse("$rand(int, 1, 5)")
	require.NoError(t, err)
	require.True(t, ok)

	seen := make(map[int64]bool)
	for i := 0; i < 1000; i++ {
		seen[f.Generate().(int64)] = true
	}
	for v := int64(1); v <= 5; v++ {
		assert.True(t, seen[v], "value %d should appear in 1000 calls of $rand(int, 1, 5)", v)
	}
}

func TestRandInt_ReturnsInt64(t *testing.T) {
	f, ok, err := Parse("$rand(int, 1, 100)")
	require.NoError(t, err)
	require.True(t, ok)

	_, isInt64 := f.Generate().(int64)
	assert.True(t, isInt64)
}

// ────────────────────────── $rand string — non-deterministic ──────────────────────────

func TestRandString_CorrectLength(t *testing.T) {
	for _, length := range []int{1, 5, 10, 50, 128} {
		t.Run(fmt.Sprintf("len=%d", length), func(t *testing.T) {
			f, ok, err := Parse(fmt.Sprintf("$rand(string, %d)", length))
			require.NoError(t, err)
			require.True(t, ok)

			for i := 0; i < 50; i++ {
				s := f.Generate().(string)
				assert.Len(t, s, length, "call #%d", i+1)
			}
		})
	}
}

func TestRandString_AlphanumericOnly(t *testing.T) {
	f, ok, err := Parse("$rand(string, 100)")
	require.NoError(t, err)
	require.True(t, ok)

	pattern := regexp.MustCompile(`^[a-zA-Z0-9]+$`)
	for i := 0; i < 100; i++ {
		s := f.Generate().(string)
		assert.Regexp(t, pattern, s, "call #%d", i+1)
	}
}

func TestRandString_Uniqueness(t *testing.T) {
	f, ok, err := Parse("$rand(string, 20)")
	require.NoError(t, err)
	require.True(t, ok)

	seen := make(map[string]struct{}, 200)
	for i := 0; i < 200; i++ {
		s := f.Generate().(string)
		_, dup := seen[s]
		assert.False(t, dup, "duplicate string at call #%d", i+1)
		seen[s] = struct{}{}
	}
}

func TestRandString_ReturnsString(t *testing.T) {
	f, ok, err := Parse("$rand(string, 8)")
	require.NoError(t, err)
	require.True(t, ok)

	_, isString := f.Generate().(string)
	assert.True(t, isString)
}

// ────────────────────────── $uuid — non-deterministic ──────────────────────────

var uuidV4Pattern = regexp.MustCompile(
	`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`,
)

func TestUUID_V4Format(t *testing.T) {
	f, ok, err := Parse("$uuid()")
	require.NoError(t, err)
	require.True(t, ok)

	for i := 0; i < 100; i++ {
		s := f.Generate().(string)
		assert.Len(t, s, 36, "UUID length must be 36")
		assert.Regexp(t, uuidV4Pattern, s, "call #%d: %q", i+1, s)
	}
}

func TestUUID_Uniqueness(t *testing.T) {
	f, ok, err := Parse("$uuid()")
	require.NoError(t, err)
	require.True(t, ok)

	seen := make(map[string]struct{}, 1000)
	for i := 0; i < 1000; i++ {
		s := f.Generate().(string)
		_, dup := seen[s]
		assert.False(t, dup, "duplicate UUID at call #%d: %s", i+1, s)
		seen[s] = struct{}{}
	}
}

func TestUUID_ReturnsString(t *testing.T) {
	f, ok, err := Parse("$uuid()")
	require.NoError(t, err)
	require.True(t, ok)

	_, isString := f.Generate().(string)
	assert.True(t, isString)
}

// ────────────────────────── $timestamp — semi-deterministic ──────────────────────────

func TestTimestamp_CloseToNow(t *testing.T) {
	f, ok, err := Parse("$timestamp()")
	require.NoError(t, err)
	require.True(t, ok)

	before := time.Now().Unix()
	v := f.Generate().(int64)
	after := time.Now().Unix()

	assert.GreaterOrEqual(t, v, before, "timestamp must be >= time before Generate()")
	assert.LessOrEqual(t, v, after, "timestamp must be <= time after Generate()")
}

func TestTimestamp_MultipleCalls_NonDecreasing(t *testing.T) {
	f, ok, err := Parse("$timestamp()")
	require.NoError(t, err)
	require.True(t, ok)

	prev := f.Generate().(int64)
	for i := 0; i < 10; i++ {
		curr := f.Generate().(int64)
		assert.GreaterOrEqual(t, curr, prev, "call #%d", i+2)
		prev = curr
	}
}

func TestTimestamp_ReturnsInt64(t *testing.T) {
	f, ok, err := Parse("$timestamp()")
	require.NoError(t, err)
	require.True(t, ok)

	_, isInt64 := f.Generate().(int64)
	assert.True(t, isInt64)
}

// ────────────────────────── $choice — non-deterministic ──────────────────────────

func TestChoice_AlwaysFromOptions(t *testing.T) {
	f, ok, err := Parse("$choice(red, green, blue)")
	require.NoError(t, err)
	require.True(t, ok)

	allowed := map[string]bool{"red": true, "green": true, "blue": true}
	for i := 0; i < 1000; i++ {
		s := f.Generate().(string)
		assert.True(t, allowed[s], "call #%d: got %q, expected one of %v", i+1, s, allowed)
	}
}

func TestChoice_AllOptionsAppear(t *testing.T) {
	f, ok, err := Parse("$choice(alpha, beta, gamma)")
	require.NoError(t, err)
	require.True(t, ok)

	seen := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		seen[f.Generate().(string)] = true
	}
	assert.True(t, seen["alpha"], "'alpha' should appear in 1000 calls")
	assert.True(t, seen["beta"], "'beta' should appear in 1000 calls")
	assert.True(t, seen["gamma"], "'gamma' should appear in 1000 calls")
}

func TestChoice_TwoOptions(t *testing.T) {
	f, ok, err := Parse("$choice(yes, no)")
	require.NoError(t, err)
	require.True(t, ok)

	seen := make(map[string]bool)
	for i := 0; i < 100; i++ {
		seen[f.Generate().(string)] = true
	}
	assert.True(t, seen["yes"], "'yes' should appear")
	assert.True(t, seen["no"], "'no' should appear")
}

func TestChoice_ReturnsString(t *testing.T) {
	f, ok, err := Parse("$choice(a, b)")
	require.NoError(t, err)
	require.True(t, ok)

	_, isString := f.Generate().(string)
	assert.True(t, isString)
}
