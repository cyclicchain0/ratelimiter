package tokenbucket

import (
	"math"
	"math/rand"
	"testing"
	"time"
)

type step struct {
	now         int64
	n           int64
	wantAllowed bool
	wantRemain  int64
	wantRetry   time.Duration
}

// runSteps threads state through decide and checks every step.
func runSteps(t *testing.T, p params, steps []step) state {
	t.Helper()
	var s state
	exists := false
	for i, st := range steps {
		var d decision
		d, s = decide(s, exists, p, st.now, st.n)
		exists = true
		if d.allowed != st.wantAllowed || d.remaining != st.wantRemain || d.retryAfter != st.wantRetry {
			t.Errorf("step %d (now=%d n=%d): got allowed=%v remaining=%d retry=%d, want allowed=%v remaining=%d retry=%d",
				i, st.now, st.n, d.allowed, d.remaining, int64(d.retryAfter),
				st.wantAllowed, st.wantRemain, int64(st.wantRetry))
		}
	}
	return s
}

func TestDecideBurstThenSteadyRefill(t *testing.T) {
	// capacity 3, one token per 10ns; a fresh bucket starts full.
	runSteps(t, params{rate: 1, per: 10, capacity: 3}, []step{
		{0, 1, true, 2, 0},
		{0, 1, true, 1, 0},
		{0, 1, true, 0, 0},
		{0, 1, false, 0, 10},
		{5, 1, false, 0, 5},
		{10, 1, true, 0, 0},
		{15, 1, false, 0, 5},
		{20, 1, true, 0, 0},
		{40, 2, true, 0, 0}, // 20ns idle banks 2 tokens
	})
}

func TestDecideFreshBucketIsFull(t *testing.T) {
	p := params{rate: 1, per: 10, capacity: 5}
	d, s := decide(state{}, false, p, 1234, 5)
	if !d.allowed || d.remaining != 0 || s.last != 1234 {
		t.Errorf("got %+v %+v, want the whole bucket admitted at once", d, s)
	}
}

func TestDecideIgnoresStateWhenNotExists(t *testing.T) {
	p := params{rate: 1, per: 10, capacity: 3}
	junk := state{tokens: 0, frac: 7, last: 1 << 40}
	d, s := decide(junk, false, p, 5, 1)
	if !d.allowed || d.remaining != 2 || s.last != 5 || s.frac != 0 {
		t.Errorf("got %+v %+v, want a fresh full bucket", d, s)
	}
}

func TestDecideCapsAtCapacity(t *testing.T) {
	p := params{rate: 1, per: 10, capacity: 3}
	runSteps(t, p, []step{
		{0, 3, true, 0, 0},
		{1_000_000, 3, true, 0, 0}, // a long idle gap banks only 3, not 100000
		{1_000_000, 1, false, 0, 10},
	})
}

func TestDecideDeniedConsumesNothing(t *testing.T) {
	runSteps(t, params{rate: 1, per: 10, capacity: 5}, []step{
		{0, 3, true, 2, 0},
		{0, 3, false, 2, 10}, // short one token
		{0, 3, false, 2, 10}, // repeated denial changes nothing
		{0, 2, true, 0, 0},   // the two tokens that were left are still there
	})
}

func TestDecideWeightedRetryIsExact(t *testing.T) {
	// rate 3 per 10ns: a token every 3.33ns. Empty the bucket, then ask for 4.
	p := params{rate: 3, per: 10, capacity: 10}
	runSteps(t, p, []step{
		{0, 10, true, 0, 0},
		{0, 4, false, 0, 14}, // ceil(4*10/3) = ceil(13.33)
		{1, 4, false, 0, 13}, // 3 units banked; ceil((40-3)/3) = ceil(12.33)
		{2, 4, false, 0, 12}, // 6 units; ceil(34/3) = ceil(11.33)
		{14, 4, true, 0, 0},  // 42 units = 4 tokens, 0.2 of a token carried
	})
}

func TestDecideFractionDoesNotDrift(t *testing.T) {
	// rate 3 per 10ns means exactly 3 tokens every 10ns, even though no
	// single nanosecond earns a whole token. Observing one nanosecond at a
	// time for 1000 steps must give exactly 300 tokens.
	p := params{rate: 3, per: 10, capacity: math.MaxInt64}
	s := state{tokens: 0, last: 0}
	for now := int64(1); now <= 1000; now++ {
		s = s.refill(p, now)
	}
	if s.tokens != 300 || s.frac != 0 {
		t.Errorf("tokens=%d frac=%d, want exactly 300 and 0", s.tokens, s.frac)
	}
}

// TestRefillIsAssociative: observing a span in many small steps must yield
// exactly the same state as observing it in one step.
func TestRefillIsAssociative(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		p := params{
			rate:     1 + rng.Int63n(1000),
			per:      1 + rng.Int63n(1_000_000),
			capacity: 1 + rng.Int63n(1_000_000),
		}
		start := state{tokens: rng.Int63n(p.capacity), last: 1000}
		start.frac = rng.Int63n(p.per)

		total := rng.Int63n(3 * p.per)
		oneShot := start.refill(p, start.last+total)

		stepped := start
		at := start.last
		end := start.last + total
		for at < end {
			at += 1 + rng.Int63n(end-at) // 1..end-at, never past end
			stepped = stepped.refill(p, at)
		}
		if oneShot != stepped {
			t.Fatalf("params %+v: one step %+v != many steps %+v", p, oneShot, stepped)
		}
	}
}

func TestDecideClockRegression(t *testing.T) {
	p := params{rate: 1, per: 10, capacity: 2}
	s := runSteps(t, p, []step{
		{100, 2, true, 0, 0},
		{105, 1, false, 0, 5}, // half-way to the next token
	})

	// The clock jumps back to before the bucket was drained.
	d, s := decide(s, true, p, 3, 1)
	if d.allowed {
		t.Error("admitted after a clock regression")
	}
	if d.retryAfter != 5 {
		t.Errorf("retry = %d, want 5 (as if time stood still at 105)", int64(d.retryAfter))
	}
	if s.last != 105 {
		t.Errorf("last = %d, want 105", s.last)
	}

	// Time then catches up normally; nothing was lost or double counted.
	d, _ = decide(s, true, p, 110, 1)
	if !d.allowed {
		t.Errorf("got %+v, want admitted at t=110", d)
	}
}

func TestDecideExtremeParametersDoNotPanicOrOverflow(t *testing.T) {
	const max = math.MaxInt64
	tests := []struct {
		name string
		p    params
	}{
		{"everything max", params{rate: max, per: max, capacity: max}},
		{"huge rate, 1ns period", params{rate: max, per: 1, capacity: max}},
		{"1 token per max ns", params{rate: 1, per: max, capacity: max}},
		{"huge rate, small capacity", params{rate: max, per: 1, capacity: 1}},
		{"huge period, small rate", params{rate: 1, per: max, capacity: 1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Drain, then wait a huge and a tiny interval, then a request
			// that can never be satisfied soon.
			var s state
			d, s := decide(s, false, tc.p, 0, tc.p.capacity)
			if !d.allowed {
				t.Fatalf("draining a fresh bucket: %+v", d)
			}
			for _, now := range []int64{0, 1, 2, 1 << 40, max - 1, max} {
				d, s = decide(s, true, tc.p, now, 1)
				if d.remaining < 0 || d.remaining > tc.p.capacity {
					t.Fatalf("now=%d: remaining %d outside [0, capacity]", now, d.remaining)
				}
				if d.allowed && d.retryAfter != 0 {
					t.Fatalf("now=%d: allowed with retry %v", now, d.retryAfter)
				}
				if !d.allowed && d.retryAfter <= 0 {
					t.Fatalf("now=%d: denied with non-positive retry %v", now, d.retryAfter)
				}
			}
		})
	}
}

func TestDecideRetrySaturates(t *testing.T) {
	// One token per MaxInt64 ns, ask for MaxInt64 tokens: the true wait is
	// MaxInt64^2 ns, which cannot be represented.
	p := params{rate: 1, per: math.MaxInt64, capacity: math.MaxInt64}
	_, s := decide(state{}, false, p, 0, math.MaxInt64)
	d, _ := decide(s, true, p, 0, math.MaxInt64)
	if d.allowed || d.retryAfter != math.MaxInt64 {
		t.Errorf("got %+v, want denied with saturated retry", d)
	}
}

func TestDecideOneNanosecondPeriod(t *testing.T) {
	// One token per nanosecond.
	runSteps(t, params{rate: 1, per: 1, capacity: 1}, []step{
		{100, 1, true, 0, 0},
		{100, 1, false, 0, 1},
		{101, 1, true, 0, 0},
	})
}

func TestDecideCapacityOne(t *testing.T) {
	runSteps(t, params{rate: 1, per: 10, capacity: 1}, []step{
		{0, 1, true, 0, 0},
		{9, 1, false, 0, 1},
		{10, 1, true, 0, 0},
	})
}

func TestDecideBurstSmallerThanRate(t *testing.T) {
	// 1000 tokens per 10ns but capacity 2: bursts are capped at 2, yet the
	// steady rate (100 per ns) is far above anything one key can use.
	runSteps(t, params{rate: 1000, per: 10, capacity: 2}, []step{
		{0, 2, true, 0, 0},
		{0, 1, false, 0, 1},
		{1, 2, true, 0, 0},
	})
}

func TestDecideBeforeEpoch(t *testing.T) {
	runSteps(t, params{rate: 1, per: 10, capacity: 1}, []step{
		{-25, 1, true, 0, 0},
		{-20, 1, false, 0, 5},
		{-15, 1, true, 0, 0},
	})
}

// TestDecideRetryAfterIsExact is a property test: for every denial, the
// same request is still denied one nanosecond before RetryAfter, and
// admitted exactly at RetryAfter, given no other traffic.
func TestDecideRetryAfterIsExact(t *testing.T) {
	for _, p := range []params{
		{1, 10, 1}, {3, 10, 10}, {7, 1000, 5}, {1000, 1_000_000, 2}, {1, 1, 4}, {999, 1_000_000, 100},
	} {
		rng := rand.New(rand.NewSource(p.rate*7 + p.per + p.capacity))
		var s state
		exists := false
		now := int64(0)
		denials := 0
		for i := 0; i < 3000; i++ {
			now += rng.Int63n(p.per*2/p.rate + 2)
			n := 1 + rng.Int63n(min64(p.capacity, 4))

			var d decision
			d, s = decide(s, exists, p, now, n)
			exists = true
			if d.allowed {
				continue
			}
			denials++
			r := int64(d.retryAfter)
			if r < 1 {
				t.Fatalf("%+v step %d: denied with retry %d", p, i, r)
			}
			if early, _ := decide(s, true, p, now+r-1, n); early.allowed {
				t.Fatalf("%+v step %d: admitted at retry-1 (retry=%d)", p, i, r)
			}
			if on, _ := decide(s, true, p, now+r, n); !on.allowed {
				t.Fatalf("%+v step %d: still denied at retry=%d", p, i, r)
			}
		}
		if denials == 0 {
			t.Errorf("%+v: never produced a denial; test is vacuous", p)
		}
	}
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

// TestDecideRetrySaturatesWhenQuotientFitsUint64 covers the second
// saturation path: the 128-bit quotient is below 2^64 (so Div64 is safe) but
// above MaxInt64 (so it is not a valid Duration).
func TestDecideRetrySaturatesWhenQuotientFitsUint64(t *testing.T) {
	p := params{rate: 1<<62 + 5, per: math.MaxInt64, capacity: math.MaxInt64}
	_, s := decide(state{}, false, p, 0, math.MaxInt64)
	d, _ := decide(s, true, p, 0, math.MaxInt64)
	if d.allowed || d.retryAfter != math.MaxInt64 {
		t.Errorf("got %+v, want denied with saturated retry", d)
	}
}
