package slidingcounter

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

func TestDecideEstimateDecaysAcrossWindows(t *testing.T) {
	// limit 10, window 10ns. After 10 units in window [0,10), the estimate
	// at pos p of the next window is 10*(10-p)/10, so one unit fits from
	// pos 1, and each further nanosecond frees exactly one more.
	runSteps(t, params{limit: 10, window: 10}, []step{
		{0, 10, true, 0, 0},
		{10, 1, false, 0, 1}, // E=10 at pos 0
		{11, 1, true, 0, 0},  // E=9, +1 = 10
		{11, 1, false, 0, 1},
		{12, 1, true, 0, 0}, // E = 2 + 8
		{12, 1, false, 0, 1},
	})
}

func TestDecideFreshKeyAlignsToWindow(t *testing.T) {
	p := params{limit: 10, window: 10}
	d, s := decide(state{}, false, p, 25, 4)
	if !d.allowed || d.remaining != 6 {
		t.Errorf("got %+v, want allowed with 6 remaining", d)
	}
	if s.windowStart != 20 || s.cur != 4 || s.prev != 0 {
		t.Errorf("state = %+v, want windowStart=20 cur=4 prev=0", s)
	}
}

func TestDecideIgnoresStateWhenNotExists(t *testing.T) {
	junk := state{windowStart: 1000, cur: 9, prev: 9, last: 1000}
	d, s := decide(junk, false, params{limit: 3, window: 10}, 5, 1)
	if !d.allowed || s.windowStart != 0 || s.cur != 1 || s.prev != 0 {
		t.Errorf("got %+v %+v, want a fresh window at 0", d, s)
	}
}

func TestDecideSkippedWindowsForgetEverything(t *testing.T) {
	runSteps(t, params{limit: 10, window: 10}, []step{
		{0, 10, true, 0, 0},
		{20, 10, true, 0, 0}, // two windows later: prev is gone, not decayed
	})
}

func TestDecideAdjacentWindowRollPromotesCurrent(t *testing.T) {
	// Window [0,10) holds 4. At t=15 (pos 5 of the next window) those 4
	// weigh 4*5/10 = 2, so the unit fits: cur=1, remaining = 10-1-2 = 7.
	runSteps(t, params{limit: 10, window: 10}, []step{
		{3, 4, true, 6, 0},
		{15, 1, true, 7, 0},
	})
}

func TestDecideRetryNextWindowCases(t *testing.T) {
	p := params{limit: 10, window: 10}

	// The current window is full, so the next chance is in the next window.
	// At its pos 1, E = 10*9/10 = 9 and one more unit fits.
	runSteps(t, p, []step{
		{5, 10, true, 0, 0},
		{6, 1, false, 0, 5},
	})

	// A request as large as the limit needs the whole estimate to age out:
	// only once the window the 3 units were admitted in has fully passed.
	runSteps(t, p, []step{
		{0, 3, true, 7, 0},
		{1, 10, false, 7, 19},
	})

	// One more than fits right now but fits at the start of the next window.
	runSteps(t, params{limit: 3, window: 1}, []step{
		{0, 3, true, 0, 0},
		{0, 1, false, 0, 2},
	})
}

func TestDecideDeniedConsumesNothing(t *testing.T) {
	runSteps(t, params{limit: 10, window: 10}, []step{
		{0, 7, true, 3, 0},
		// Can't fit this window. In the next, 7 units decay as 7*(10-pos)/10
		// and 5 more fit once 7*(10-pos) <= 50, i.e. from pos 3: 10+3 = 13.
		{0, 5, false, 3, 13},
		{0, 5, false, 3, 13}, // repeated denial changes nothing
		{0, 3, true, 0, 0},   // the 3 units that were left are still there
	})
}

func TestDecideBeforeEpoch(t *testing.T) {
	runSteps(t, params{limit: 1, window: 10}, []step{
		{-25, 1, true, 0, 0},
		// With limit 1 a new unit needs the estimate to be exactly 0, which
		// only happens when the previous window has fully aged out.
		{-20, 1, false, 0, 10},
		{-19, 1, false, 0, 9},
		{-10, 1, true, 0, 0},
	})
}

func TestDecideClockRegressionNeverRefunds(t *testing.T) {
	p := params{limit: 10, window: 10}

	// A full window, then time goes back to before it.
	s := runSteps(t, p, []step{
		{25, 10, true, 0, 0},
	})
	d, s2 := decide(s, true, p, 3, 1)
	if d.allowed {
		t.Error("allowed after clock regression")
	}
	if s2.last != 25 {
		t.Errorf("last = %d, want 25 (regression clamped)", s2.last)
	}
	// As if still at t=25 (pos 5): 5 to the window end, then the 10 units
	// weigh 10*(10-pos')/10 and one fits from pos' 1. So 5 + 1 = 6.
	if d.retryAfter != 6 {
		t.Errorf("retry = %d, want 6", int64(d.retryAfter))
	}
	// Normal progress works afterwards.
	d, _ = decide(s2, true, p, 40, 10)
	if !d.allowed {
		t.Errorf("got %+v, want allowed once the old window is gone", d)
	}
}

func TestDecideHugeValuesDoNotOverflow(t *testing.T) {
	const max = math.MaxInt64
	tests := []struct {
		name string
		p    params
	}{
		{"max limit and window", params{limit: max, window: max}},
		{"max limit, tiny window", params{limit: max, window: 1}},
		{"tiny limit, max window", params{limit: 1, window: max}},
		{"max limit, window 7", params{limit: max, window: 7}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var s state
			exists := false
			now := int64(0)
			for i := 0; i < 40; i++ {
				for _, n := range []int64{1, tc.p.limit, tc.p.limit / 2, tc.p.limit - 1} {
					if n < 1 {
						continue
					}
					var d decision
					d, s = decide(s, exists, tc.p, now, n)
					exists = true
					if d.remaining < 0 || d.remaining > tc.p.limit {
						t.Fatalf("remaining %d outside [0, limit]", d.remaining)
					}
					if d.allowed && d.retryAfter != 0 {
						t.Fatalf("allowed with retry %v", d.retryAfter)
					}
					if !d.allowed && d.retryAfter <= 0 {
						t.Fatalf("denied with non-positive retry %v", d.retryAfter)
					}
					assertInvariants(t, s, tc.p)
				}
				now += tc.p.window/3 + 1
				if now < 0 { // wrapped; stop before leaving the time range
					return
				}
			}
		})
	}
}

func TestDecideOneNanosecondWindow(t *testing.T) {
	// With a 1ns window, the previous nanosecond still counts fully at
	// pos 0, so the limit applies across two consecutive nanoseconds.
	runSteps(t, params{limit: 2, window: 1}, []step{
		{100, 2, true, 0, 0},
		{100, 1, false, 0, 2}, // cur is full: only once both windows are past
		{101, 1, false, 0, 1}, // prev = 2 weighs 100%
		{102, 1, true, 1, 0},
	})
}

func TestDecideLimitOne(t *testing.T) {
	runSteps(t, params{limit: 1, window: 10}, []step{
		{0, 1, true, 0, 0},
		{9, 1, false, 0, 11}, // next window pos 1+: prev*(10-pos) must be <= 0
		{20, 1, true, 0, 0},
	})
}

// assertInvariants checks what must hold for every reachable state: the
// current window never exceeds the limit, and the estimate never exceeds the
// limit either.
func assertInvariants(t *testing.T, s state, p params) {
	t.Helper()
	if s.cur < 0 || s.cur > p.limit || s.prev < 0 || s.prev > p.limit {
		t.Fatalf("counts out of range: %+v (limit %d)", s, p.limit)
	}
	pos := s.last - s.windowStart
	if pos < 0 || pos >= p.window {
		t.Fatalf("last %d outside window starting %d (len %d)", s.last, s.windowStart, p.window)
	}
	if !admits(s, p, pos, 0) {
		t.Fatalf("estimate exceeds the limit: %+v (limit %d)", s, p.limit)
	}
}

// TestDecideRetryAfterIsExact is a property test: for every denial, the
// same request is still denied one nanosecond before RetryAfter, and
// admitted exactly at RetryAfter, given no other traffic. It also checks the
// invariants after every step.
func TestDecideRetryAfterIsExact(t *testing.T) {
	for _, p := range []params{
		{1, 10}, {2, 10}, {3, 1}, {5, 7}, {10, 10}, {10, 1000}, {100, 999}, {7, 2},
	} {
		rng := rand.New(rand.NewSource(p.limit*1000 + p.window))
		var s state
		exists := false
		now := int64(0)
		denials := 0
		for i := 0; i < 4000; i++ {
			now += rng.Int63n(p.window/2 + 2)
			if rng.Intn(100) == 0 {
				now += p.window * (1 + rng.Int63n(3))
			}
			n := 1 + rng.Int63n(min64(p.limit, 6))
			if rng.Intn(15) == 0 {
				n = p.limit
			}

			var d decision
			d, s = decide(s, exists, p, now, n)
			exists = true
			assertInvariants(t, s, p)
			if d.allowed {
				continue
			}
			denials++
			r := int64(d.retryAfter)
			if r < 1 || r > 2*p.window {
				t.Fatalf("%+v step %d: retry %d outside [1, 2*window]", p, i, r)
			}
			if early, _ := decide(s, true, p, now+r-1, n); early.allowed {
				t.Fatalf("%+v step %d (state %+v n=%d): admitted at retry-1 (retry=%d)", p, i, s, n, r)
			}
			if on, _ := decide(s, true, p, now+r, n); !on.allowed {
				t.Fatalf("%+v step %d (state %+v n=%d): still denied at retry=%d", p, i, s, n, r)
			}
		}
		if denials < 50 {
			t.Errorf("%+v: only %d denials; test is nearly vacuous", p, denials)
		}
	}
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func TestFloorDiv(t *testing.T) {
	tests := []struct{ a, b, c, want uint64 }{
		{9, 10, 7, 12},
		{0, 10, 7, 0},
		{math.MaxInt64, 1, 1, math.MaxInt64},
		// 2^126-ish / 1 does not fit in 64 bits: saturate, meaning "at least
		// 2^64", which is more than any window.
		{math.MaxInt64, math.MaxInt64, 1, math.MaxUint64},
		{math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64},
	}
	for _, tc := range tests {
		if got := floorDiv(tc.a, tc.b, tc.c); got != tc.want {
			t.Errorf("floorDiv(%d, %d, %d) = %d, want %d", tc.a, tc.b, tc.c, got, tc.want)
		}
	}
}

// remaining never reports a negative amount, even for a state that breaks
// the invariant estimate <= limit (which decide itself never produces).
func TestRemainingClampsAtZero(t *testing.T) {
	p := params{limit: 10, window: 10}
	if got := remaining(state{cur: 10, prev: 10}, p, 0); got != 0 {
		t.Errorf("remaining = %d, want 0", got)
	}
}

func TestSaturate(t *testing.T) {
	if got := saturate(math.MaxInt64); got != math.MaxInt64 {
		t.Errorf("saturate(MaxInt64) = %v", got)
	}
	if got := saturate(math.MaxInt64 + 1); got != math.MaxInt64 {
		t.Errorf("saturate(MaxInt64+1) = %v, want MaxInt64", got)
	}
}
