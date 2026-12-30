package slidinglog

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

// clone returns an independent copy of s, since decide reuses the backing
// array of the state it is given.
func clone(s state) state {
	s.entries = append([]entry(nil), s.entries...)
	return s
}

func TestDecideSlidingSequence(t *testing.T) {
	// limit 3, window 10ns. An entry admitted at ts stops counting at ts+10.
	runSteps(t, params{limit: 3, window: 10}, []step{
		{0, 1, true, 2, 0},
		{3, 1, true, 1, 0},
		{5, 1, true, 0, 0},
		{6, 1, false, 0, 4}, // the entry at 0 expires at 10
		{9, 1, false, 0, 1},
		{10, 1, true, 0, 0},  // entry at 0 has just expired
		{11, 1, false, 0, 2}, // entry at 3 expires at 13
		{13, 1, true, 0, 0},
	})
}

func TestDecideNoBoundaryBurst(t *testing.T) {
	// A fixed window would admit 3 at t=9 and 3 more at t=10. A sliding log
	// must not: all 3 admitted at t=9 still count at t=10..18.
	runSteps(t, params{limit: 3, window: 10}, []step{
		{9, 3, true, 0, 0},
		{10, 1, false, 0, 9},
		{18, 1, false, 0, 1},
		{19, 3, true, 0, 0},
	})
}

func TestDecideWeightedRequestsAndExactRetry(t *testing.T) {
	// Entries: 2 units at t=0, 2 at t=1, 1 at t=2 (quota full).
	// A request for 3 units needs entries worth >= 3 to expire. The entry
	// at t=0 frees only 2, so it must wait for the one at t=1 as well.
	s := runSteps(t, params{limit: 5, window: 10}, []step{
		{0, 2, true, 3, 0},
		{1, 2, true, 1, 0},
		{2, 1, true, 0, 0},
		{3, 3, false, 0, 8}, // 1+10-3
		{3, 2, false, 0, 7}, // frees 2 at t=0's expiry: 0+10-3
		{3, 1, false, 0, 7},
	})
	_ = s
}

func TestDecideDeniedConsumesNothing(t *testing.T) {
	runSteps(t, params{limit: 4, window: 10}, []step{
		{0, 3, true, 1, 0},
		{1, 2, false, 1, 9}, // would need the entry at 0 to expire
		{1, 2, false, 1, 9}, // repeated denial changes nothing
		{2, 1, true, 0, 0},  // the 1 unit that was left is still there
	})
}

func TestDecideMergesEqualTimestamps(t *testing.T) {
	var s state
	exists := false
	for i := 0; i < 100; i++ {
		var d decision
		d, s = decide(s, exists, params{limit: 1000, window: 10}, 5, 1)
		exists = true
		if !d.allowed {
			t.Fatalf("request %d denied", i)
		}
	}
	if len(s.entries) != 1 || s.entries[0].n != 100 || s.used != 100 {
		t.Errorf("entries=%v used=%d, want a single merged entry of 100", s.entries, s.used)
	}
	// Merging must not change expiry: all 100 expire together at t=15.
	d, s := decide(s, true, params{limit: 1000, window: 10}, 14, 1000)
	if d.allowed || d.retryAfter != 1 {
		t.Errorf("got %+v, want denied with retry 1", d)
	}
	d, _ = decide(s, true, params{limit: 1000, window: 10}, 15, 1000)
	if !d.allowed {
		t.Errorf("got %+v, want allowed once the merged entry expired", d)
	}
}

func TestDecideFreshKeyIgnoresStaleState(t *testing.T) {
	junk := state{entries: []entry{{ts: 1000, n: 9}}, used: 9, last: 1000}
	d, s := decide(junk, false, params{limit: 3, window: 10}, 5, 1)
	if !d.allowed || d.remaining != 2 || s.last != 5 || len(s.entries) != 1 {
		t.Errorf("got %+v %+v, want a fresh log", d, s)
	}
}

func TestDecideBeforeEpoch(t *testing.T) {
	runSteps(t, params{limit: 1, window: 10}, []step{
		{-25, 1, true, 0, 0},
		{-20, 1, false, 0, 5},
		{-15, 1, true, 0, 0},
	})
}

func TestDecideClockRegressionNeverRefunds(t *testing.T) {
	p := params{limit: 2, window: 10}
	s := runSteps(t, p, []step{
		{20, 1, true, 1, 0},
		{25, 1, true, 0, 0},
	})

	// Time goes back to before both entries. A naive log would see them in
	// the future and might count them as not yet expired or ignore them;
	// either way it must not admit.
	d, s := decide(s, true, p, 3, 1)
	if d.allowed {
		t.Error("allowed after clock regression")
	}
	// Clamped to t=25: the entry at 20 expires at 30.
	if d.retryAfter != 5 {
		t.Errorf("retry = %d, want 5 (as if time stood still at 25)", int64(d.retryAfter))
	}
	if s.last != 25 {
		t.Errorf("last = %d, want 25", s.last)
	}

	// The log stays in order, so later normal progress works.
	d, _ = decide(s, true, p, 30, 1)
	if !d.allowed {
		t.Errorf("got %+v, want allowed at t=30", d)
	}
}

func TestDecideHugeLimitDoesNotOverflow(t *testing.T) {
	p := params{limit: math.MaxInt64, window: 10}
	s := runSteps(t, p, []step{
		{0, math.MaxInt64, true, 0, 0},
		{1, 1, false, 0, 9},
	})
	_ = s

	// used + n would overflow here; the check must avoid it.
	runSteps(t, p, []step{
		{0, math.MaxInt64 - 1, true, 1, 0},
		{1, math.MaxInt64 - 1, false, 1, 9},
	})
}

func TestDecideOneNanosecondWindow(t *testing.T) {
	runSteps(t, params{limit: 1, window: 1}, []step{
		{100, 1, true, 0, 0},
		{100, 1, false, 0, 1},
		{101, 1, true, 0, 0},
	})
}

func TestDecideHugeWindow(t *testing.T) {
	runSteps(t, params{limit: 2, window: math.MaxInt64}, []step{
		{0, 1, true, 1, 0},
		{math.MaxInt64 - 1, 1, true, 0, 0},
		{math.MaxInt64 - 1, 1, false, 0, 1},
	})
}

func TestDecideLimitOne(t *testing.T) {
	runSteps(t, params{limit: 1, window: 10}, []step{
		{0, 1, true, 0, 0},
		{9, 1, false, 0, 1},
		{10, 1, true, 0, 0},
	})
}

// TestDecideMemoryStaysBounded checks that expired entries are reclaimed:
// after a million requests the backing array is still tiny.
func TestDecideMemoryStaysBounded(t *testing.T) {
	p := params{limit: 5, window: 10}
	var s state
	exists := false
	for now := int64(0); now < 1_000_000; now++ {
		_, s = decide(s, exists, p, now, 1)
		exists = true
	}
	if live := len(s.entries) - s.head; live > 5 {
		t.Errorf("%d live entries, want at most 5", live)
	}
	if c := cap(s.entries); c > 128 {
		t.Errorf("cap = %d after 1e6 requests; expired entries are leaking", c)
	}
}

// TestDecideRetryAfterIsExact is a property test: for every denial, the
// same request is still denied one nanosecond before RetryAfter, and
// admitted exactly at RetryAfter, given no other traffic.
func TestDecideRetryAfterIsExact(t *testing.T) {
	for _, p := range []params{{1, 10}, {3, 10}, {5, 7}, {20, 1000}} {
		rng := rand.New(rand.NewSource(p.limit*100 + p.window))
		var s state
		exists := false
		now := int64(0)
		denials := 0
		for i := 0; i < 2000; i++ {
			now += rng.Int63n(p.window/2 + 2)
			n := 1 + rng.Int63n(minInt64(p.limit, 4))

			var d decision
			s, d = step1(s, exists, p, now, n)
			exists = true
			if d.allowed {
				continue
			}
			denials++
			if d.retryAfter < 1 || int64(d.retryAfter) > p.window {
				t.Fatalf("%+v step %d: retry %d outside [1, window]", p, i, int64(d.retryAfter))
			}
			r := int64(d.retryAfter)
			if early, _ := decide(clone(s), true, p, now+r-1, n); early.allowed {
				t.Fatalf("%+v step %d: admitted at retry-1 (retry=%d)", p, i, r)
			}
			if on, _ := decide(clone(s), true, p, now+r, n); !on.allowed {
				t.Fatalf("%+v step %d: still denied at retry=%d", p, i, r)
			}
		}
		if denials == 0 {
			t.Errorf("%+v: sweep never produced a denial; test is vacuous", p)
		}
	}
}

func step1(s state, exists bool, p params, now, n int64) (state, decision) {
	d, next := decide(s, exists, p, now, n)
	return next, d
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
