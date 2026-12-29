package fixedwindow

import (
	"math"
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
func runSteps(t *testing.T, p params, steps []step) {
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
}

func TestDecideSequenceAcrossWindowBoundary(t *testing.T) {
	// limit 3, window 10ns: windows are [0,10), [10,20), ...
	runSteps(t, params{limit: 3, window: 10}, []step{
		{0, 1, true, 2, 0},
		{5, 2, true, 0, 0},
		{6, 1, false, 0, 4}, // retry = window end (10) - now (6)
		{9, 1, false, 0, 1},
		{10, 1, true, 2, 0},   // exactly on the boundary: new window
		{10, 3, false, 2, 10}, // too big for what's left; consumes nothing
		{10, 2, true, 0, 0},   // proves the denial above did not consume
	})
}

func TestDecideFreshKeyAlignsToWindow(t *testing.T) {
	p := params{limit: 3, window: 10}
	d, s := decide(state{}, false, p, 25, 1)
	if !d.allowed || d.remaining != 2 {
		t.Errorf("got %+v, want allowed with 2 remaining", d)
	}
	if s.windowStart != 20 || s.count != 1 {
		t.Errorf("state = %+v, want windowStart=20 count=1", s)
	}
}

func TestDecideIgnoresStateWhenNotExists(t *testing.T) {
	p := params{limit: 3, window: 10}
	junk := state{windowStart: 1000, count: 3}
	d, s := decide(junk, false, p, 5, 1)
	if !d.allowed || s.windowStart != 0 || s.count != 1 {
		t.Errorf("got %+v %+v, want fresh window at 0", d, s)
	}
}

func TestDecideSkippedWindowsStartFresh(t *testing.T) {
	runSteps(t, params{limit: 2, window: 10}, []step{
		{0, 2, true, 0, 0},
		{1, 1, false, 0, 9},
		{1005, 1, true, 1, 0}, // many windows later: quota is full again
	})
}

func TestDecideBeforeEpoch(t *testing.T) {
	// -3 lies in window [-10, 0); floor alignment, not truncation.
	p := params{limit: 1, window: 10}
	d, s := decide(state{}, false, p, -3, 1)
	if !d.allowed || s.windowStart != -10 {
		t.Fatalf("got %+v %+v, want allowed in window starting at -10", d, s)
	}
	d, _ = decide(s, true, p, -3, 1)
	if d.allowed || d.retryAfter != 3 {
		t.Errorf("got %+v, want denied with retry 3", d)
	}
}

func TestDecideClockRegressionNeverRefunds(t *testing.T) {
	p := params{limit: 2, window: 10}
	s := state{windowStart: 20, count: 2}

	// Time jumps back into an earlier window.
	d, next := decide(s, true, p, 12, 1)
	if d.allowed {
		t.Error("allowed after clock regression; quota must not be refunded")
	}
	if d.retryAfter != 10 {
		t.Errorf("retry = %d, want 10 (clamped to window start, never negative or > window)", int64(d.retryAfter))
	}
	if next != s {
		t.Errorf("state changed on denial: %+v -> %+v", s, next)
	}

	// Regression within the current window is just an earlier timestamp.
	d, _ = decide(state{windowStart: 20, count: 1}, true, p, 21, 1)
	if !d.allowed || d.remaining != 0 {
		t.Errorf("got %+v, want allowed", d)
	}
}

func TestDecideRetryAfterNeverExceedsWindow(t *testing.T) {
	p := params{limit: 1, window: 10}
	for now := int64(-25); now < 45; now++ {
		_, s := decide(state{}, false, p, now, 1)
		d, _ := decide(s, true, p, now, 1)
		if d.allowed {
			t.Fatalf("now=%d: second request allowed", now)
		}
		if d.retryAfter < 1 || d.retryAfter > 10 {
			t.Errorf("now=%d: retry = %d, want within [1,10]", now, int64(d.retryAfter))
		}
	}
}

func TestDecideHugeLimitDoesNotOverflow(t *testing.T) {
	p := params{limit: math.MaxInt64, window: 10}

	d, s := decide(state{}, false, p, 0, math.MaxInt64)
	if !d.allowed || d.remaining != 0 {
		t.Fatalf("got %+v, want full quota allowed", d)
	}
	d, _ = decide(s, true, p, 1, 1)
	if d.allowed || d.remaining != 0 {
		t.Errorf("got %+v, want denied with 0 remaining", d)
	}

	// count+n would overflow here; the check must be written to avoid it.
	d, s = decide(state{}, false, p, 0, math.MaxInt64-1)
	if !d.allowed {
		t.Fatalf("got %+v, want allowed", d)
	}
	d, _ = decide(s, true, p, 0, math.MaxInt64-1)
	if d.allowed || d.remaining != 1 {
		t.Errorf("got %+v, want denied with 1 remaining", d)
	}
}

func TestDecideOneNanosecondWindow(t *testing.T) {
	runSteps(t, params{limit: 1, window: 1}, []step{
		{100, 1, true, 0, 0},
		{100, 1, false, 0, 1}, // same nanosecond: same window
		{101, 1, true, 0, 0},  // next nanosecond: new window
	})
}

func TestDecideLimitOne(t *testing.T) {
	runSteps(t, params{limit: 1, window: 10}, []step{
		{0, 1, true, 0, 0},
		{9, 1, false, 0, 1},
		{10, 1, true, 0, 0},
	})
}

func TestDecideHugeWindow(t *testing.T) {
	p := params{limit: 2, window: math.MaxInt64}
	runSteps(t, p, []step{
		{0, 1, true, 1, 0},
		{math.MaxInt64 - 1, 1, true, 0, 0},
		{math.MaxInt64 - 1, 1, false, 0, 1},
	})
}
