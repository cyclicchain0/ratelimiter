package leakybucket

import (
	"math"
	"math/big"
	"math/rand"
	"testing"
	"time"
)

const sec = int64(time.Second)

func mkParams(rate, per, depth int64) params { return newParams(rate, per, depth) }

type step struct {
	at          int64 // ns
	n           int64
	wantAllowed bool
	wantRemain  int64
	wantDelay   time.Duration
	wantRetry   time.Duration
}

func runSteps(t *testing.T, p params, steps []step) state {
	t.Helper()
	var s state
	exists := false
	for i, st := range steps {
		var d decision
		d, s = decide(s, exists, p, st.at, st.n)
		exists = true
		if d.allowed != st.wantAllowed || d.remaining != st.wantRemain ||
			d.delay != st.wantDelay || d.retryAfter != st.wantRetry {
			t.Fatalf("step %d (t=%d n=%d): got %+v, want allowed=%v remaining=%d delay=%v retry=%v",
				i, st.at, st.n, d, st.wantAllowed, st.wantRemain, st.wantDelay, st.wantRetry)
		}
	}
	return s
}

func TestU128(t *testing.T) {
	a := u128{1, 5}
	b := u128{0, math.MaxUint64}
	if a.cmp(b) != 1 || b.cmp(a) != -1 || a.cmp(a) != 0 {
		t.Fatal("cmp hi")
	}
	if (u128{2, 1}).cmp(u128{2, 3}) != -1 || (u128{2, 3}).cmp(u128{2, 1}) != 1 {
		t.Fatal("cmp lo")
	}
	if got := b.add(u128{0, 1}); got != (u128{1, 0}) {
		t.Fatalf("add carry: %+v", got)
	}
	if got := (u128{1, 0}).sub(u128{0, 1}); got != b {
		t.Fatalf("sub borrow: %+v", got)
	}
	if !(u128{}).isZero() || a.isZero() {
		t.Fatal("isZero")
	}
	// ceilDiv: exact, rounded up, and overflow reporting.
	if q, ok := (u128{0, 10}).ceilDiv(5); !ok || q != 2 {
		t.Fatalf("10/5 = %d %v", q, ok)
	}
	if q, ok := (u128{0, 11}).ceilDiv(5); !ok || q != 3 {
		t.Fatalf("11/5 = %d %v", q, ok)
	}
	if _, ok := (u128{1, 0}).ceilDiv(1); ok {
		t.Fatal("2^64/1 should not fit")
	}
	// a.lo + d-1 carries into hi, and the quotient still fits.
	if q, ok := (u128{0, math.MaxUint64}).ceilDiv(2); !ok || q != 1<<63 {
		t.Fatalf("carry case: %d %v", q, ok)
	}
	// a.hi + carry overflows 128 bits: must report, not panic.
	if _, ok := (u128{math.MaxUint64, math.MaxUint64}).ceilDiv(2); ok {
		t.Fatal("128-bit overflow should not fit")
	}
}

func TestDecideFreshBucketIsEmpty(t *testing.T) {
	// 10/s, depth 5. First request has no delay.
	p := mkParams(10, sec, 5)
	runSteps(t, p, []step{{at: 0, n: 1, wantAllowed: true, wantRemain: 4}})
}

func TestDecideQueueBuildsDelays(t *testing.T) {
	// 10/s: each queued request adds 100ms of delay for the next.
	p := mkParams(10, sec, 5)
	ms := int64(time.Millisecond)
	d := time.Millisecond
	runSteps(t, p, []step{
		{at: 0, n: 1, wantAllowed: true, wantRemain: 4, wantDelay: 0},
		{at: 0, n: 1, wantAllowed: true, wantRemain: 3, wantDelay: 100 * d},
		{at: 0, n: 1, wantAllowed: true, wantRemain: 2, wantDelay: 200 * d},
		{at: 0, n: 1, wantAllowed: true, wantRemain: 1, wantDelay: 300 * d},
		{at: 0, n: 1, wantAllowed: true, wantRemain: 0, wantDelay: 400 * d},
		{at: 0, n: 1, wantAllowed: false, wantRemain: 0, wantRetry: 100 * d},
		// 50ms later, half a request has drained: still full by whole units.
		{at: 50 * ms, n: 1, wantAllowed: false, wantRemain: 0, wantRetry: 50 * d},
		{at: 100 * ms, n: 1, wantAllowed: true, wantRemain: 0, wantDelay: 400 * d},
	})
}

func TestDecideDrainsToEmpty(t *testing.T) {
	p := mkParams(10, sec, 5)
	runSteps(t, p, []step{
		{at: 0, n: 5, wantAllowed: true, wantRemain: 0},
		{at: 10 * sec, n: 1, wantAllowed: true, wantRemain: 4, wantDelay: 0},
	})
}

func TestDecideDeniedQueuesNothing(t *testing.T) {
	p := mkParams(1, sec, 3)
	d := time.Second
	runSteps(t, p, []step{
		{at: 0, n: 2, wantAllowed: true, wantRemain: 1},
		// Needs 2, only 1 fits: denied, and the backlog stays at 2.
		{at: 0, n: 2, wantAllowed: false, wantRemain: 1, wantRetry: 1 * d},
		{at: 0, n: 1, wantAllowed: true, wantRemain: 0, wantDelay: 2 * d},
	})
}

func TestDecideFractionalRateDoesNotDrift(t *testing.T) {
	// 3 per second: one request drains every 333,333,333.33ns. Draining one
	// ns at a time for a full second must equal draining it in one step.
	p := mkParams(3, sec, 3)
	a := state{level: mul64(3, uint64(sec))}
	b := a
	for i := int64(1); i <= 1000; i++ {
		b = b.drain(p, i*(sec/1000))
	}
	a = a.drain(p, sec)
	if a.level != b.level {
		t.Fatalf("drain not associative: %+v vs %+v", a.level, b.level)
	}
	if !a.level.isZero() {
		t.Fatalf("3 requests at 3/s should be fully drained after 1s, got %+v", a.level)
	}
}

func TestDecideRetryIsExact(t *testing.T) {
	// 3/s, depth 3: a weighted request needing a third of a second.
	p := mkParams(3, sec, 3)
	_, s := decide(state{}, false, p, 0, 3) // full
	d, _ := decide(s, true, p, 0, 1)
	want := time.Duration((sec + 2) / 3) // ceil(1s/3)
	if d.allowed || d.retryAfter != want {
		t.Fatalf("got %+v, want denied retry %v", d, want)
	}
	// One ns early: still denied. On time: admitted.
	if d, _ := decide(s, true, p, int64(want)-1, 1); d.allowed {
		t.Fatal("admitted 1ns early")
	}
	if d, _ := decide(s, true, p, int64(want), 1); !d.allowed {
		t.Fatal("denied on time")
	}
}

func TestDecideClockRegression(t *testing.T) {
	p := mkParams(1, sec, 2)
	d := time.Second
	runSteps(t, p, []step{
		{at: 10 * sec, n: 2, wantAllowed: true, wantRemain: 0},
		{at: 10 * sec, n: 1, wantAllowed: false, wantRemain: 0, wantRetry: 1 * d},
		// Clock jumps back 5s: clamped, so nothing drains and retry is unchanged.
		{at: 5 * sec, n: 1, wantAllowed: false, wantRemain: 0, wantRetry: 1 * d},
		{at: 11 * sec, n: 1, wantAllowed: true, wantRemain: 0, wantDelay: 1 * d},
	})
}

func TestDecideBeforeEpoch(t *testing.T) {
	p := mkParams(1, sec, 2)
	d := time.Second
	runSteps(t, p, []step{
		{at: -10 * sec, n: 2, wantAllowed: true, wantRemain: 0},
		{at: -9 * sec, n: 1, wantAllowed: true, wantRemain: 0, wantDelay: 1 * d},
	})
}

func TestDecideCapacityOne(t *testing.T) {
	p := mkParams(1, sec, 1)
	d := time.Second
	runSteps(t, p, []step{
		{at: 0, n: 1, wantAllowed: true, wantRemain: 0},
		{at: 0, n: 1, wantAllowed: false, wantRemain: 0, wantRetry: 1 * d},
		{at: 1 * sec, n: 1, wantAllowed: true, wantRemain: 0},
	})
}

func TestDecideOneNanosecondPeriod(t *testing.T) {
	p := mkParams(1, 1, 3)
	runSteps(t, p, []step{
		{at: 0, n: 3, wantAllowed: true, wantRemain: 0},
		{at: 0, n: 1, wantAllowed: false, wantRemain: 0, wantRetry: 1},
		{at: 1, n: 1, wantAllowed: true, wantRemain: 0, wantDelay: 2},
	})
}

func TestDecideExtremeParametersDoNotPanicOrOverflow(t *testing.T) {
	rates := []int64{1, 3, 1 << 31, math.MaxInt64}
	pers := []int64{1, 7, sec, math.MaxInt64}
	depths := []int64{1, 5, math.MaxInt64}
	nows := []int64{math.MinInt64 / 2, 0, math.MaxInt64 / 2}
	for _, rate := range rates {
		for _, per := range pers {
			for _, depth := range depths {
				p := mkParams(rate, per, depth)
				for _, now := range nows {
					for _, n := range []int64{1, depth} {
						var s state
						exists := false
						for i := int64(0); i < 4; i++ {
							var d decision
							d, s = decide(s, exists, p, now+i*sec, n)
							exists = true
							if d.remaining < 0 || d.remaining > depth {
								t.Fatalf("remaining %d out of range [0,%d]", d.remaining, depth)
							}
							if d.delay < 0 || d.retryAfter < 0 {
								t.Fatalf("negative duration: %+v", d)
							}
							if d.allowed && d.retryAfter != 0 || !d.allowed && d.delay != 0 {
								t.Fatalf("inconsistent: %+v", d)
							}
							if s.level.cmp(p.capUnits) > 0 {
								t.Fatalf("level above capacity: %+v", s.level)
							}
						}
					}
				}
			}
		}
	}
}

func TestDecideSaturates(t *testing.T) {
	// Path 1: the quotient does not fit in 64 bits at all.
	p := mkParams(1, math.MaxInt64, math.MaxInt64)
	half := int64(math.MaxInt64 / 2)
	d, s := decide(state{}, false, p, 0, half)
	if !d.allowed || d.delay != 0 {
		t.Fatalf("first: %+v", d)
	}
	d, s = decide(s, true, p, 0, half)
	if !d.allowed || d.delay != math.MaxInt64 {
		t.Fatalf("second: %+v, want delay saturated", d)
	}
	d, _ = decide(s, true, p, 0, half)
	if d.allowed || d.retryAfter != math.MaxInt64 {
		t.Fatalf("third: %+v, want retry saturated", d)
	}

	// Path 2: the quotient fits in 64 bits but exceeds MaxInt64. Backlog of
	// 2 requests * 2^62 units each = 2^63 units, drained at 1 unit/ns.
	p = mkParams(1, 1<<62, 3)
	_, s = decide(state{}, false, p, 0, 2)
	d, _ = decide(s, true, p, 0, 1)
	if !d.allowed || d.delay != math.MaxInt64 {
		t.Fatalf("got %+v, want delay saturated at 2^63 ns", d)
	}
}

// TestDecideSweepAgainstVirtualScheduling checks decide against an
// independent formulation: the server-free time tau of the virtual
// scheduling algorithm, in exact rationals. A request arriving at t is
// admitted iff (max(tau,t)-t)*rate/per + n <= depth; on admission, tau
// becomes max(tau,t) + n*per/rate and the delay is max(tau,t)-t.
func TestDecideSweepAgainstVirtualScheduling(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	ceil := func(r *big.Rat) int64 {
		q := new(big.Int).Div(r.Num(), r.Denom()) // floor for positive
		if new(big.Rat).SetInt(q).Cmp(r) < 0 {
			q.Add(q, big.NewInt(1))
		}
		return q.Int64()
	}
	for iter := 0; iter < 400; iter++ {
		rate := 1 + rng.Int63n(50)
		per := 1 + rng.Int63n(2000)
		depth := 1 + rng.Int63n(12)
		p := mkParams(rate, per, depth)

		tau := new(big.Rat)
		var s state
		exists := false
		now := rng.Int63n(1000) - 500
		for i := 0; i < 200; i++ {
			now += rng.Int63n(per * 2)
			n := 1 + rng.Int63n(depth)

			t0 := big.NewRat(now, 1)
			if !exists {
				tau.Set(t0)
			}
			start := new(big.Rat).Set(tau)
			if start.Cmp(t0) < 0 {
				start.Set(t0)
			}
			wait := new(big.Rat).Sub(start, t0)
			backlog := new(big.Rat).Mul(wait, big.NewRat(rate, per))
			total := new(big.Rat).Add(backlog, big.NewRat(n, 1))

			var d decision
			d, s = decide(s, exists, p, now, n)
			exists = true

			if total.Cmp(big.NewRat(depth, 1)) <= 0 {
				if !d.allowed || int64(d.delay) != ceil(wait) {
					t.Fatalf("iter %d step %d: got %+v, want allowed delay %d", iter, i, d, ceil(wait))
				}
				tau.Add(start, big.NewRat(n*per, rate))
				// remaining: depth - ceil(backlog after).
				after := new(big.Rat).Mul(new(big.Rat).Sub(tau, t0), big.NewRat(rate, per))
				if want := depth - ceil(after); d.remaining != want {
					t.Fatalf("iter %d step %d: remaining %d, want %d", iter, i, d.remaining, want)
				}
			} else {
				excess := new(big.Rat).Sub(total, big.NewRat(depth, 1))
				wantRetry := ceil(new(big.Rat).Mul(excess, big.NewRat(per, rate)))
				if d.allowed || int64(d.retryAfter) != wantRetry {
					t.Fatalf("iter %d step %d: got %+v, want denied retry %d", iter, i, d, wantRetry)
				}
				if want := depth - ceil(backlog); d.remaining != want {
					t.Fatalf("iter %d step %d: remaining %d, want %d", iter, i, d.remaining, want)
				}
				tau.Set(start) // a denied request must not change the schedule
			}
		}
	}
}

// TestDecideRetryAfterIsExactSweep: the reported retry is the minimum, i.e.
// denied at retry-1 and admitted at retry.
func TestDecideRetryAfterIsExactSweep(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	denials := 0
	for iter := 0; iter < 500; iter++ {
		rate := 1 + rng.Int63n(40)
		per := 1 + rng.Int63n(5000)
		depth := 1 + rng.Int63n(8)
		p := mkParams(rate, per, depth)
		var s state
		exists := false
		now := int64(0)
		for i := 0; i < 50; i++ {
			now += rng.Int63n(per)
			n := 1 + rng.Int63n(depth)
			d, next := decide(s, exists, p, now, n)
			if !d.allowed {
				denials++
				if d.retryAfter <= 0 {
					t.Fatalf("denied with retry %v", d.retryAfter)
				}
				if early, _ := decide(s, exists, p, now+int64(d.retryAfter)-1, n); early.allowed {
					t.Fatalf("admitted at retry-1")
				}
				if ontime, _ := decide(s, exists, p, now+int64(d.retryAfter), n); !ontime.allowed {
					t.Fatalf("denied at retry")
				}
			}
			s, exists = next, true
		}
	}
	if denials < 200 {
		t.Fatalf("only %d denials: sweep is too weak", denials)
	}
}

// TestDecideSmoothing is the point of a shaper: if every admitted request
// acts at now+delay, successive single-unit requests are spaced by at least
// per/rate (to the nearest ns), however bursty the arrivals.
func TestDecideSmoothing(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for iter := 0; iter < 200; iter++ {
		rate := 1 + rng.Int63n(30)
		per := 1 + rng.Int63n(10_000)
		depth := 1 + rng.Int63n(20)
		p := mkParams(rate, per, depth)

		var s state
		exists := false
		now := int64(0)
		var prev int64
		havePrev := false
		for i := 0; i < 300; i++ {
			if rng.Intn(3) == 0 { // bursts: often no time passes
				now += rng.Int63n(per * 2)
			}
			var d decision
			d, s = decide(s, exists, p, now, 1)
			exists = true
			if !d.allowed {
				continue
			}
			at := now + int64(d.delay)
			if havePrev {
				// Spacing is per/rate; each delay is rounded up by < 1ns, so
				// the rounded gap exceeds per/rate - 1 ns.
				if (at-prev)*rate <= per-rate {
					t.Fatalf("iter %d: gap %d ns is below per/rate=%d/%d", iter, at-prev, per, rate)
				}
			}
			prev, havePrev = at, true
		}
	}
}
