package slidingcounter

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cyclicchain0/ratelimiter/clock"
)

// base is a multiple of 10s since the epoch, so with a 10s window the fake
// clock starts exactly on a window boundary.
var base = time.Unix(1_700_000_000, 0)

// shardCounts are the lock strategies every API test runs under.
var shardCounts = []int{0, 16}

func newLimiter(t testing.TB, limit int, window time.Duration, shards int) (*Limiter, *clock.Fake) {
	t.Helper()
	fake := clock.NewFake(base)
	l, err := New(Config{Limit: limit, Window: window, Shards: shards}, fake)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return l, fake
}

func forEachShards(t *testing.T, f func(t *testing.T, shards int)) {
	t.Helper()
	for _, s := range shardCounts {
		t.Run(fmt.Sprintf("shards=%d", s), func(t *testing.T) { f(t, s) })
	}
}

func mustAllowN(t *testing.T, l *Limiter, key string, n int, wantAllowed bool, wantRemain int) {
	t.Helper()
	r, err := l.AllowN(key, n)
	if err != nil {
		t.Fatalf("AllowN(%q, %d): %v", key, n, err)
	}
	if r.Allowed != wantAllowed || r.Remaining != wantRemain {
		t.Fatalf("AllowN(%q, %d) = %+v, want allowed=%v remaining=%d", key, n, r, wantAllowed, wantRemain)
	}
}

func TestAllowSequence(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, 10, 10*time.Second, shards)

		mustAllowN(t, l, "a", 10, true, 0)
		// A unit fits once the 10 decay to 9, which is 1s into the next
		// window: 10s to the boundary plus 1s.
		if r := l.Allow("a"); r.Allowed || r.RetryAfter != 11*time.Second {
			t.Fatalf("same window: got %+v, want denied, retry 11s", r)
		}

		// In the next window the 10 units decay at one per second.
		fake.Advance(10 * time.Second)
		if r := l.Allow("a"); r.Allowed || r.RetryAfter != time.Second {
			t.Fatalf("start of next window: got %+v, want denied, retry 1s", r)
		}
		fake.Advance(time.Second - time.Nanosecond)
		if r := l.Allow("a"); r.Allowed || r.RetryAfter != time.Nanosecond {
			t.Fatalf("1ns early: got %+v, want denied, retry 1ns", r)
		}
		fake.Advance(time.Nanosecond)
		if r := l.Allow("a"); !r.Allowed || r.RetryAfter != 0 {
			t.Fatalf("on time: got %+v, want allowed", r)
		}
	})
}

// TestNoBoundaryBurst is the counterpart of fixedwindow's boundary-burst
// test: the pattern that lets a fixed window admit twice the limit admits
// only one quota here.
func TestNoBoundaryBurst(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		const limit = 5
		l, fake := newLimiter(t, limit, 10*time.Second, shards)

		fake.Advance(9900 * time.Millisecond)
		allowed := 0
		for i := 0; i < limit*2; i++ {
			if l.Allow("a").Allowed {
				allowed++
			}
		}
		fake.Advance(100 * time.Millisecond) // where a fixed window would reset
		for i := 0; i < limit*2; i++ {
			if l.Allow("a").Allowed {
				allowed++
			}
		}
		if allowed != limit {
			t.Errorf("allowed %d within 100ms, want %d", allowed, limit)
		}
	})
}

// The next two tests pin down, with concrete traffic, how the estimate
// differs from an exact sliding window. The expected exact answers are
// worked out by hand. They document the approximation the harness measures.

// TestApproximationCanUnderAdmit: 5 units at +9.9s are inside an exact
// window until +19.9s. At that instant an exact limiter would admit 5 again.
// The counter still counts 5*(0.1s/10s) = 0.05 of them, so it admits only 4.
func TestApproximationCanUnderAdmit(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, 5, 10*time.Second, shards)
		fake.Advance(9900 * time.Millisecond)
		mustAllowN(t, l, "a", 5, true, 0)

		fake.Advance(10 * time.Second) // +19.9s
		r, err := l.AllowN("a", 5)
		if err != nil || r.Allowed {
			t.Fatalf("got %+v, %v; an exact limiter would admit here, the counter must not", r, err)
		}
		if r.Remaining != 4 {
			t.Errorf("remaining = %d, want 4 (estimate 0.05 rounds up to 1)", r.Remaining)
		}
		if r.RetryAfter != 100*time.Millisecond {
			t.Errorf("retry = %v, want 100ms (the window boundary at +20s)", r.RetryAfter)
		}
		mustAllowN(t, l, "a", 4, true, 0)
	})
}

// TestApproximationCanOverAdmit: the same 5 units at +9.9s are still inside
// an exact window at +12s, so an exact limiter would deny. The counter
// assumes they were spread across the window, counts only 5*(8/10) = 4 of
// them, and admits one more.
func TestApproximationCanOverAdmit(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, 5, 10*time.Second, shards)
		fake.Advance(9900 * time.Millisecond)
		mustAllowN(t, l, "a", 5, true, 0)

		fake.Advance(2100 * time.Millisecond) // +12s
		mustAllowN(t, l, "a", 1, true, 0)
		mustAllowN(t, l, "a", 1, false, 0)
	})
}

func TestDeniedRequestsDoNotConsumeQuota(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, 10, 10*time.Second, shards)
		mustAllowN(t, l, "a", 7, true, 3)
		for i := 0; i < 10; i++ {
			mustAllowN(t, l, "a", 5, false, 3)
		}
		mustAllowN(t, l, "a", 3, true, 0)
	})
}

func TestKeysAreIndependent(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, 1, time.Second, shards)
		if !l.Allow("a").Allowed || l.Allow("a").Allowed {
			t.Fatal("a: want exactly one admission")
		}
		if !l.Allow("b").Allowed {
			t.Error("b was affected by a")
		}
	})
}

func TestAllowNInvalidRequests(t *testing.T) {
	l, _ := newLimiter(t, 5, time.Second, 0)

	for _, n := range []int{0, -1, math.MinInt} {
		if _, err := l.AllowN("a", n); !errors.Is(err, ErrInvalidN) {
			t.Errorf("AllowN(n=%d) error = %v, want ErrInvalidN", n, err)
		}
	}
	for _, n := range []int{6, 1000, math.MaxInt} {
		r, err := l.AllowN("a", n)
		if !errors.Is(err, ErrExceedsLimit) {
			t.Errorf("AllowN(n=%d) error = %v, want ErrExceedsLimit", n, err)
		}
		if r != (Result{}) {
			t.Errorf("AllowN(n=%d) result = %+v, want zero (no misleading retry)", n, r)
		}
	}
	mustAllowN(t, l, "a", 5, true, 0)
	mustAllowN(t, l, "b", 5, true, 0)
}

func TestLimitOne(t *testing.T) {
	l, fake := newLimiter(t, 1, 10*time.Second, 0)
	if r := l.Allow("a"); !r.Allowed || r.Remaining != 0 {
		t.Fatalf("got %+v", r)
	}
	fake.Advance(4 * time.Second)
	// One more unit needs the estimate to be exactly 0, which only happens
	// once the window the unit was admitted in has fully aged out.
	if r := l.Allow("a"); r.Allowed || r.RetryAfter != 16*time.Second {
		t.Fatalf("got %+v, want denied, retry 16s", r)
	}
	fake.Advance(16 * time.Second)
	if !l.Allow("a").Allowed {
		t.Error("denied once the old window had aged out")
	}
}

func TestTinyWindow(t *testing.T) {
	fake := clock.NewFake(base)
	l, err := New(Config{Limit: 1, Window: time.Nanosecond}, fake)
	if err != nil {
		t.Fatal(err)
	}
	if !l.Allow("a").Allowed {
		t.Fatal("first denied")
	}
	fake.Advance(time.Nanosecond)
	if l.Allow("a").Allowed {
		t.Error("admitted in the next nanosecond: the previous one still weighs fully")
	}
	fake.Advance(time.Nanosecond)
	if !l.Allow("a").Allowed {
		t.Error("denied two nanoseconds later")
	}
}

func TestHugeLimitAndWindow(t *testing.T) {
	fake := clock.NewFake(base)
	l, err := New(Config{Limit: math.MaxInt, Window: time.Duration(math.MaxInt64)}, fake)
	if err != nil {
		t.Fatal(err)
	}
	mustAllowN(t, l, "a", math.MaxInt, true, 0)
	mustAllowN(t, l, "a", 1, false, 0)

	l, err = New(Config{Limit: math.MaxInt, Window: time.Second}, fake)
	if err != nil {
		t.Fatal(err)
	}
	mustAllowN(t, l, "a", math.MaxInt, true, 0)
	mustAllowN(t, l, "a", math.MaxInt, false, 0)
}

func TestClockRegression(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, 5, 10*time.Second, shards)

		fake.Advance(25 * time.Second)
		mustAllowN(t, l, "a", 5, true, 0)
		if l.Allow("a").Allowed {
			t.Fatal("sixth request allowed")
		}

		fake.Set(base.Add(12 * time.Second))
		r := l.Allow("a")
		if r.Allowed {
			t.Error("quota was refunded by a clock regression")
		}
		// As if time stood still at +25s (5s into its window): 5s to the
		// boundary, then the 5 units must decay to 4, 2s into the next window.
		if r.RetryAfter != 7*time.Second {
			t.Errorf("RetryAfter = %v, want 7s", r.RetryAfter)
		}

		fake.Set(time.Unix(0, 0))
		if l.Allow("a").Allowed {
			t.Error("quota was refunded by a large clock regression")
		}

		fake.Set(base.Add(60 * time.Second))
		if !l.Allow("a").Allowed {
			t.Error("denied long after the quota had aged out")
		}
	})
}

func TestEvict(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, 5, 10*time.Second, shards)
		mustAllowN(t, l, "old", 3, true, 2)
		fake.Advance(15 * time.Second)
		mustAllowN(t, l, "mid", 3, true, 2)
		fake.Advance(10 * time.Second) // "old" is >= 2 windows stale

		l.Evict()
		// "old" (window 0) is two windows behind: gone. "mid" (window 1) is
		// one behind with cur > 0, so its count still weighs on the next roll.
		if n := l.keys.Len(); n != 1 {
			t.Fatalf("after Evict: %d keys, want 1", n)
		}

		// Eviction changes no decision.
		mustAllowN(t, l, "old", 5, true, 0)
	})
}

func TestEvictDropsKeyWhoseCurrentWindowIsEmpty(t *testing.T) {
	// A key that only ever held a prev count, once a window has passed, rolls
	// to nothing: equivalent to a fresh key.
	l, fake := newLimiter(t, 5, 10*time.Second, 0)
	l.keys.Update("x", func(state, bool) (state, bool) {
		return state{windowStart: base.UnixNano(), cur: 0, prev: 4, last: base.UnixNano()}, true
	})
	fake.Advance(10 * time.Second)
	l.Evict()
	if l.keys.Len() != 0 {
		t.Error("key with an empty current window was kept after the window ended")
	}
}

func TestEvictKeepsKeysWhileClockIsBehind(t *testing.T) {
	l, fake := newLimiter(t, 1, 10*time.Second, 0)
	fake.Advance(55 * time.Second)
	l.Allow("a")
	fake.Set(base)
	l.Evict()
	if l.keys.Len() != 1 {
		t.Error("key evicted although the clock is behind its last observation")
	}
	if l.Allow("a").Allowed {
		t.Error("quota refunded via Evict after regression")
	}
}

func TestEvictKeepsLiveKeys(t *testing.T) {
	l, _ := newLimiter(t, 5, 10*time.Second, 0)
	l.Allow("a")
	l.Evict()
	if l.keys.Len() != 1 {
		t.Error("key in its current window was evicted")
	}
}

func TestNewValidation(t *testing.T) {
	tests := []struct {
		name   string
		cfg    Config
		fields []string
		want   []error
	}{
		{"valid", Config{Limit: 1, Window: 1}, nil, nil},
		{"valid sharded", Config{Limit: 5, Window: time.Second, Shards: 8}, nil, nil},
		{"zero limit", Config{Limit: 0, Window: time.Second}, []string{"Limit"}, []error{ErrInvalidLimit}},
		{"negative limit", Config{Limit: -3, Window: time.Second}, []string{"Limit"}, []error{ErrInvalidLimit}},
		{"zero window", Config{Limit: 1}, []string{"Window"}, []error{ErrInvalidWindow}},
		{"negative window", Config{Limit: 1, Window: -time.Second}, []string{"Window"}, []error{ErrInvalidWindow}},
		{"negative shards", Config{Limit: 1, Window: time.Second, Shards: -1}, []string{"Shards"}, []error{ErrInvalidShards}},
		{"everything wrong", Config{Limit: 0, Window: 0, Shards: -2},
			[]string{"Limit", "Window", "Shards"},
			[]error{ErrInvalidLimit, ErrInvalidWindow, ErrInvalidShards}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l, err := New(tc.cfg, nil)
			if len(tc.want) == 0 {
				if err != nil || l == nil {
					t.Fatalf("New = %v, %v; want success", l, err)
				}
				return
			}
			if err == nil || l != nil {
				t.Fatalf("New = %v, %v; want error and nil limiter", l, err)
			}
			for _, w := range tc.want {
				if !errors.Is(err, w) {
					t.Errorf("error %q does not match %v", err, w)
				}
			}
			var ce *ConfigError
			if !errors.As(err, &ce) {
				t.Fatalf("error %T is not a *ConfigError", err)
			}
			for _, f := range tc.fields {
				if !hasField(err, f) {
					t.Errorf("no ConfigError for field %s in %q", f, err)
				}
			}
		})
	}
}

func hasField(err error, field string) bool {
	if m, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range m.Unwrap() {
			if hasField(e, field) {
				return true
			}
		}
		return false
	}
	ce, ok := err.(*ConfigError)
	return ok && ce.Field == field
}

func TestConfigErrorMessage(t *testing.T) {
	err := Config{Limit: 0, Window: time.Second}.Validate()
	want := "slidingcounter: invalid Limit 0: limit must be at least 1"
	if err == nil || err.Error() != want {
		t.Errorf("error = %v, want %q", err, want)
	}
}

func TestNilClockUsesRealClock(t *testing.T) {
	l, err := New(Config{Limit: 1, Window: time.Hour}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !l.Allow("a").Allowed {
		t.Error("first request denied")
	}
}

func TestConcurrentExactlyLimitSucceed(t *testing.T) {
	const limit, goroutines = 100, 1000
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, limit, time.Hour, shards)

		var allowed atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if l.Allow("hot").Allowed {
					allowed.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		if got := allowed.Load(); got != limit {
			t.Errorf("%d of %d racing requests allowed, want exactly %d", got, goroutines, limit)
		}
	})
}

func TestConcurrentAllowNExactTotal(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, 100, time.Hour, shards)
		var wins atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < 50; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if r, _ := l.AllowN("k", 3); r.Allowed {
					wins.Add(1)
				}
			}()
		}
		wg.Wait()
		if wins.Load() != 33 {
			t.Errorf("%d winners, want 33", wins.Load())
		}
		if r := l.Allow("k"); !r.Allowed || r.Remaining != 0 {
			t.Errorf("leftover unit: got %+v, want allowed with 0 remaining", r)
		}
	})
}

func TestConcurrentManyKeysEachGetLimit(t *testing.T) {
	const keys, limit, perKey = 20, 7, 40
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, limit, time.Hour, shards)
		var allowed [keys]atomic.Int64
		var wg sync.WaitGroup
		for k := 0; k < keys; k++ {
			key := fmt.Sprint("key", k)
			for g := 0; g < perKey; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if l.Allow(key).Allowed {
						allowed[k].Add(1)
					}
				}()
			}
		}
		wg.Wait()
		for k := range allowed {
			if got := allowed[k].Load(); got != limit {
				t.Errorf("key%d: %d allowed, want %d", k, got, limit)
			}
		}
	})
}

// TestConcurrentWithAdvancingClock mainly serves the race detector and
// exercises stale timestamps. Every aligned window admits at most limit, so
// N+1 windows of time admit at most limit*(N+1).
func TestConcurrentWithAdvancingClock(t *testing.T) {
	const limit, windows, goroutines = 10, 20, 8
	l, fake := newLimiter(t, limit, 10*time.Second, 16)

	var allowed atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if l.Allow("k").Allowed {
						allowed.Add(1)
					}
					if rand.Intn(64) == 0 {
						l.Evict()
					}
				}
			}
		}()
	}
	for w := 0; w < windows; w++ {
		time.Sleep(2 * time.Millisecond)
		fake.Advance(10 * time.Second)
	}
	close(stop)
	wg.Wait()

	if got, max := allowed.Load(), int64(limit*(windows+1)); got > max {
		t.Errorf("%d admitted across %d windows, want at most %d", got, windows+1, max)
	}
}

// refCounter is the definition of the algorithm with exact rational
// arithmetic, written to share nothing with the rolling two-window state:
// it keeps the admitted count of every window ever seen, and evaluates the
// estimate straight from the formula.
type refCounter struct {
	limit, window int64
	counts        map[int64]int64 // window index -> units admitted in it
}

func (m *refCounter) index(t int64) (idx, pos int64) {
	idx = t / m.window
	pos = t % m.window
	if pos < 0 {
		idx--
		pos += m.window
	}
	return idx, pos
}

// wouldAllow reports whether n units would be admitted at time t, given the
// admissions so far and no other traffic: E + n <= limit.
func (m *refCounter) wouldAllow(t, n int64) bool {
	idx, pos := m.index(t)
	est := new(big.Rat).SetFrac(
		new(big.Int).Mul(big.NewInt(m.counts[idx-1]), big.NewInt(m.window-pos)),
		big.NewInt(m.window))
	est.Add(est, new(big.Rat).SetInt64(m.counts[idx]))
	est.Add(est, new(big.Rat).SetInt64(n))
	return est.Cmp(new(big.Rat).SetInt64(m.limit)) <= 0
}

func (m *refCounter) allow(t, n int64) bool {
	if !m.wouldAllow(t, n) {
		return false
	}
	idx, _ := m.index(t)
	m.counts[idx] += n
	return true
}

// TestParameterSweepMatchesExactModel replays seeded random traffic over a
// grid of parameters, including extreme ones, and requires every decision to
// equal the exact model's. For every denial it also checks that RetryAfter
// is exact against the model (denied one nanosecond earlier, admitted on
// time), and that no aligned window ever admits more than the limit.
func TestParameterSweepMatchesExactModel(t *testing.T) {
	limits := []int{1, 2, 3, 10, 1000, math.MaxInt}
	windows := []time.Duration{
		1, 7, time.Microsecond, 999 * time.Millisecond,
		time.Second, time.Hour, 24 * time.Hour,
	}
	for _, limit := range limits {
		for _, window := range windows {
			for _, shards := range shardCounts {
				name := fmt.Sprintf("limit=%d/window=%v/shards=%d", limit, window, shards)
				t.Run(name, func(t *testing.T) {
					sweep(t, limit, window, shards)
				})
			}
		}
	}
}

func sweep(t *testing.T, limit int, window time.Duration, shards int) {
	rng := rand.New(rand.NewSource(int64(limit)*31 + int64(window) + int64(shards)))
	fake := clock.NewFake(base)
	l, err := New(Config{Limit: limit, Window: window, Shards: shards}, fake)
	if err != nil {
		t.Fatal(err)
	}
	model := &refCounter{limit: int64(limit), window: int64(window), counts: map[int64]int64{}}

	maxN := limit
	if maxN > 10 {
		maxN = 10
	}
	for i := 0; i < 600; i++ {
		step := time.Duration(rng.Int63n(int64(window)/2 + 2))
		if rng.Intn(40) == 0 {
			step += window * time.Duration(1+rng.Intn(3))
		}
		fake.Advance(step)

		n := 1 + rng.Intn(maxN)
		if rng.Intn(15) == 0 {
			n = limit
		}

		now := fake.Now().UnixNano()
		want := model.allow(now, int64(n))
		r, err := l.AllowN("k", n)
		if err != nil {
			t.Fatalf("step %d: AllowN(%d): %v", i, n, err)
		}
		if r.Allowed != want {
			t.Fatalf("step %d (now=%d n=%d): allowed=%v, model says %v", i, now, n, r.Allowed, want)
		}

		if r.Allowed {
			if r.RetryAfter != 0 {
				t.Fatalf("step %d: allowed with RetryAfter %v", i, r.RetryAfter)
			}
		} else {
			ra := int64(r.RetryAfter)
			if ra < 1 {
				t.Fatalf("step %d: denied with RetryAfter %v", i, r.RetryAfter)
			}
			// Exactness, judged by the model rather than by decide itself.
			if model.wouldAllow(now+ra-1, int64(n)) {
				t.Fatalf("step %d: model admits at retry-1 (retry=%d)", i, ra)
			}
			if ra != math.MaxInt64 && !model.wouldAllow(now+ra, int64(n)) {
				t.Fatalf("step %d: model still denies at retry=%d", i, ra)
			}
		}
	}
	for idx, c := range model.counts {
		if c > int64(limit) {
			t.Fatalf("window %d admitted %d, more than the limit %d", idx, c, limit)
		}
	}
}

// BenchmarkAllow uses the real clock. Limit 100 over a 10ms window gives a
// steady mix of admissions and denials, with constant memory per key.
func BenchmarkAllow(b *testing.B) {
	for _, shards := range []int{0, 16, 64} {
		for _, nKeys := range []int{1, 1000} {
			b.Run(fmt.Sprintf("shards=%d/keys=%d", shards, nKeys), func(b *testing.B) {
				l, err := New(Config{Limit: 100, Window: 10 * time.Millisecond, Shards: shards}, clock.Real{})
				if err != nil {
					b.Fatal(err)
				}
				keys := make([]string, nKeys)
				for i := range keys {
					keys[i] = fmt.Sprint("key:", i)
				}
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					i := 0
					for pb.Next() {
						l.Allow(keys[i%nKeys])
						i++
					}
				})
			})
		}
	}
}
