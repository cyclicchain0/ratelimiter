package fixedwindow

import (
	"errors"
	"fmt"
	"math"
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

// configs are the lock strategies every API test runs under.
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

func TestAllowSequence(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, 3, 10*time.Second, shards)

		for i, wantRemain := range []int{2, 1, 0} {
			r := l.Allow("a")
			if !r.Allowed || r.Remaining != wantRemain || r.RetryAfter != 0 {
				t.Fatalf("request %d: got %+v, want allowed, remaining %d", i, r, wantRemain)
			}
		}

		r := l.Allow("a")
		if r.Allowed || r.Remaining != 0 || r.RetryAfter != 10*time.Second {
			t.Fatalf("4th request: got %+v, want denied, retry 10s", r)
		}

		fake.Advance(4 * time.Second)
		if r := l.Allow("a"); r.Allowed || r.RetryAfter != 6*time.Second {
			t.Fatalf("after 4s: got %+v, want denied, retry 6s", r)
		}

		fake.Advance(6 * time.Second) // exactly the boundary
		if r := l.Allow("a"); !r.Allowed || r.Remaining != 2 {
			t.Fatalf("at boundary: got %+v, want allowed, remaining 2", r)
		}
	})
}

func TestDeniedRequestsDoNotConsumeQuota(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, 5, 10*time.Second, shards)

		mustAllowN(t, l, "a", 3, true, 2)
		mustAllowN(t, l, "a", 3, false, 2) // too big; must leave 2
		for i := 0; i < 10; i++ {
			mustAllowN(t, l, "a", 3, false, 2) // repeated denials change nothing
		}
		mustAllowN(t, l, "a", 2, true, 0)
	})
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

// TestBoundaryBurst documents the known weakness of fixed windows: up to
// twice the limit can be admitted within a span far shorter than one window.
func TestBoundaryBurst(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		const limit = 5
		l, fake := newLimiter(t, limit, 10*time.Second, shards)

		fake.Advance(9900 * time.Millisecond) // 100ms before the boundary
		allowed := 0
		for i := 0; i < limit*2; i++ {
			if l.Allow("a").Allowed {
				allowed++
			}
		}
		if allowed != limit {
			t.Fatalf("end of window: allowed %d, want %d", allowed, limit)
		}

		fake.Advance(100 * time.Millisecond) // cross the boundary
		for i := 0; i < limit*2; i++ {
			if l.Allow("a").Allowed {
				allowed++
			}
		}
		if allowed != 2*limit {
			t.Errorf("allowed %d within 100ms, want %d (the 2x boundary burst)", allowed, 2*limit)
		}
	})
}

func TestKeysAreIndependent(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, 1, time.Second, shards)
		if !l.Allow("a").Allowed {
			t.Fatal("a: first request denied")
		}
		if l.Allow("a").Allowed {
			t.Fatal("a: second request allowed")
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

	// n > limit can never succeed: a distinct error, and no retry delay.
	for _, n := range []int{6, 1000, math.MaxInt} {
		r, err := l.AllowN("a", n)
		if !errors.Is(err, ErrExceedsLimit) {
			t.Errorf("AllowN(n=%d) error = %v, want ErrExceedsLimit", n, err)
		}
		if r != (Result{}) {
			t.Errorf("AllowN(n=%d) result = %+v, want zero (no misleading retry)", n, r)
		}
	}

	// n == limit is the largest request that can succeed.
	mustAllowN(t, l, "a", 5, true, 0)

	// None of the above may have consumed or corrupted quota for others.
	mustAllowN(t, l, "b", 5, true, 0)
}

func TestLimitOne(t *testing.T) {
	l, fake := newLimiter(t, 1, 10*time.Second, 0)
	if r := l.Allow("a"); !r.Allowed || r.Remaining != 0 {
		t.Fatalf("got %+v", r)
	}
	if r := l.Allow("a"); r.Allowed || r.RetryAfter != 10*time.Second {
		t.Fatalf("got %+v", r)
	}
	fake.Advance(10 * time.Second)
	if !l.Allow("a").Allowed {
		t.Error("denied after window rolled over")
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
	if r := l.Allow("a"); r.Allowed || r.RetryAfter != time.Nanosecond {
		t.Fatalf("same nanosecond: got %+v, want denied, retry 1ns", r)
	}
	fake.Advance(time.Nanosecond)
	if !l.Allow("a").Allowed {
		t.Error("denied in the next nanosecond")
	}
}

func TestHugeLimit(t *testing.T) {
	fake := clock.NewFake(base)
	l, err := New(Config{Limit: math.MaxInt, Window: time.Second}, fake)
	if err != nil {
		t.Fatal(err)
	}
	mustAllowN(t, l, "a", math.MaxInt, true, 0)
	mustAllowN(t, l, "a", 1, false, 0)
}

func TestClockRegression(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, 2, 10*time.Second, shards)

		fake.Advance(25 * time.Second) // inside the window starting at +20s
		l.Allow("a")
		l.Allow("a")
		if l.Allow("a").Allowed {
			t.Fatal("third request allowed")
		}

		// Jump back across the window start, into the previous window.
		fake.Set(base.Add(15 * time.Second))
		r := l.Allow("a")
		if r.Allowed {
			t.Error("quota was refunded by a clock regression")
		}
		if r.RetryAfter <= 0 || r.RetryAfter > 10*time.Second {
			t.Errorf("RetryAfter = %v, want within (0, 10s]", r.RetryAfter)
		}

		// Jump back far into the past.
		fake.Set(time.Unix(0, 0))
		if l.Allow("a").Allowed {
			t.Error("quota was refunded by a large clock regression")
		}

		// Time recovers and passes the window end: quota returns normally.
		fake.Set(base.Add(30 * time.Second))
		if !l.Allow("a").Allowed {
			t.Error("denied after time moved past the window end")
		}
	})
}

func TestRegressionOnFreshKeyStillWorks(t *testing.T) {
	l, fake := newLimiter(t, 1, 10*time.Second, 0)
	fake.Set(time.Unix(0, 0)) // the epoch itself
	if !l.Allow("a").Allowed {
		t.Error("fresh key denied at the epoch")
	}
	fake.Set(time.Unix(-5, 0)) // before the epoch
	if l.Allow("b").Allowed == false {
		t.Error("fresh key denied before the epoch")
	}
}

func TestEvict(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, 1, 10*time.Second, shards)
		l.Allow("old")
		fake.Advance(6 * time.Second)
		l.Allow("recent") // base+6s is still in the same window as "old"
		fake.Advance(4 * time.Second)
		l.Allow("new") // base+10s: next window

		l.Evict()
		// "old" and "recent" share the window ending at base+10s, so both
		// have expired; "new" has not.
		if n := l.keys.Len(); n != 1 {
			t.Fatalf("after Evict: %d keys, want 1", n)
		}

		// Eviction must not change decisions: "new" is still limited and
		// "old" gets fresh quota exactly as it would have anyway.
		if l.Allow("new").Allowed {
			t.Error("evicting other keys refunded quota to a live key")
		}
		if !l.Allow("old").Allowed {
			t.Error("evicted key was denied")
		}
	})
}

func TestEvictKeepsKeysAfterRegression(t *testing.T) {
	l, fake := newLimiter(t, 1, 10*time.Second, 0)
	fake.Advance(15 * time.Second)
	l.Allow("a")
	fake.Set(base)
	l.Evict()
	if l.keys.Len() != 1 {
		t.Error("key evicted although the clock is before its window start")
	}
	if l.Allow("a").Allowed {
		t.Error("quota refunded via Evict after regression")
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
				if !containsField(err, f) {
					t.Errorf("no ConfigError for field %s in %q", f, err)
				}
			}
		})
	}
}

func containsField(err error, field string) bool {
	type multi interface{ Unwrap() []error }
	if m, ok := err.(multi); ok {
		for _, e := range m.Unwrap() {
			if containsField(e, field) {
				return true
			}
		}
		return false
	}
	ce, ok := err.(*ConfigError)
	return ok && ce.Field == field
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

// TestConcurrentExactlyLimitSucceed freezes time and races many goroutines at
// one key: exactly Limit of them may win, no more and no fewer.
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
	// 50 goroutines each ask for 3 units from a quota of 100: exactly 33
	// can win (99 units), and the 34th never fits in the leftover 1.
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

// TestConcurrentWithAdvancingClock hammers the limiter while time moves, for
// the race detector and to exercise the stale-timestamp clamp: total
// admissions can never exceed limit per window.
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

// refModel is an independent, deliberately naive implementation: a counter
// per (key, window index), using floor division on nanoseconds.
type refModel struct {
	limit, window int64
	counts        map[int64]int64
}

func (m *refModel) allow(nowNs, n int64) bool {
	idx := nowNs / m.window
	if nowNs%m.window < 0 {
		idx--
	}
	// Subtraction, not counts+n > limit: that sum overflows at huge limits.
	if n > m.limit-m.counts[idx] {
		return false
	}
	m.counts[idx] += n
	return true
}

// TestParameterSweepMatchesReferenceModel replays seeded random traffic
// over a grid of parameters, including edge cases, and requires every
// decision to match the naive model.
func TestParameterSweepMatchesReferenceModel(t *testing.T) {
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
					rng := rand.New(rand.NewSource(int64(limit)*31 + int64(window) + int64(shards)))
					fake := clock.NewFake(base)
					l, err := New(Config{Limit: limit, Window: window, Shards: shards}, fake)
					if err != nil {
						t.Fatal(err)
					}
					model := &refModel{limit: int64(limit), window: int64(window), counts: map[int64]int64{}}

					for i := 0; i < 1500; i++ {
						// Mostly small steps, occasionally a skip of several windows.
						step := time.Duration(rng.Int63n(int64(window)*2 + 1))
						if rng.Intn(50) == 0 {
							step += window * time.Duration(1+rng.Intn(5))
						}
						fake.Advance(step)

						maxN := limit
						if maxN > 10 {
							maxN = 10
						}
						n := 1 + rng.Intn(maxN)
						if rng.Intn(20) == 0 {
							n = limit // sometimes ask for the whole quota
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
						if r.Allowed && r.RetryAfter != 0 {
							t.Fatalf("step %d: allowed with RetryAfter %v", i, r.RetryAfter)
						}
						if !r.Allowed && (r.RetryAfter <= 0 || r.RetryAfter > window) {
							t.Fatalf("step %d: denied with RetryAfter %v, want within (0, %v]", i, r.RetryAfter, window)
						}
					}
				})
			}
		}
	}
}

func BenchmarkAllow(b *testing.B) {
	for _, shards := range []int{0, 16, 64} {
		for _, nKeys := range []int{1, 1000} {
			b.Run(fmt.Sprintf("shards=%d/keys=%d", shards, nKeys), func(b *testing.B) {
				// Real clock, as the benchmark plan specifies. A huge limit
				// keeps requests on the allowed path.
				l, err := New(Config{Limit: math.MaxInt, Window: time.Hour, Shards: shards}, clock.Real{})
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

func TestConfigErrorMessage(t *testing.T) {
	err := Config{Limit: 0, Window: time.Second}.Validate()
	want := "fixedwindow: invalid Limit 0: limit must be at least 1"
	if err == nil || err.Error() != want {
		t.Errorf("error = %v, want %q", err, want)
	}
}
