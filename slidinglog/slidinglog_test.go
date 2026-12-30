package slidinglog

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
		l, fake := newLimiter(t, 3, 10*time.Second, shards)

		for i, wantRemain := range []int{2, 1, 0} {
			r := l.Allow("a")
			if !r.Allowed || r.Remaining != wantRemain || r.RetryAfter != 0 {
				t.Fatalf("request %d: got %+v, want allowed, remaining %d", i, r, wantRemain)
			}
			fake.Advance(time.Second)
		}
		// Now at +3s; the first admission (at +0s) expires at +10s.
		if r := l.Allow("a"); r.Allowed || r.RetryAfter != 7*time.Second {
			t.Fatalf("got %+v, want denied, retry 7s", r)
		}

		fake.Advance(7*time.Second - time.Nanosecond)
		if r := l.Allow("a"); r.Allowed || r.RetryAfter != time.Nanosecond {
			t.Fatalf("1ns early: got %+v, want denied, retry 1ns", r)
		}
		fake.Advance(time.Nanosecond)
		if r := l.Allow("a"); !r.Allowed || r.Remaining != 0 {
			t.Fatalf("at expiry: got %+v, want allowed", r)
		}
	})
}

// TestNoBoundaryBurst is the counterpart of fixedwindow's boundary-burst
// test: the same traffic pattern admits only one quota, not two.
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

		// Now at +10.0s. The batch admitted at +9.9s expires at +19.9s, so
		// one nanosecond earlier it must still be denied, and then admitted.
		fake.Advance(9900*time.Millisecond - time.Nanosecond)
		if l.Allow("a").Allowed {
			t.Error("admitted 1ns before the first batch expired")
		}
		fake.Advance(time.Nanosecond)
		if !l.Allow("a").Allowed {
			t.Error("denied after the whole window passed")
		}
	})
}

func TestDeniedRequestsDoNotConsumeQuota(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, 5, 10*time.Second, shards)

		mustAllowN(t, l, "a", 3, true, 2)
		for i := 0; i < 10; i++ {
			mustAllowN(t, l, "a", 3, false, 2)
		}
		mustAllowN(t, l, "a", 2, true, 0)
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
	if r := l.Allow("a"); r.Allowed || r.RetryAfter != 6*time.Second {
		t.Fatalf("got %+v, want denied, retry 6s", r)
	}
	fake.Advance(6 * time.Second)
	if !l.Allow("a").Allowed {
		t.Error("denied after the entry expired")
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

		fake.Advance(25 * time.Second)
		l.Allow("a")
		l.Allow("a")
		if l.Allow("a").Allowed {
			t.Fatal("third request allowed")
		}

		fake.Set(base.Add(15 * time.Second))
		r := l.Allow("a")
		if r.Allowed {
			t.Error("quota was refunded by a clock regression")
		}
		if r.RetryAfter != 10*time.Second {
			t.Errorf("RetryAfter = %v, want 10s (as if time stood still)", r.RetryAfter)
		}

		fake.Set(time.Unix(0, 0))
		if l.Allow("a").Allowed {
			t.Error("quota was refunded by a large clock regression")
		}

		fake.Set(base.Add(35 * time.Second))
		if !l.Allow("a").Allowed {
			t.Error("denied after time moved past the window")
		}
	})
}

func TestEvict(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, 2, 10*time.Second, shards)
		l.Allow("old")
		fake.Advance(5 * time.Second)
		l.Allow("mid")
		fake.Advance(5 * time.Second) // "old" has just expired; "mid" has not
		l.Allow("new")

		l.Evict()
		if n := l.keys.Len(); n != 2 {
			t.Fatalf("after Evict: %d keys, want 2 (mid, new)", n)
		}

		// Eviction changes no decision.
		if r := l.Allow("old"); !r.Allowed || r.Remaining != 1 {
			t.Errorf("evicted key: got %+v, want fresh quota", r)
		}
		mustAllowN(t, l, "mid", 2, false, 1)
	})
}

func TestEvictKeepsKeysWhileClockIsBehind(t *testing.T) {
	l, fake := newLimiter(t, 1, 10*time.Second, 0)
	fake.Advance(15 * time.Second)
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

// TestConcurrentWithAdvancingClock mainly serves the race detector, and
// exercises stale timestamps: the total admitted over N windows of time
// cannot exceed limit per window-length span.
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

// admission is one admitted request in the reference model.
type admission struct{ ts, n int64 }

// refModel is the definition of the algorithm written as naively as
// possible: keep every admitted request forever, and on each new request
// re-sum those inside (now-window, now].
type refModel struct {
	limit, window int64
	admitted      []admission
}

func (m *refModel) allow(now, n int64) bool {
	var inWindow int64
	for _, a := range m.admitted {
		if now-a.ts < m.window {
			inWindow += a.n
		}
	}
	if n > m.limit-inWindow {
		return false
	}
	m.admitted = append(m.admitted, admission{now, n})
	return true
}

// TestParameterSweepMatchesReferenceModel replays seeded random traffic over
// a grid of parameters, including edge cases, and requires every decision
// to match the naive definition. It also checks the invariant that defines
// the algorithm directly: no span of one window ever holds more than
// the limit.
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
					model := &refModel{limit: int64(limit), window: int64(window)}

					for i := 0; i < 1200; i++ {
						// Steps are a fraction of the window so that
						// many requests land inside each other's windows.
						step := time.Duration(rng.Int63n(int64(window)/int64(minInt(limit, 8)+1) + 2))
						if rng.Intn(60) == 0 {
							step += window * time.Duration(1+rng.Intn(3))
						}
						fake.Advance(step)

						maxN := minInt(limit, 10)
						n := 1 + rng.Intn(maxN)
						if rng.Intn(20) == 0 {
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
						if r.Allowed && r.RetryAfter != 0 {
							t.Fatalf("step %d: allowed with RetryAfter %v", i, r.RetryAfter)
						}
						if !r.Allowed && (r.RetryAfter <= 0 || r.RetryAfter > window) {
							t.Fatalf("step %d: denied with RetryAfter %v, want within (0, %v]", i, r.RetryAfter, window)
						}
					}
					assertNoWindowExceedsLimit(t, model)
				})
			}
		}
	}
}

// assertNoWindowExceedsLimit checks the sliding-window guarantee directly on
// the admitted traffic: for every admission, the units admitted in the
// window ending at it fit within the limit.
func assertNoWindowExceedsLimit(t *testing.T, m *refModel) {
	t.Helper()
	for i, a := range m.admitted {
		var sum int64
		for _, b := range m.admitted[:i+1] {
			if a.ts-b.ts < m.window {
				sum += b.n
			}
		}
		if sum > m.limit {
			t.Fatalf("window ending at admission %d holds %d units, limit %d", i, sum, m.limit)
		}
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// BenchmarkAllow uses the real clock. Limit 100 over a 10ms window means
// the benchmark runs in a steady state of mixed admissions and denials with
// bounded memory, which is what the log's cost looks like in practice.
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

func TestConfigErrorMessage(t *testing.T) {
	err := Config{Limit: 0, Window: time.Second}.Validate()
	want := "slidinglog: invalid Limit 0: limit must be at least 1"
	if err == nil || err.Error() != want {
		t.Errorf("error = %v, want %q", err, want)
	}
}
