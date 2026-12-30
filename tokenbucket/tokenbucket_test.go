package tokenbucket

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

var base = time.Unix(1_700_000_000, 0)

// shardCounts are the lock strategies every API test runs under.
var shardCounts = []int{0, 16}

func newLimiter(t testing.TB, cfg Config) (*Limiter, *clock.Fake) {
	t.Helper()
	fake := clock.NewFake(base)
	l, err := New(cfg, fake)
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

func TestBurstThenSteadyRate(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		// 10 tokens a second, bursts of up to 5.
		l, fake := newLimiter(t, Config{Rate: 10, Per: time.Second, Capacity: 5, Shards: shards})

		for i, wantRemain := range []int{4, 3, 2, 1, 0} {
			r := l.Allow("a")
			if !r.Allowed || r.Remaining != wantRemain || r.RetryAfter != 0 {
				t.Fatalf("burst %d: got %+v, want allowed, remaining %d", i, r, wantRemain)
			}
		}
		if r := l.Allow("a"); r.Allowed || r.RetryAfter != 100*time.Millisecond {
			t.Fatalf("6th: got %+v, want denied, retry 100ms", r)
		}

		// Steady state: one token every 100ms.
		for i := 0; i < 20; i++ {
			fake.Advance(100*time.Millisecond - time.Nanosecond)
			if r := l.Allow("a"); r.Allowed || r.RetryAfter != time.Nanosecond {
				t.Fatalf("cycle %d, 1ns early: got %+v, want denied, retry 1ns", i, r)
			}
			fake.Advance(time.Nanosecond)
			if r := l.Allow("a"); !r.Allowed || r.Remaining != 0 {
				t.Fatalf("cycle %d, on time: got %+v, want allowed, remaining 0", i, r)
			}
		}
	})
}

// TestFractionalRateIsExact: 3 tokens a second is one every 333,333,333.33ns.
// Drift would show up over many cycles; there must be none.
func TestFractionalRateIsExact(t *testing.T) {
	l, fake := newLimiter(t, Config{Rate: 3, Per: time.Second, Capacity: 3})
	mustAllowN(t, l, "a", 3, true, 0)

	admitted := 0
	for i := 0; i < 3000; i++ { // 1ms ticks for 3 seconds
		fake.Advance(time.Millisecond)
		if l.Allow("a").Allowed {
			admitted++
		}
	}
	if admitted != 9 {
		t.Errorf("admitted %d over 3s at 3/s, want exactly 9", admitted)
	}
}

func TestIdleKeyRefillsOnlyToCapacity(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, Config{Rate: 10, Per: time.Second, Capacity: 5, Shards: shards})
		mustAllowN(t, l, "a", 5, true, 0)
		fake.Advance(24 * time.Hour)
		mustAllowN(t, l, "a", 5, true, 0)
		mustAllowN(t, l, "a", 1, false, 0)
	})
}

func TestDeniedRequestsDoNotConsumeTokens(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, Config{Rate: 1, Per: time.Hour, Capacity: 5, Shards: shards})
		mustAllowN(t, l, "a", 3, true, 2)
		for i := 0; i < 10; i++ {
			mustAllowN(t, l, "a", 3, false, 2)
		}
		mustAllowN(t, l, "a", 2, true, 0)
	})
}

func TestKeysAreIndependent(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, Config{Rate: 1, Per: time.Hour, Capacity: 1, Shards: shards})
		if !l.Allow("a").Allowed || l.Allow("a").Allowed {
			t.Fatal("a: want exactly one admission")
		}
		if !l.Allow("b").Allowed {
			t.Error("b was affected by a")
		}
	})
}

func TestAllowNInvalidRequests(t *testing.T) {
	l, _ := newLimiter(t, Config{Rate: 1, Per: time.Second, Capacity: 5})

	for _, n := range []int{0, -1, math.MinInt} {
		if _, err := l.AllowN("a", n); !errors.Is(err, ErrInvalidN) {
			t.Errorf("AllowN(n=%d) error = %v, want ErrInvalidN", n, err)
		}
	}
	// n > capacity can never succeed, however long we wait: a distinct
	// error, and no retry delay.
	for _, n := range []int{6, 1000, math.MaxInt} {
		r, err := l.AllowN("a", n)
		if !errors.Is(err, ErrExceedsCapacity) {
			t.Errorf("AllowN(n=%d) error = %v, want ErrExceedsCapacity", n, err)
		}
		if r != (Result{}) {
			t.Errorf("AllowN(n=%d) result = %+v, want zero (no misleading retry)", n, r)
		}
	}
	mustAllowN(t, l, "a", 5, true, 0)
	mustAllowN(t, l, "b", 5, true, 0)
}

func TestRateAboveCapacityAndBelow(t *testing.T) {
	// Capacity far below the steady rate: bursts stay tiny.
	l, fake := newLimiter(t, Config{Rate: 1000, Per: time.Second, Capacity: 2})
	mustAllowN(t, l, "a", 2, true, 0)
	fake.Advance(time.Hour)
	mustAllowN(t, l, "a", 2, true, 0)
	mustAllowN(t, l, "a", 1, false, 0)

	// Capacity far above the steady rate: a long idle banks a big burst.
	l, fake = newLimiter(t, Config{Rate: 1, Per: time.Second, Capacity: 100})
	mustAllowN(t, l, "a", 100, true, 0)
	fake.Advance(50 * time.Second)
	mustAllowN(t, l, "a", 50, true, 0)
	mustAllowN(t, l, "a", 1, false, 0)
}

func TestTinyPeriod(t *testing.T) {
	l, fake := newLimiter(t, Config{Rate: 1, Per: time.Nanosecond, Capacity: 1})
	if !l.Allow("a").Allowed {
		t.Fatal("first denied")
	}
	if r := l.Allow("a"); r.Allowed || r.RetryAfter != time.Nanosecond {
		t.Fatalf("same nanosecond: got %+v, want denied, retry 1ns", r)
	}
	fake.Advance(time.Nanosecond)
	if !l.Allow("a").Allowed {
		t.Error("denied one nanosecond later")
	}
}

func TestExtremeConfigs(t *testing.T) {
	l, fake := newLimiter(t, Config{Rate: math.MaxInt, Per: time.Duration(math.MaxInt64), Capacity: math.MaxInt})
	mustAllowN(t, l, "a", math.MaxInt, true, 0)
	fake.Advance(time.Hour)
	if r := l.Allow("a"); !r.Allowed {
		t.Errorf("got %+v, want admitted: rate == per means one token per nanosecond", r)
	}

	l, _ = newLimiter(t, Config{Rate: 1, Per: time.Duration(math.MaxInt64), Capacity: math.MaxInt})
	mustAllowN(t, l, "a", math.MaxInt, true, 0)
	r, err := l.AllowN("a", math.MaxInt)
	if err != nil || r.Allowed || r.RetryAfter != time.Duration(math.MaxInt64) {
		t.Errorf("got %+v, %v; want denied with a saturated retry", r, err)
	}
}

func TestClockRegression(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, Config{Rate: 1, Per: 10 * time.Second, Capacity: 2, Shards: shards})

		fake.Advance(30 * time.Second)
		mustAllowN(t, l, "a", 2, true, 0)
		fake.Advance(5 * time.Second) // half a token accrued
		// The limiter clamps to the latest time it has *observed* for the
		// key, so make a request that observes +35s before going back.
		if r := l.Allow("a"); r.Allowed || r.RetryAfter != 5*time.Second {
			t.Fatalf("at +35s: got %+v, want denied, retry 5s", r)
		}

		fake.Set(base.Add(10 * time.Second))
		r := l.Allow("a")
		if r.Allowed {
			t.Error("tokens were granted by a clock regression")
		}
		if r.RetryAfter != 5*time.Second {
			t.Errorf("RetryAfter = %v, want 5s (as if time stood still)", r.RetryAfter)
		}

		fake.Set(time.Unix(0, 0))
		if l.Allow("a").Allowed {
			t.Error("tokens were granted by a large clock regression")
		}

		// Time recovers and passes the point where the token was due.
		fake.Set(base.Add(40 * time.Second))
		if !l.Allow("a").Allowed {
			t.Error("denied after time moved past the refill point")
		}
	})
}

func TestEvict(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, Config{Rate: 1, Per: 10 * time.Second, Capacity: 2, Shards: shards})
		mustAllowN(t, l, "old", 1, true, 1)
		fake.Advance(5 * time.Second)
		mustAllowN(t, l, "mid", 1, true, 1)
		fake.Advance(5 * time.Second) // "old" is full again; "mid" is 5s short
		mustAllowN(t, l, "new", 2, true, 0)

		l.Evict()
		if n := l.keys.Len(); n != 2 {
			t.Fatalf("after Evict: %d keys, want 2 (mid, new)", n)
		}

		// Eviction changes no decision: "old" behaves like a full bucket.
		mustAllowN(t, l, "old", 2, true, 0)
		mustAllowN(t, l, "mid", 2, false, 1)
	})
}

func TestEvictKeepsKeysWhileClockIsBehind(t *testing.T) {
	l, fake := newLimiter(t, Config{Rate: 1, Per: time.Second, Capacity: 1})
	fake.Advance(15 * time.Second)
	l.Allow("a")
	fake.Set(base)
	l.Evict()
	if l.keys.Len() != 1 {
		t.Error("key evicted although the clock is behind its last observation")
	}
	if l.Allow("a").Allowed {
		t.Error("tokens granted via Evict after regression")
	}
}

func TestNewValidation(t *testing.T) {
	ok := Config{Rate: 1, Per: time.Second, Capacity: 1}
	with := func(f func(*Config)) Config { c := ok; f(&c); return c }
	tests := []struct {
		name   string
		cfg    Config
		fields []string
		want   []error
	}{
		{"valid", ok, nil, nil},
		{"valid sharded", with(func(c *Config) { c.Shards = 8 }), nil, nil},
		{"zero rate", with(func(c *Config) { c.Rate = 0 }), []string{"Rate"}, []error{ErrInvalidRate}},
		{"negative rate", with(func(c *Config) { c.Rate = -1 }), []string{"Rate"}, []error{ErrInvalidRate}},
		{"zero per", with(func(c *Config) { c.Per = 0 }), []string{"Per"}, []error{ErrInvalidPer}},
		{"negative per", with(func(c *Config) { c.Per = -1 }), []string{"Per"}, []error{ErrInvalidPer}},
		{"zero capacity", with(func(c *Config) { c.Capacity = 0 }), []string{"Capacity"}, []error{ErrInvalidCapacity}},
		{"negative shards", with(func(c *Config) { c.Shards = -1 }), []string{"Shards"}, []error{ErrInvalidShards}},
		{"everything wrong", Config{Shards: -2},
			[]string{"Rate", "Per", "Capacity", "Shards"},
			[]error{ErrInvalidRate, ErrInvalidPer, ErrInvalidCapacity, ErrInvalidShards}},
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
	err := Config{Rate: 0, Per: time.Second, Capacity: 1}.Validate()
	want := "tokenbucket: invalid Rate 0: rate must be at least 1"
	if err == nil || err.Error() != want {
		t.Errorf("error = %v, want %q", err, want)
	}
}

func TestNilClockUsesRealClock(t *testing.T) {
	l, err := New(Config{Rate: 1, Per: time.Hour, Capacity: 1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !l.Allow("a").Allowed {
		t.Error("first request denied")
	}
}

// Concurrency tests freeze time (the rate is irrelevant) and require
// exactly Capacity winners: the check-and-take must be atomic per key.

func TestConcurrentExactlyCapacitySucceed(t *testing.T) {
	const capacity, goroutines = 100, 1000
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, Config{Rate: 1, Per: time.Hour, Capacity: capacity, Shards: shards})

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

		if got := allowed.Load(); got != capacity {
			t.Errorf("%d of %d racing requests allowed, want exactly %d", got, goroutines, capacity)
		}
	})
}

func TestConcurrentAllowNExactTotal(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, Config{Rate: 1, Per: time.Hour, Capacity: 100, Shards: shards})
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
			t.Errorf("leftover token: got %+v, want allowed with 0 remaining", r)
		}
	})
}

func TestConcurrentManyKeysEachGetCapacity(t *testing.T) {
	const keys, capacity, perKey = 20, 7, 40
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, Config{Rate: 1, Per: time.Hour, Capacity: capacity, Shards: shards})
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
			if got := allowed[k].Load(); got != capacity {
				t.Errorf("key%d: %d allowed, want %d", k, got, capacity)
			}
		}
	})
}

// TestConcurrentWithAdvancingClock mainly serves the race detector and
// exercises stale timestamps. With tokens arriving at 1 per 10s and a
// capacity of 10, N advances of 10s can admit at most 10 + N requests.
func TestConcurrentWithAdvancingClock(t *testing.T) {
	const capacity, advances, goroutines = 10, 20, 8
	l, fake := newLimiter(t, Config{Rate: 1, Per: 10 * time.Second, Capacity: capacity, Shards: 16})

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
	for w := 0; w < advances; w++ {
		time.Sleep(2 * time.Millisecond)
		fake.Advance(10 * time.Second)
	}
	close(stop)
	wg.Wait()

	if got, max := allowed.Load(), int64(capacity+advances); got > max {
		t.Errorf("%d admitted, want at most %d (capacity + one token per advance)", got, max)
	}
}

// refBucket is the definition of the algorithm with exact rational
// arithmetic from math/big, sharing no code or tricks with the 128-bit
// integer implementation.
type refBucket struct {
	rate, per, capacity *big.Int
	tokens              *big.Rat
	last                int64
}

func newRef(rate, per, capacity int64, now int64) *refBucket {
	return &refBucket{
		rate:     big.NewInt(rate),
		per:      big.NewInt(per),
		capacity: big.NewInt(capacity),
		tokens:   new(big.Rat).SetInt64(capacity),
		last:     now,
	}
}

// allow returns whether n tokens are admitted, the whole tokens remaining,
// and the exact retry delay in nanoseconds (saturated like the real one).
func (m *refBucket) allow(now, n int64) (allowed bool, remaining int64, retry int64) {
	// tokens = min(capacity, tokens + elapsed*rate/per)
	earned := new(big.Rat).SetFrac(
		new(big.Int).Mul(big.NewInt(now-m.last), m.rate), m.per)
	m.tokens.Add(m.tokens, earned)
	if c := new(big.Rat).SetInt(m.capacity); m.tokens.Cmp(c) > 0 {
		m.tokens.Set(c)
	}
	m.last = now

	need := new(big.Rat).SetInt64(n)
	if m.tokens.Cmp(need) >= 0 {
		m.tokens.Sub(m.tokens, need)
		return true, floor(m.tokens), 0
	}

	// ceil((n - tokens) * per / rate)
	deficit := new(big.Rat).Sub(need, m.tokens)
	wait := deficit.Mul(deficit, new(big.Rat).SetInt(m.per))
	wait.Quo(wait, new(big.Rat).SetInt(m.rate))
	q := ceil(wait)
	if !q.IsInt64() {
		return false, floor(m.tokens), math.MaxInt64
	}
	return false, floor(m.tokens), q.Int64()
}

func floor(r *big.Rat) int64 {
	return new(big.Int).Div(r.Num(), r.Denom()).Int64()
}

func ceil(r *big.Rat) *big.Int {
	q, m := new(big.Int).DivMod(r.Num(), r.Denom(), new(big.Int))
	if m.Sign() != 0 {
		q.Add(q, big.NewInt(1))
	}
	return q
}

// TestParameterSweepMatchesExactModel replays seeded random traffic over a
// grid of parameters, including extreme ones, and requires every decision,
// remaining count and retry delay to equal the exact rational model.
func TestParameterSweepMatchesExactModel(t *testing.T) {
	rates := []int{1, 3, 7, 1000, math.MaxInt}
	capacities := []int{1, 2, 10, 1000, math.MaxInt}
	pers := []time.Duration{
		1, 3, time.Microsecond, time.Second, time.Hour, 24 * time.Hour,
	}
	for _, rate := range rates {
		for _, capacity := range capacities {
			for _, per := range pers {
				for _, shards := range shardCounts {
					name := fmt.Sprintf("rate=%d/capacity=%d/per=%v/shards=%d", rate, capacity, per, shards)
					t.Run(name, func(t *testing.T) {
						sweep(t, rate, capacity, per, shards)
					})
				}
			}
		}
	}
}

func sweep(t *testing.T, rate, capacity int, per time.Duration, shards int) {
	rng := rand.New(rand.NewSource(int64(rate)*131 + int64(capacity)*17 + int64(per) + int64(shards)))
	fake := clock.NewFake(base)
	l, err := New(Config{Rate: rate, Per: per, Capacity: capacity, Shards: shards}, fake)
	if err != nil {
		t.Fatal(err)
	}
	model := newRef(int64(rate), int64(per), int64(capacity), fake.Now().UnixNano())

	// One token takes about per/rate nanoseconds; pick steps around that so
	// buckets spend time both empty and refilling.
	tokenNs := int64(per) / int64(rate)
	if tokenNs < 1 {
		tokenNs = 1
	}
	maxN := capacity
	if maxN > 10 {
		maxN = 10
	}

	for i := 0; i < 600; i++ {
		step := time.Duration(rng.Int63n(tokenNs*3 + 3))
		switch rng.Intn(80) {
		case 0:
			step += per * 2 // long idle: refill to full
		case 1:
			step += time.Duration(tokenNs) * time.Duration(1+rng.Intn(1000))
		}
		fake.Advance(step)

		n := 1 + rng.Intn(maxN)
		if rng.Intn(25) == 0 {
			n = capacity
		}

		now := fake.Now().UnixNano()
		wantAllowed, wantRemain, wantRetry := model.allow(now, int64(n))
		r, err := l.AllowN("k", n)
		if err != nil {
			t.Fatalf("step %d: AllowN(%d): %v", i, n, err)
		}
		if r.Allowed != wantAllowed || int64(r.Remaining) != wantRemain || int64(r.RetryAfter) != wantRetry {
			t.Fatalf("step %d (now=%d n=%d): got %+v, model says allowed=%v remaining=%d retry=%d",
				i, now, n, r, wantAllowed, wantRemain, wantRetry)
		}
	}
}

// BenchmarkAllow uses the real clock. 1,000,000 tokens a second with a
// capacity of 100 gives a steady mix of admissions and denials.
func BenchmarkAllow(b *testing.B) {
	for _, shards := range []int{0, 16, 64} {
		for _, nKeys := range []int{1, 1000} {
			b.Run(fmt.Sprintf("shards=%d/keys=%d", shards, nKeys), func(b *testing.B) {
				l, err := New(Config{Rate: 1_000_000, Per: time.Second, Capacity: 100, Shards: shards}, clock.Real{})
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
