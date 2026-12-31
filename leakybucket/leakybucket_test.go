package leakybucket

import (
	"errors"
	"fmt"
	"strings"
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

func TestQueueBuildsThenShapesToRate(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		// 10 a second, queue of 5.
		l, fake := newLimiter(t, Config{Rate: 10, Per: time.Second, Depth: 5, Shards: shards})

		for i := 0; i < 5; i++ {
			r := l.Allow("a")
			want := time.Duration(i) * 100 * time.Millisecond
			if !r.Allowed || r.Delay != want || r.Remaining != 4-i || r.RetryAfter != 0 {
				t.Fatalf("req %d: got %+v, want allowed delay %v remaining %d", i, r, want, 4-i)
			}
		}
		if r := l.Allow("a"); r.Allowed || r.Delay != 0 || r.RetryAfter != 100*time.Millisecond {
			t.Fatalf("6th: got %+v, want denied, retry 100ms", r)
		}

		// Steady state: one slot frees every 100ms, and each newcomer waits
		// behind a full queue.
		for i := 0; i < 20; i++ {
			fake.Advance(100*time.Millisecond - time.Nanosecond)
			if r := l.Allow("a"); r.Allowed || r.RetryAfter != time.Nanosecond {
				t.Fatalf("cycle %d, 1ns early: got %+v", i, r)
			}
			fake.Advance(time.Nanosecond)
			if r := l.Allow("a"); !r.Allowed || r.Delay != 400*time.Millisecond || r.Remaining != 0 {
				t.Fatalf("cycle %d, on time: got %+v", i, r)
			}
		}
	})
}

func TestKeysAreIndependent(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, Config{Rate: 1, Per: time.Second, Depth: 1, Shards: shards})
		if !l.Allow("a").Allowed || l.Allow("a").Allowed {
			t.Fatal("a: want admit then deny")
		}
		if !l.Allow("b").Allowed {
			t.Fatal("b should be unaffected by a")
		}
	})
}

func TestAllowNWeightedAndAllOrNothing(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, _ := newLimiter(t, Config{Rate: 1, Per: time.Second, Depth: 4, Shards: shards})

		r, err := l.AllowN("a", 3)
		if err != nil || !r.Allowed || r.Remaining != 1 || r.Delay != 0 {
			t.Fatalf("AllowN 3: %+v, %v", r, err)
		}
		// 2 do not fit in the 1 left: nothing is queued.
		r, err = l.AllowN("a", 2)
		if err != nil || r.Allowed || r.Remaining != 1 || r.RetryAfter != time.Second {
			t.Fatalf("AllowN 2: %+v, %v", r, err)
		}
		// So 1 still fits, and waits behind the 3 queued.
		r, err = l.AllowN("a", 1)
		if err != nil || !r.Allowed || r.Remaining != 0 || r.Delay != 3*time.Second {
			t.Fatalf("AllowN 1: %+v, %v", r, err)
		}
	})
}

func TestAllowNErrors(t *testing.T) {
	l, _ := newLimiter(t, Config{Rate: 1, Per: time.Second, Depth: 3})
	for _, n := range []int{0, -1} {
		if r, err := l.AllowN("a", n); !errors.Is(err, ErrInvalidN) || r != (Result{}) {
			t.Fatalf("n=%d: %+v, %v", n, r, err)
		}
	}
	if r, err := l.AllowN("a", 4); !errors.Is(err, ErrExceedsDepth) || r != (Result{}) {
		t.Fatalf("n=4: %+v, %v", r, err)
	}
	// Rejected requests must not have touched the bucket.
	if r := l.Allow("a"); !r.Allowed || r.Remaining != 2 || r.Delay != 0 {
		t.Fatalf("after errors: %+v", r)
	}
}

func TestFractionalRateIsExact(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		// 3 a second, depth 1: slot frees every 333,333,333.33ns. A request
		// is admitted after exactly 1s for every 3, with no drift.
		l, fake := newLimiter(t, Config{Rate: 3, Per: time.Second, Depth: 1, Shards: shards})
		admitted := 0
		for i := 0; i < 3000; i++ {
			if l.Allow("a").Allowed {
				admitted++
			}
			fake.Advance(time.Millisecond)
		}
		// 3000ms at 3/s, plus the initial free slot.
		if admitted != 9 && admitted != 10 {
			t.Fatalf("admitted %d, want 9 or 10", admitted)
		}
		fake.Advance(time.Hour)
		l.Evict()
	})
}

func TestClockRegression(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, Config{Rate: 1, Per: time.Second, Depth: 2, Shards: shards})
		fake.Advance(10 * time.Second)
		if r, _ := l.AllowN("a", 2); !r.Allowed {
			t.Fatal("setup")
		}
		fake.Set(base.Add(5 * time.Second)) // regress
		if r := l.Allow("a"); r.Allowed || r.RetryAfter != time.Second {
			t.Fatalf("after regression: %+v, want denied retry 1s", r)
		}
		fake.Set(base.Add(11 * time.Second))
		if r := l.Allow("a"); !r.Allowed || r.Delay != time.Second {
			t.Fatalf("1s after the latest observation: %+v", r)
		}
	})
}

func TestEvict(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		l, fake := newLimiter(t, Config{Rate: 1, Per: time.Second, Depth: 2, Shards: shards})
		l.AllowN("busy", 2)
		l.AllowN("idle", 1)
		fake.Advance(time.Second)
		l.Evict() // idle has drained; busy has 1 left
		if n := l.keys.Len(); n != 1 {
			t.Fatalf("after 1s: %d keys, want 1", n)
		}
		fake.Advance(time.Second)
		l.Evict()
		if n := l.keys.Len(); n != 0 {
			t.Fatalf("after 2s: %d keys, want 0", n)
		}

		// A key observed in the future is kept when the clock regresses.
		l.Allow("future")
		fake.Set(base.Add(-time.Hour))
		l.Evict()
		if n := l.keys.Len(); n != 1 {
			t.Fatalf("regressed clock: %d keys, want 1", n)
		}
	})
}

// TestEvictDoesNotChangeDecisions: dropping a drained key is
// indistinguishable from keeping it.
func TestEvictDoesNotChangeDecisions(t *testing.T) {
	cfg := Config{Rate: 7, Per: time.Second, Depth: 5}
	a, fa := newLimiter(t, cfg)
	b, fb := newLimiter(t, cfg)
	for i := 0; i < 500; i++ {
		d := time.Duration(i%13) * 40 * time.Millisecond
		fa.Advance(d)
		fb.Advance(d)
		b.Evict()
		ra, rb := a.Allow("k"), b.Allow("k")
		if ra != rb {
			t.Fatalf("step %d: %+v vs %+v", i, ra, rb)
		}
	}
}

func TestNewValidation(t *testing.T) {
	if _, err := New(Config{Rate: 1, Per: time.Second, Depth: 1}, nil); err != nil {
		t.Fatalf("valid config with nil clock: %v", err)
	}
	_, err := New(Config{Rate: 0, Per: 0, Depth: 0, Shards: -1}, nil)
	for _, want := range []error{ErrInvalidRate, ErrInvalidPer, ErrInvalidDepth, ErrInvalidShards} {
		if !errors.Is(err, want) {
			t.Errorf("error %v does not wrap %v", err, want)
		}
	}
	var ce *ConfigError
	if !errors.As(err, &ce) {
		t.Fatal("errors.As *ConfigError failed")
	}
}

func TestConfigErrorMessage(t *testing.T) {
	err := (&ConfigError{Field: "Rate", Value: 0, Err: ErrInvalidRate}).Error()
	if !strings.Contains(err, "leakybucket") || !strings.Contains(err, "Rate") ||
		!strings.Contains(err, ErrInvalidRate.Error()) {
		t.Fatalf("message %q", err)
	}
}

func TestRealClockDefault(t *testing.T) {
	l, err := New(Config{Rate: 1000, Per: time.Second, Depth: 2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r := l.Allow("x"); !r.Allowed {
		t.Fatalf("got %+v", r)
	}
}

// TestRemainingClampsAtZero covers the defensive guard in remaining.
func TestRemainingClampsAtZero(t *testing.T) {
	p := mkParams(1, 10, 2)
	if got := (state{level: mul64(3, 10)}).remaining(p); got != 0 {
		t.Fatalf("over-full level: remaining %d, want 0", got)
	}
	if got := (state{level: u128{hi: 1}}).remaining(mkParams(1, 1, 1)); got != 0 {
		t.Fatalf("huge level: remaining %d, want 0", got)
	}
}

// TestConcurrentExactlyDepthWin: with the clock frozen, N goroutines race
// for one key and exactly Depth of them are admitted.
func TestConcurrentExactlyDepthWin(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		const depth, workers, attempts = 100, 32, 50
		l, _ := newLimiter(t, Config{Rate: 1, Per: time.Second, Depth: depth, Shards: shards})

		var admitted atomic.Int64
		var maxDelay atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < attempts; i++ {
					r := l.Allow("hot")
					if r.Allowed {
						admitted.Add(1)
						for {
							cur := maxDelay.Load()
							if int64(r.Delay) <= cur || maxDelay.CompareAndSwap(cur, int64(r.Delay)) {
								break
							}
						}
					}
				}
			}()
		}
		wg.Wait()
		if got := admitted.Load(); got != depth {
			t.Fatalf("admitted %d, want exactly %d", got, depth)
		}
		// Delays are distinct multiples of 1s: the last admitted waited
		// behind depth-1 others.
		if got := time.Duration(maxDelay.Load()); got != (depth-1)*time.Second {
			t.Fatalf("max delay %v, want %v", got, (depth-1)*time.Second)
		}
	})
}

func TestConcurrentManyKeys(t *testing.T) {
	forEachShards(t, func(t *testing.T, shards int) {
		const keys, depth = 50, 10
		l, _ := newLimiter(t, Config{Rate: 1, Per: time.Second, Depth: depth, Shards: shards})
		var admitted [keys]atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < 16; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 20*keys; i++ {
					k := i % keys
					if l.Allow(fmt.Sprintf("k%d", k)).Allowed {
						admitted[k].Add(1)
					}
				}
			}()
		}
		wg.Wait()
		for k := range admitted {
			if got := admitted[k].Load(); got != depth {
				t.Fatalf("key %d admitted %d, want %d", k, got, depth)
			}
		}
	})
}
