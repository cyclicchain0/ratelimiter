package bench

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cyclicchain0/ratelimiter/fixedwindow"
	"github.com/cyclicchain0/ratelimiter/leakybucket"
	"github.com/cyclicchain0/ratelimiter/slidingcounter"
	"github.com/cyclicchain0/ratelimiter/slidinglog"
	"github.com/cyclicchain0/ratelimiter/tokenbucket"
)

// allowFunc reports whether key was admitted.
type allowFunc func(key string) bool

// impl builds a limiter with the real clock and returns its Allow.
type impl struct {
	name string
	new  func(limit int, window time.Duration, shards int) (allowFunc, error)
}

// impls is every algorithm, configured to limit per window. The two buckets
// take limit as rate per window and as burst size.
var impls = []impl{
	{"fixedwindow", func(limit int, w time.Duration, shards int) (allowFunc, error) {
		l, err := fixedwindow.New(fixedwindow.Config{Limit: limit, Window: w, Shards: shards}, nil)
		if err != nil {
			return nil, err
		}
		return func(k string) bool { return l.Allow(k).Allowed }, nil
	}},
	{"slidinglog", func(limit int, w time.Duration, shards int) (allowFunc, error) {
		l, err := slidinglog.New(slidinglog.Config{Limit: limit, Window: w, Shards: shards}, nil)
		if err != nil {
			return nil, err
		}
		return func(k string) bool { return l.Allow(k).Allowed }, nil
	}},
	{"slidingcounter", func(limit int, w time.Duration, shards int) (allowFunc, error) {
		l, err := slidingcounter.New(slidingcounter.Config{Limit: limit, Window: w, Shards: shards}, nil)
		if err != nil {
			return nil, err
		}
		return func(k string) bool { return l.Allow(k).Allowed }, nil
	}},
	{"tokenbucket", func(limit int, w time.Duration, shards int) (allowFunc, error) {
		l, err := tokenbucket.New(tokenbucket.Config{Rate: limit, Per: w, Capacity: limit, Shards: shards}, nil)
		if err != nil {
			return nil, err
		}
		return func(k string) bool { return l.Allow(k).Allowed }, nil
	}},
	{"leakybucket", func(limit int, w time.Duration, shards int) (allowFunc, error) {
		l, err := leakybucket.New(leakybucket.Config{Rate: limit, Per: w, Depth: limit, Shards: shards}, nil)
		if err != nil {
			return nil, err
		}
		return func(k string) bool { return l.Allow(k).Allowed }, nil
	}},
}

// The allow-path configuration admits nearly everything. The window is short
// so the sliding log, whose state grows with admitted requests in the window,
// stays bounded: it is the honest cost of an exact log, not an artefact.
const (
	allowLimit  = 1 << 30
	allowWindow = 10 * time.Millisecond

	// The deny-path configuration admits one request, then denies for an hour.
	denyLimit  = 1
	denyWindow = time.Hour
)

func mustNew(b testing.TB, im impl, limit int, w time.Duration, shards int) allowFunc {
	b.Helper()
	f, err := im.new(limit, w, shards)
	if err != nil {
		b.Fatalf("%s: %v", im.name, err)
	}
	return f
}

func makeKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("user-%d", i)
	}
	return keys
}

// forEachImpl runs f as a sub-benchmark per algorithm.
func forEachImpl(b *testing.B, f func(b *testing.B, im impl)) {
	for _, im := range impls {
		b.Run(im.name, func(b *testing.B) { f(b, im) })
	}
}

// runKeys drives allow from every parallel goroutine across keys, each
// goroutine starting at a different offset and striding through them so
// goroutines do not all hit the same key at the same moment.
func runKeys(b *testing.B, allow allowFunc, keys []string) {
	var next atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := int(next.Add(1)) * 7919 // prime stride spreads the starts
		for pb.Next() {
			i++
			allow(keys[i%len(keys)])
		}
	})
}

// BenchmarkAllow: one key, requests admitted.
func BenchmarkAllow(b *testing.B) {
	forEachImpl(b, func(b *testing.B, im impl) {
		allow := mustNew(b, im, allowLimit, allowWindow, 0)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			allow("hot")
		}
	})
}

// BenchmarkDeny: one key, requests denied.
func BenchmarkDeny(b *testing.B) {
	forEachImpl(b, func(b *testing.B, im impl) {
		allow := mustNew(b, im, denyLimit, denyWindow, 0)
		allow("hot") // use up the one request
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			allow("hot")
		}
	})
}

// BenchmarkKeys: parallel traffic over many keys, with one lock and with
// sharded locks. Run with -cpu 1,4,16 to see the effect of contention.
func BenchmarkKeys(b *testing.B) {
	for _, nKeys := range []int{1_000, 100_000} {
		keys := makeKeys(nKeys)
		for _, shards := range []int{1, 16, 256} {
			b.Run(fmt.Sprintf("keys=%d/shards=%d", nKeys, shards), func(b *testing.B) {
				forEachImpl(b, func(b *testing.B, im impl) {
					allow := mustNew(b, im, allowLimit, allowWindow, shards)
					for _, k := range keys { // create every key up front
						allow(k)
					}
					runKeys(b, allow, keys)
				})
			})
		}
	}
}

// BenchmarkContended: every goroutine hits the same key. Sharding cannot
// help here, so this isolates the cost of the per-key critical section.
func BenchmarkContended(b *testing.B) {
	forEachImpl(b, func(b *testing.B, im impl) {
		allow := mustNew(b, im, allowLimit, allowWindow, 256)
		runKeys(b, allow, []string{"hot"})
	})
}

// BenchmarkMemoryPerKey reports the heap held per tracked key, as B/key.
// Each iteration builds a limiter, touches n distinct keys once, and
// measures the heap after a garbage collection. Key strings are created
// before the baseline, so the figure is the limiter's own cost: map
// entries, per-key state and shard overhead.
func BenchmarkMemoryPerKey(b *testing.B) {
	for _, n := range []int{1_000, 100_000, 1_000_000} {
		keys := makeKeys(n)
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			forEachImpl(b, func(b *testing.B, im impl) {
				var total float64
				for i := 0; i < b.N; i++ {
					before := heapInUse()
					allow := mustNew(b, im, 100, time.Hour, 64)
					for _, k := range keys {
						allow(k)
					}
					after := heapInUse()
					total += float64(after-before) / float64(n)
					runtime.KeepAlive(allow)
				}
				b.ReportMetric(total/float64(b.N), "B/key")
			})
		})
	}
}

// heapInUse is the live heap after a full collection.
func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}
