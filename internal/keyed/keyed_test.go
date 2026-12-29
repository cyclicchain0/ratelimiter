package keyed

import (
	"fmt"
	"sync"
	"testing"
)

// strategies are the lock configurations every behavioural test runs under.
var strategies = []struct {
	name string
	opts []Option
}{
	{"single", nil},
	{"sharded16", []Option{WithShards(16)}},
}

func forEachStrategy(t *testing.T, f func(t *testing.T, newMap func() *Map[int])) {
	t.Helper()
	for _, s := range strategies {
		t.Run(s.name, func(t *testing.T) {
			f(t, func() *Map[int] { return New[int](s.opts...) })
		})
	}
}

// incr is an Update callback that adds one to the stored counter.
func incr(cur int, _ bool) (int, bool) { return cur + 1, true }

func get(m *Map[int], key string) (val int, ok bool) {
	m.Update(key, func(cur int, exists bool) (int, bool) {
		val, ok = cur, exists
		return cur, exists // leave the key exactly as it was
	})
	return val, ok
}

func TestUpdateCreatesMissingKeyWithZeroValue(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		called := false
		m.Update("a", func(cur int, ok bool) (int, bool) {
			called = true
			if ok || cur != 0 {
				t.Errorf("missing key: got cur=%d ok=%v, want 0,false", cur, ok)
			}
			return 7, true
		})
		if !called {
			t.Fatal("fn was not called")
		}
		if v, ok := get(m, "a"); !ok || v != 7 {
			t.Errorf("after create: got %d,%v, want 7,true", v, ok)
		}
	})
}

func TestUpdateSeesPreviousState(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		for i := 0; i < 3; i++ {
			m.Update("a", incr)
		}
		if v, ok := get(m, "a"); !ok || v != 3 {
			t.Errorf("got %d,%v, want 3,true", v, ok)
		}
	})
}

func TestUpdateKeepFalseRemovesExistingKey(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		m.Update("a", incr)
		m.Update("a", func(cur int, ok bool) (int, bool) { return 0, false })
		if _, ok := get(m, "a"); ok {
			t.Error("key still present after keep=false")
		}
		if n := m.Len(); n != 0 {
			t.Errorf("Len = %d, want 0", n)
		}
	})
}

func TestUpdateKeepFalseDoesNotCreateKey(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		m.Update("a", func(cur int, ok bool) (int, bool) { return 5, false })
		if n := m.Len(); n != 0 {
			t.Errorf("Len = %d, want 0: keep=false must not create a key", n)
		}
	})
}

func TestUpdatePanicReleasesLockAndLeavesKeyUnchanged(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		m.Update("a", func(int, bool) (int, bool) { return 1, true })

		func() {
			defer func() {
				if recover() == nil {
					t.Error("expected panic to propagate")
				}
			}()
			m.Update("a", func(int, bool) (int, bool) { panic("boom") })
		}()

		// Would deadlock if the lock had leaked.
		if v, ok := get(m, "a"); !ok || v != 1 {
			t.Errorf("after panic: got %d,%v, want 1,true", v, ok)
		}
	})
}

func TestDelete(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		m.Update("a", incr)
		m.Update("b", incr)
		m.Delete("a")
		m.Delete("missing") // must be a no-op
		if _, ok := get(m, "a"); ok {
			t.Error("a still present after Delete")
		}
		if _, ok := get(m, "b"); !ok {
			t.Error("b was removed by Delete(a)")
		}
	})
}

func TestLen(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		if n := m.Len(); n != 0 {
			t.Fatalf("empty Len = %d", n)
		}
		for i := 0; i < 100; i++ {
			m.Update(fmt.Sprint("k", i), incr)
		}
		m.Update("k0", incr) // existing key must not grow Len
		if n := m.Len(); n != 100 {
			t.Errorf("Len = %d, want 100", n)
		}
	})
}

func TestDeleteFunc(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		for i := 0; i < 100; i++ {
			i := i
			m.Update(fmt.Sprint("k", i), func(int, bool) (int, bool) { return i, true })
		}
		m.DeleteFunc(func(_ string, v int) bool { return v%2 == 0 })
		if n := m.Len(); n != 50 {
			t.Fatalf("Len = %d, want 50", n)
		}
		for i := 0; i < 100; i++ {
			_, ok := get(m, fmt.Sprint("k", i))
			if want := i%2 == 1; ok != want {
				t.Errorf("k%d present=%v, want %v", i, ok, want)
			}
		}
	})
}

func TestRoundShards(t *testing.T) {
	tests := []struct{ in, want int }{
		{-5, 1}, {0, 1}, {1, 1}, {2, 2}, {3, 4}, {5, 8}, {16, 16}, {17, 32},
		{maxShards, maxShards}, {maxShards + 1, maxShards}, {int(^uint(0) >> 1), maxShards},
	}
	for _, tc := range tests {
		if got := roundShards(tc.in); got != tc.want {
			t.Errorf("roundShards(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestShardCountFromOptions(t *testing.T) {
	tests := []struct {
		opts []Option
		want int
	}{
		{nil, 1},
		{[]Option{WithShards(1)}, 1},
		{[]Option{WithShards(5)}, 8},
		{[]Option{WithShards(4), WithShards(64)}, 64}, // last option wins
	}
	for _, tc := range tests {
		if got := len(New[int](tc.opts...).shards); got != tc.want {
			t.Errorf("shards = %d, want %d", got, tc.want)
		}
	}
}

// TestUpdateIsAtomicPerKey is the property the package exists for: many
// goroutines doing read-modify-write on one key must not lose updates.
func TestUpdateIsAtomicPerKey(t *testing.T) {
	const goroutines, perGoroutine = 64, 1000
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		var wg sync.WaitGroup
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < perGoroutine; i++ {
					m.Update("hot", incr)
				}
			}()
		}
		wg.Wait()
		if v, _ := get(m, "hot"); v != goroutines*perGoroutine {
			t.Errorf("counter = %d, want %d: updates were lost", v, goroutines*perGoroutine)
		}
	})
}

func TestKeysAreIndependentUnderConcurrency(t *testing.T) {
	const keys, perKey = 200, 50
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		var wg sync.WaitGroup
		for k := 0; k < keys; k++ {
			key := fmt.Sprint("k", k)
			// Two goroutines per key, so each key is contended too.
			for w := 0; w < 2; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < perKey/2; i++ {
						m.Update(key, incr)
					}
				}()
			}
		}
		wg.Wait()
		if n := m.Len(); n != keys {
			t.Fatalf("Len = %d, want %d", n, keys)
		}
		for k := 0; k < keys; k++ {
			if v, _ := get(m, fmt.Sprint("k", k)); v != perKey {
				t.Errorf("k%d = %d, want %d", k, v, perKey)
			}
		}
	})
}

// TestConcurrentDeleteFuncAndUpdate exists mainly for the race detector.
func TestConcurrentDeleteFuncAndUpdate(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, newMap func() *Map[int]) {
		m := newMap()
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 500; i++ {
					m.Update(fmt.Sprint("k", i%50), incr)
					_ = m.Len()
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				m.DeleteFunc(func(string, int) bool { return true })
			}
		}()
		wg.Wait()
	})
}

// TestShardDistribution is a smoke test that the hash spreads keys, not a
// statistical proof.
func TestShardDistribution(t *testing.T) {
	const shards, keys = 16, 10000
	m := New[int](WithShards(shards))
	for i := 0; i < keys; i++ {
		m.Update(fmt.Sprint("user:", i), incr)
	}
	mean := keys / shards
	for i := range m.shards {
		n := len(m.shards[i].m)
		if n == 0 || n > mean*2 {
			t.Errorf("shard %d holds %d keys (mean %d)", i, n, mean)
		}
	}
}

// Benchmarks: a skeleton to compare lock strategies early. The full
// benchmark suite (memory per key, 1K/100K/1M keys) lives in the bench step.

func benchUpdate(b *testing.B, opts []Option, nKeys int) {
	m := New[int](opts...)
	keys := make([]string, nKeys)
	for i := range keys {
		keys[i] = fmt.Sprint("key:", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			m.Update(keys[i%nKeys], incr)
			i++
		}
	})
}

func BenchmarkUpdateParallel(b *testing.B) {
	for _, s := range []struct {
		name string
		opts []Option
	}{
		{"single", nil},
		{"sharded16", []Option{WithShards(16)}},
		{"sharded64", []Option{WithShards(64)}},
	} {
		b.Run(s.name+"/hotKey", func(b *testing.B) { benchUpdate(b, s.opts, 1) })
		b.Run(s.name+"/spread1K", func(b *testing.B) { benchUpdate(b, s.opts, 1000) })
	}
}
