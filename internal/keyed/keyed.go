// Package keyed provides a generic map of per-key state with an atomic
// read-modify-write operation.
//
// Rate limiters need check-and-update to be atomic per key: if two requests
// could both observe "one token left", both would be allowed. Map.Update runs
// a caller-supplied function while holding the lock that guards the key, so
// the read, the decision and the write happen as one step.
//
// The lock strategy is configurable. With one shard, all keys share a single
// mutex. With more shards, keys are spread across independently locked
// shards by hash. Algorithms see the same API either way, so the strategies
// can be benchmarked without touching any algorithm.
package keyed

import (
	"hash/maphash"
	"math/bits"
	"sync"
)

// maxShards bounds WithShards so rounding up to a power of two cannot
// overflow or allocate absurd amounts of memory.
const maxShards = 1 << 16

// Option configures a Map.
type Option func(*config)

type config struct {
	shards int
}

// WithShards sets the number of lock shards. The value is rounded up to the
// next power of two and capped at 65536. Values of 1 or less select a single
// lock shared by all keys, which is also the default.
func WithShards(n int) Option {
	return func(c *config) { c.shards = n }
}

type shard[S any] struct {
	mu sync.Mutex
	m  map[string]S
}

// Map holds per-key state of type S. It is safe for concurrent use.
// A Map must be created with New.
type Map[S any] struct {
	shards []shard[S]
	mask   uint64 // len(shards)-1; len(shards) is a power of two
	seed   maphash.Seed
}

// New returns an empty Map.
func New[S any](opts ...Option) *Map[S] {
	cfg := config{shards: 1}
	for _, o := range opts {
		o(&cfg)
	}
	n := roundShards(cfg.shards)

	m := &Map[S]{
		shards: make([]shard[S], n),
		mask:   uint64(n - 1),
	}
	if n > 1 {
		m.seed = maphash.MakeSeed()
	}
	for i := range m.shards {
		m.shards[i].m = make(map[string]S)
	}
	return m
}

// roundShards clamps n to [1, maxShards] and rounds it up to a power of two.
func roundShards(n int) int {
	if n <= 1 {
		return 1
	}
	if n >= maxShards {
		return maxShards
	}
	return 1 << bits.Len(uint(n-1))
}

// shardFor returns the shard guarding key. With a single shard it skips
// hashing entirely, so the single-lock strategy pays no hashing cost.
func (m *Map[S]) shardFor(key string) *shard[S] {
	if m.mask == 0 {
		return &m.shards[0]
	}
	return &m.shards[maphash.String(m.seed, key)&m.mask]
}

// Update atomically applies fn to the state stored under key.
//
// fn receives the current state and whether the key existed; if it did not,
// cur is the zero value of S. fn returns the new state and whether to keep
// the key. If keep is false the key is removed (or never created), which
// lets an algorithm drop state that has returned to its fresh condition.
//
// fn runs while the key's shard lock is held, so it must be quick and must
// not call methods on the same Map, or it will deadlock. If fn panics, the
// lock is released and the key is left unchanged.
func (m *Map[S]) Update(key string, fn func(cur S, ok bool) (next S, keep bool)) {
	sh := m.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	cur, ok := sh.m[key]
	next, keep := fn(cur, ok)
	switch {
	case keep:
		sh.m[key] = next
	case ok:
		delete(sh.m, key)
	}
}

// Delete removes key if present.
func (m *Map[S]) Delete(key string) {
	sh := m.shardFor(key)
	sh.mu.Lock()
	delete(sh.m, key)
	sh.mu.Unlock()
}

// Len returns the number of keys. With multiple shards it locks them one at
// a time, so the result is not a consistent snapshot under concurrent writes.
func (m *Map[S]) Len() int {
	total := 0
	for i := range m.shards {
		sh := &m.shards[i]
		sh.mu.Lock()
		total += len(sh.m)
		sh.mu.Unlock()
	}
	return total
}

// DeleteFunc removes every key for which pred returns true. It is intended
// for periodic eviction of idle keys. pred runs under a shard lock and must
// not call methods on the same Map. Shards are swept one at a time, so
// concurrent updates to other shards are not blocked.
func (m *Map[S]) DeleteFunc(pred func(key string, s S) bool) {
	for i := range m.shards {
		sh := &m.shards[i]
		sh.mu.Lock()
		for k, v := range sh.m {
			if pred(k, v) {
				delete(sh.m, k)
			}
		}
		sh.mu.Unlock()
	}
}
