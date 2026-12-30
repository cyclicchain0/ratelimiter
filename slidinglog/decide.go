package slidinglog

import "time"

// params is the validated, integer form of Config used by decide.
type params struct {
	limit  int64 // units allowed in any window-length span; >= 1
	window int64 // window length in nanoseconds; >= 1
}

// entry records n units admitted at time ts (nanoseconds since the epoch).
type entry struct {
	ts, n int64
}

// compactMin is the smallest number of consumed entries worth compacting.
const compactMin = 32

// state is the per-key log.
//
// entries[head:] are the live entries in non-decreasing ts order; entries
// before head have expired and are only kept until the next compaction.
// used is the sum of n over the live entries. last is the largest time this
// key has been evaluated at, used to clamp clock regressions.
type state struct {
	entries []entry
	head    int
	used    int64
	last    int64
}

// decision is the outcome of one decide call.
type decision struct {
	allowed    bool
	remaining  int64
	retryAfter time.Duration
}

// decide is the pure core of the algorithm: it reads no clock and does no
// locking, so it can be tested and replayed with explicit timestamps.
//
// now is in nanoseconds since the Unix epoch and n is the number of units
// requested; callers guarantee 1 <= n <= p.limit. exists reports whether s
// holds real state; if not, s is ignored.
//
// Because the returned state reuses s's backing array, decide takes
// ownership of s: callers must thread the returned state forward and must
// not use the old one again. Clone the entries first to branch a state.
//
// Semantics:
//   - A request at time t is admitted if the units admitted in
//     (t-window, t], plus n, do not exceed the limit. An entry therefore
//     expires exactly window after it was admitted.
//   - A denied request consumes nothing, including a partial AllowN.
//   - If now is earlier than the latest time already seen for this key
//     (clock regression, or a goroutine that read the clock before
//     another advanced it), now is clamped to that time, so elapsed time is
//     never negative and quota is never refunded.
//   - retryAfter is exact: the delay after which the same request, made
//     with no other traffic, would be admitted. It is zero when allowed.
//
// No arithmetic here can overflow: the quota check is n > limit-used, and
// expiry is checked by subtraction rather than by computing ts+window.
func decide(s state, exists bool, p params, now, n int64) (decision, state) {
	if !exists {
		s = state{}
	} else if now < s.last {
		now = s.last
	}
	s.last = now
	s = s.prune(now, p.window)

	remaining := p.limit - s.used
	if n > remaining {
		return decision{
			allowed:    false,
			remaining:  remaining,
			retryAfter: s.retryAfter(p.window, now, n-remaining),
		}, s
	}

	// Merge with the newest entry when the timestamps are equal. This is
	// equivalent for every future decision and bounds the log under bursts
	// that share a timestamp.
	if last := len(s.entries) - 1; last >= s.head && s.entries[last].ts == now {
		s.entries[last].n += n
	} else {
		s.entries = append(s.entries, entry{ts: now, n: n})
	}
	s.used += n
	return decision{allowed: true, remaining: p.limit - s.used}, s
}

// prune drops entries that expired by now and compacts the backing array
// when enough of it is dead. Compaction is amortised O(1) per entry.
func (s state) prune(now, window int64) state {
	for s.head < len(s.entries) && now-s.entries[s.head].ts >= window {
		s.used -= s.entries[s.head].n
		s.head++
	}
	switch {
	case s.head == len(s.entries):
		s.entries = s.entries[:0]
		s.head = 0
	case s.head >= compactMin && s.head*2 >= len(s.entries):
		k := copy(s.entries, s.entries[s.head:])
		s.entries = s.entries[:k]
		s.head = 0
	}
	return s
}

// retryAfter returns how long until entries worth at least need units have
// expired, i.e. until a request that is short by need units would fit.
// It requires need <= s.used, which holds because n <= limit.
func (s state) retryAfter(window, now, need int64) time.Duration {
	var freed int64
	for _, e := range s.entries[s.head:] {
		freed += e.n
		if freed >= need {
			// Live entries satisfy now-e.ts < window, so this is in [1, window].
			return time.Duration(window - (now - e.ts))
		}
	}
	return 0 // unreachable given the precondition
}
