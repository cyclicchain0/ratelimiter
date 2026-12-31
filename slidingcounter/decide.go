package slidingcounter

import (
	"math"
	"math/bits"
	"time"
)

// params is the validated, integer form of Config used by decide.
type params struct {
	limit  int64 // admitted units the estimate may reach; >= 1
	window int64 // window length in nanoseconds; >= 1
}

// state is the per-key state: the counts of two adjacent aligned windows.
//
// windowStart is the start of the current window (a multiple of the window
// length since the epoch), cur is the units admitted in it, and prev is the
// units admitted in the window before it. last is the latest time the key
// was evaluated at, used to clamp clock regressions. The state is a fixed
// size, however much traffic a key sees.
type state struct {
	windowStart int64
	cur         int64
	prev        int64
	last        int64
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
// The estimate of recent load at time now, with pos the time elapsed in the
// current window, is
//
//	E = cur + prev * (window - pos) / window
//
// that is, everything in the current window plus the share of the previous
// window that a sliding window ending now would still cover, assuming the
// previous window's traffic was spread evenly. A request for n units is
// admitted if E + n <= limit.
//
// The comparison is done exactly, with no rounding, by multiplying through
// by window: (cur+n)*window + prev*(window-pos) <= limit*window, in 128 bits.
//
// now is in nanoseconds since the Unix epoch; callers guarantee
// 1 <= n <= p.limit. exists reports whether s holds real state.
//
// Semantics:
//   - A denied request consumes nothing, including a partial AllowN.
//   - If now is earlier than the latest time already seen for this key
//     (clock regression, or a goroutine that read the clock before another
//     advanced it), now is clamped to that time.
//   - E is continuous across window boundaries and never increases without
//     new traffic, so retryAfter is well defined and exact: the smallest
//     delay after which the same request, with no other traffic, would be
//     admitted. It is zero when allowed and saturates at math.MaxInt64.
//   - remaining is the largest n that would be admitted right now,
//     limit - ceil(E), after this call's effect.
func decide(s state, exists bool, p params, now, n int64) (decision, state) {
	if !exists {
		s = state{windowStart: alignDown(now, p.window)}
	} else {
		if now < s.last {
			now = s.last
		}
		s = s.roll(p, now)
	}
	s.last = now
	pos := now - s.windowStart // in [0, window)

	if admits(s, p, pos, n) {
		s.cur += n
		return decision{allowed: true, remaining: remaining(s, p, pos)}, s
	}
	return decision{
		allowed:    false,
		remaining:  remaining(s, p, pos),
		retryAfter: retryAfter(s, p, pos, n),
	}, s
}

// roll advances the window pair to the window containing now.
func (s state) roll(p params, now int64) state {
	elapsed := now - s.windowStart
	switch {
	case elapsed < p.window:
		// still in the current window
	case elapsed-p.window < p.window:
		// the next window: the current one becomes the previous one
		s.prev = s.cur
		s.cur = 0
		s.windowStart += p.window
	default:
		// at least one whole window with no traffic: nothing carries over
		s.prev, s.cur = 0, 0
		s.windowStart = alignDown(now, p.window)
	}
	return s
}

// alignDown returns the start of the window containing t, using floor
// semantics so that times before the epoch align correctly too.
func alignDown(t, window int64) int64 {
	r := t % window
	if r < 0 {
		r += window
	}
	return t - r
}

// admits reports whether E + n <= limit, exactly. Every term fits in 128
// bits: (cur+n) and prev are below 2^64 and 2^63, window and window-pos
// below 2^63, and the sum of the two products is below 2^128.
func admits(s state, p params, pos, n int64) bool {
	w := uint64(p.window)
	lhsHi, lhsLo := bits.Mul64(uint64(s.cur)+uint64(n), w)
	prevHi, prevLo := bits.Mul64(uint64(s.prev), uint64(p.window-pos))
	lhsLo, c := bits.Add64(lhsLo, prevLo, 0)
	lhsHi, _ = bits.Add64(lhsHi, prevHi, c)

	rhsHi, rhsLo := bits.Mul64(uint64(p.limit), w)
	return lhsHi < rhsHi || (lhsHi == rhsHi && lhsLo <= rhsLo)
}

// remaining returns limit - ceil(E): the largest request that would be
// admitted at pos given the state s. E never exceeds limit, so the result is
// not negative.
func remaining(s state, p params, pos int64) int64 {
	// ceil(prev*(window-pos)/window); the quotient is at most prev, so
	// Div64's precondition (quotient < 2^64) holds.
	hi, lo := bits.Mul64(uint64(s.prev), uint64(p.window-pos))
	lo, c := bits.Add64(lo, uint64(p.window-1), 0)
	hi += c
	prevShare, _ := bits.Div64(hi, lo, uint64(p.window))

	r := p.limit - s.cur - int64(prevShare)
	if r < 0 {
		return 0
	}
	return r
}

// retryAfter returns the exact wait until a request for n units is
// admitted, assuming no other traffic. It requires that the request is
// currently denied.
//
// Within the current window, E falls linearly as pos grows, so the request
// fits once prev*(window-pos') <= slack*window, where slack = limit-cur-n
// (which must be non-negative for the current window to ever work).
//
// If it cannot fit in this window, the earliest chance is in the next one,
// where cur becomes prev and the same inequality applies with slack =
// limit-n. If even that window's start is too heavy, it fits at the start of
// the window after, when nothing carries over.
func retryAfter(s state, p params, pos, n int64) time.Duration {
	w := uint64(p.window)
	toEnd := w - uint64(pos)

	// Case A: becomes possible later in the current window.
	if slack := p.limit - s.cur - n; slack >= 0 && s.prev > 0 {
		m := floorDiv(uint64(slack), w, uint64(s.prev)) // window-pos' must be <= m
		if m >= 1 && m < w-uint64(pos) {
			return saturate(w - m - uint64(pos))
		}
	}

	// Case B: next window. slack2 = limit-n >= 0 because n <= limit.
	if s.cur == 0 {
		return saturate(toEnd) // nothing carries over from this window
	}
	m2 := floorDiv(uint64(p.limit-n), w, uint64(s.cur))
	switch {
	case m2 >= w:
		return saturate(toEnd) // fits right at the start of the next window
	case m2 >= 1:
		return saturate(toEnd + (w - m2))
	default:
		return saturate(toEnd + w) // only once this window has fully aged out
	}
}

// floorDiv returns floor(a*b/c) for c >= 1, saturating at MaxUint64 when
// the quotient does not fit in 64 bits.
func floorDiv(a, b, c uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi >= c {
		return math.MaxUint64
	}
	q, _ := bits.Div64(hi, lo, c)
	return q
}

// saturate converts nanoseconds to a Duration, capping at MaxInt64.
func saturate(ns uint64) time.Duration {
	if ns > math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(ns)
}
