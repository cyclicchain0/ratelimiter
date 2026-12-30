package tokenbucket

import (
	"math"
	"math/bits"
	"time"
)

// params is the validated, integer form of Config used by decide.
//
// The refill rate is rate tokens every per nanoseconds.
type params struct {
	rate     int64 // tokens added per period; >= 1
	per      int64 // period in nanoseconds; >= 1
	capacity int64 // maximum tokens the bucket holds; >= 1
}

// state is the per-key bucket.
//
// The balance is tokens + frac/per tokens, where 0 <= frac < per. Each
// elapsed nanosecond adds rate/per of a token, so frac accumulates in
// units of 1/per token and nothing is ever rounded away. When the bucket is
// full, frac is 0: a full bucket accrues nothing.
//
// last is the latest time the bucket was brought up to date, and is used to
// clamp clock regressions.
type state struct {
	tokens int64
	frac   int64
	last   int64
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
// now is in nanoseconds since the Unix epoch and n is the number of tokens
// requested; callers guarantee 1 <= n <= p.capacity. exists reports whether
// s holds real state; if not, the key is new and its bucket starts full.
//
// Semantics:
//   - Refill is lazy and exact: elapsed*rate/per tokens, with the
//     fractional part carried in the state.
//   - A denied request consumes nothing, including a partial AllowN.
//   - If now is earlier than the latest time already seen for this key
//     (clock regression, or a goroutine that read the clock before another
//     advanced it), now is clamped to that time: elapsed time is never
//     negative, so tokens are neither refunded nor taken away.
//   - retryAfter is exact: the smallest delay after which the same request,
//     made with no other traffic, would be admitted. It is zero when
//     allowed, and saturates at math.MaxInt64 nanoseconds.
func decide(s state, exists bool, p params, now, n int64) (decision, state) {
	if !exists {
		s = state{tokens: p.capacity, last: now}
	} else {
		if now < s.last {
			now = s.last
		}
		s = s.refill(p, now)
	}

	if n > s.tokens {
		return decision{
			allowed:    false,
			remaining:  s.tokens,
			retryAfter: s.waitFor(p, n-s.tokens),
		}, s
	}

	s.tokens -= n
	return decision{allowed: true, remaining: s.tokens}, s
}

// refill brings the bucket up to date at now, which must not be before
// s.last.
//
// elapsed*rate can exceed 64 bits, so it is computed in 128 bits. The
// quotient by per is the number of whole tokens earned; if it does not fit
// in the bucket (including the case where it does not even fit in 64 bits)
// the bucket is full.
func (s state) refill(p params, now int64) state {
	elapsed := uint64(now - s.last)
	s.last = now

	room := uint64(p.capacity - s.tokens)
	if room == 0 {
		s.frac = 0
		return s
	}

	hi, lo := bits.Mul64(elapsed, uint64(p.rate))
	lo, carry := bits.Add64(lo, uint64(s.frac), 0)
	hi += carry

	// bits.Div64 panics unless hi < per, i.e. unless the quotient fits in
	// 64 bits. A larger quotient is far beyond any capacity.
	if hi >= uint64(p.per) {
		s.tokens, s.frac = p.capacity, 0
		return s
	}
	earned, rem := bits.Div64(hi, lo, uint64(p.per))
	if earned >= room {
		s.tokens, s.frac = p.capacity, 0
		return s
	}
	s.tokens += int64(earned)
	s.frac = int64(rem)
	return s
}

// waitFor returns the exact time until need more whole tokens have accrued:
// ceil((need*per - frac) / rate) nanoseconds, computed in 128 bits and
// saturating at math.MaxInt64. It requires need >= 1, which makes the
// numerator positive because frac < per.
func (s state) waitFor(p params, need int64) time.Duration {
	hi, lo := bits.Mul64(uint64(need), uint64(p.per))
	lo, borrow := bits.Sub64(lo, uint64(s.frac), 0)
	hi -= borrow

	// Round up: add rate-1 before dividing.
	lo, carry := bits.Add64(lo, uint64(p.rate-1), 0)
	hi += carry

	if hi >= uint64(p.rate) {
		return math.MaxInt64
	}
	q, _ := bits.Div64(hi, lo, uint64(p.rate))
	if q > math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(q)
}
