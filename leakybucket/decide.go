package leakybucket

import (
	"math"
	"math/bits"
	"time"
)

// u128 is an unsigned 128-bit integer. The backlog is measured in units of
// 1/per request, so it can reach depth*per, which needs up to 126 bits.
type u128 struct{ hi, lo uint64 }

func mul64(a, b uint64) u128 {
	hi, lo := bits.Mul64(a, b)
	return u128{hi, lo}
}

// cmp returns -1, 0 or +1.
func (a u128) cmp(b u128) int {
	switch {
	case a.hi < b.hi:
		return -1
	case a.hi > b.hi:
		return 1
	case a.lo < b.lo:
		return -1
	case a.lo > b.lo:
		return 1
	}
	return 0
}

// add returns a+b. Callers guarantee the sum fits in 128 bits.
func (a u128) add(b u128) u128 {
	lo, c := bits.Add64(a.lo, b.lo, 0)
	return u128{a.hi + b.hi + c, lo}
}

// sub returns a-b. Callers guarantee a >= b.
func (a u128) sub(b u128) u128 {
	lo, bw := bits.Sub64(a.lo, b.lo, 0)
	return u128{a.hi - b.hi - bw, lo}
}

func (a u128) isZero() bool { return a.hi == 0 && a.lo == 0 }

// ceilDiv returns ceil(a/d) for d >= 1, and reports false if the quotient
// does not fit in 64 bits. bits.Div64 panics unless hi < divisor, which is
// exactly the condition for the quotient to fit, so it is checked first.
func (a u128) ceilDiv(d uint64) (uint64, bool) {
	lo, c := bits.Add64(a.lo, d-1, 0)
	hi, c2 := bits.Add64(a.hi, 0, c)
	if c2 != 0 || hi >= d {
		return 0, false
	}
	q, _ := bits.Div64(hi, lo, d)
	return q, true
}

// params is the validated, integer form of Config used by decide.
//
// The bucket drains rate requests every per nanoseconds and holds up to
// depth requests of backlog.
type params struct {
	rate  int64 // requests drained per period; >= 1
	per   int64 // period in nanoseconds; >= 1
	depth int64 // maximum backlog in requests; >= 1

	capUnits u128 // depth*per: the backlog limit in 1/per units
}

func newParams(rate, per, depth int64) params {
	return params{
		rate:     rate,
		per:      per,
		depth:    depth,
		capUnits: mul64(uint64(depth), uint64(per)),
	}
}

// state is the per-key bucket.
//
// level is the backlog in units of 1/per request. Each elapsed nanosecond
// drains exactly rate units, so nothing is ever rounded away. A request
// adds per units. level is always <= p.capUnits.
//
// last is the latest time the bucket was brought up to date, and is used to
// clamp clock regressions.
type state struct {
	level u128
	last  int64
}

// decision is the outcome of one decide call.
type decision struct {
	allowed    bool
	remaining  int64
	delay      time.Duration // when allowed: wait before the request is served
	retryAfter time.Duration // when denied: wait before it would be admitted
}

// decide is the pure core of the algorithm: it reads no clock and does no
// locking, so it can be tested and replayed with explicit timestamps.
//
// now is in nanoseconds since the Unix epoch and n is the number of requests
// being queued; callers guarantee 1 <= n <= p.depth. exists reports whether
// s holds real state; if not, the key is new and its backlog is empty.
//
// Semantics:
//   - This is a leaky bucket as a queue (a shaper): admitted requests join a
//     backlog that drains at rate/per. A request is admitted iff the backlog
//     plus n fits within depth.
//   - An admitted request's delay is the time for the backlog ahead of it to
//     drain, rounded up to a whole nanosecond.
//   - Draining is lazy and exact: elapsed*rate units, with no remainder.
//   - A denied request is not queued and adds nothing, including a partial
//     AllowN.
//   - If now is earlier than the latest time already seen for this key, it
//     is clamped to that time, so a regression never drains or refills.
//   - retryAfter is exact: the smallest delay after which the same request,
//     made with no other traffic, would be admitted. It saturates at
//     math.MaxInt64 nanoseconds, as does delay.
func decide(s state, exists bool, p params, now, n int64) (decision, state) {
	if !exists {
		s = state{last: now}
	} else {
		if now < s.last {
			now = s.last
		}
		s = s.drain(p, now)
	}

	nUnits := mul64(uint64(n), uint64(p.per))
	room := p.capUnits.sub(s.level) // level <= capUnits is an invariant

	if nUnits.cmp(room) > 0 {
		// Denied: the backlog must shrink by need units before n fits.
		need := nUnits.sub(room)
		return decision{
			allowed:    false,
			remaining:  s.remaining(p),
			retryAfter: saturatedDuration(need, uint64(p.rate)),
		}, s
	}

	delay := saturatedDuration(s.level, uint64(p.rate))
	s.level = s.level.add(nUnits)
	return decision{
		allowed:   true,
		remaining: s.remaining(p),
		delay:     delay,
	}, s
}

// drain brings the backlog up to date at now, which must not be before
// s.last.
func (s state) drain(p params, now int64) state {
	elapsed := uint64(now - s.last)
	s.last = now
	drained := mul64(elapsed, uint64(p.rate)) // < 2^126, cannot overflow
	if drained.cmp(s.level) >= 0 {
		s.level = u128{}
	} else {
		s.level = s.level.sub(drained)
	}
	return s
}

// remaining is the number of further single requests that would be admitted
// right now: depth - ceil(level/per).
func (s state) remaining(p params) int64 {
	used, ok := s.level.ceilDiv(uint64(p.per))
	if !ok || used > uint64(p.depth) {
		return 0 // unreachable while level <= capUnits
	}
	return p.depth - int64(used)
}

// saturatedDuration returns ceil(units/rate) nanoseconds, saturating at
// math.MaxInt64.
func saturatedDuration(units u128, rate uint64) time.Duration {
	q, ok := units.ceilDiv(rate)
	if !ok || q > math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(q)
}
