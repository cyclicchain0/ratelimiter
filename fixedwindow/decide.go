package fixedwindow

import "time"

// params is the validated, integer form of Config used by decide.
type params struct {
	limit  int64 // requests allowed per window; >= 1
	window int64 // window length in nanoseconds; >= 1
}

// state is the per-key state: the start of the current window (aligned to
// a multiple of the window length since the Unix epoch) and how much of its
// quota has been used.
type state struct {
	windowStart int64
	count       int64
}

// decision is the outcome of one decide call.
type decision struct {
	allowed    bool
	remaining  int64
	retryAfter time.Duration
}

// decide is the pure core of the algorithm. It does no locking and reads no
// clock, so it can be tested and replayed with explicit timestamps.
//
// now is in nanoseconds since the Unix epoch and n is the number of units
// requested; callers guarantee 1 <= n <= p.limit. exists reports whether s
// holds real state; if not, s is ignored and a fresh window is started.
//
// Semantics:
//   - Windows are aligned: [k*window, (k+1)*window) for integer k.
//   - A denied request consumes nothing, including a partial AllowN.
//   - If now is earlier than the current window's start (a clock
//     regression, or a goroutine that read the clock before another one
//     advanced the window), now is clamped to the window start, so elapsed
//     time is never negative and quota is never refunded.
//   - retryAfter is the time until the current window ends, which is when
//     the quota resets. It is zero when the request is allowed.
//
// No arithmetic here can overflow: the quota check is n > limit-count
// rather than count+n > limit, and window membership is checked by
// subtraction rather than by computing the window end.
func decide(s state, exists bool, p params, now, n int64) (decision, state) {
	switch {
	case !exists:
		s = state{windowStart: alignDown(now, p.window)}
	case now < s.windowStart:
		now = s.windowStart
	case now-s.windowStart >= p.window:
		s = state{windowStart: alignDown(now, p.window)}
	}

	remaining := p.limit - s.count
	if n > remaining {
		return decision{
			allowed:    false,
			remaining:  remaining,
			retryAfter: time.Duration(p.window - (now - s.windowStart)),
		}, s
	}

	s.count += n
	return decision{allowed: true, remaining: p.limit - s.count}, s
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
