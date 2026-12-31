// Package leakybucket implements a leaky-bucket rate limiter in its
// "shaper" form. Each key has a queue of admitted requests that drains
// continuously at Rate requests every Per. A request joins the queue only if
// the backlog plus the request fits within Depth; otherwise it is rejected.
//
// Unlike the other algorithms, an admitted request carries a Delay: the time
// until the backlog ahead of it has drained and it would be served. A caller
// that sleeps for Delay before acting produces output that never exceeds
// Rate per Per, however bursty the input. A caller that ignores Delay gets
// admission control only.
//
// Admission decisions are the same as a token bucket with capacity Depth
// that starts full. What differs is the interpretation and the result: the
// token bucket lets a burst through immediately, while the leaky bucket
// reports how far to spread it out.
//
// Draining uses exact integer arithmetic, with no floating point and no
// rounding drift. Products that could overflow 64 bits are computed in 128
// bits.
//
// Behaviour worth knowing:
//   - A new key starts with an empty backlog, so its first request has no
//     delay.
//   - A denied request is not queued and adds nothing to the backlog,
//     including a partial AllowN.
//   - Delay and RetryAfter are exact (rounded up to a whole nanosecond) and
//     saturate at math.MaxInt64 nanoseconds (about 292 years) for extreme
//     parameters.
//   - If the clock moves backwards, the limiter behaves as if time had stood
//     still; the backlog neither drains nor grows because of a regression.
//   - A request larger than Depth can never be admitted. AllowN reports that
//     with ErrExceedsDepth instead of a retry delay.
//   - Times are converted with time.Time.UnixNano, so they must fall
//     between the years 1678 and 2262.
package leakybucket

import (
	"errors"
	"fmt"
	"time"

	"github.com/cyclicchain0/ratelimiter/clock"
	"github.com/cyclicchain0/ratelimiter/internal/keyed"
)

// Errors reported for invalid configuration and invalid requests. Test for
// them with errors.Is.
var (
	ErrInvalidRate   = errors.New("rate must be at least 1")
	ErrInvalidPer    = errors.New("per must be positive")
	ErrInvalidDepth  = errors.New("depth must be at least 1")
	ErrInvalidShards = errors.New("shards must not be negative")

	// ErrInvalidN is returned by AllowN when n is less than 1.
	ErrInvalidN = errors.New("n must be at least 1")
	// ErrExceedsDepth is returned by AllowN when n is greater than the
	// bucket depth. Such a request can never be admitted, so no retry delay
	// is meaningful.
	ErrExceedsDepth = errors.New("n exceeds the depth, so the request can never be admitted")
)

// ConfigError describes one invalid Config field. It wraps one of the
// ErrInvalid* sentinels, so errors.Is and errors.As both work.
type ConfigError struct {
	Field string
	Value any
	Err   error
}

func (e *ConfigError) Error() string {
	return fmt.Sprintf("leakybucket: invalid %s %v: %v", e.Field, e.Value, e.Err)
}

func (e *ConfigError) Unwrap() error { return e.Err }

// Config configures a Limiter.
type Config struct {
	// Rate is the number of requests drained every Per. Must be >= 1. For
	// example, Rate 10 with Per time.Second serves 10 requests a second.
	Rate int
	// Per is the period over which Rate requests drain. Must be > 0. Any
	// positive duration is accepted, down to one nanosecond.
	Per time.Duration
	// Depth is the largest backlog a bucket holds, in requests. Must be
	// >= 1. It bounds both the burst accepted at once and the longest Delay,
	// which is just under Depth/Rate*Per.
	Depth int
	// Shards is the number of lock shards for per-key state. 0 or 1 uses a
	// single lock shared by all keys. Must not be negative.
	Shards int
}

// Validate reports every invalid field, joined into one error. Each element
// is a *ConfigError.
func (c Config) Validate() error {
	var errs []error
	if c.Rate < 1 {
		errs = append(errs, &ConfigError{"Rate", c.Rate, ErrInvalidRate})
	}
	if c.Per <= 0 {
		errs = append(errs, &ConfigError{"Per", c.Per, ErrInvalidPer})
	}
	if c.Depth < 1 {
		errs = append(errs, &ConfigError{"Depth", c.Depth, ErrInvalidDepth})
	}
	if c.Shards < 0 {
		errs = append(errs, &ConfigError{"Shards", c.Shards, ErrInvalidShards})
	}
	return errors.Join(errs...)
}

// Result is the outcome of a rate-limit check.
type Result struct {
	// Allowed reports whether the request was admitted to the queue.
	Allowed bool
	// Delay is how long the caller should wait before acting so that the
	// output stays within the configured rate. It is zero when the backlog
	// was empty, and always zero when Allowed is false.
	Delay time.Duration
	// Remaining is the number of further single requests that would be
	// admitted right now.
	Remaining int
	// RetryAfter is how long until the request would be admitted, assuming
	// no other traffic for the key. It is zero when Allowed is true.
	RetryAfter time.Duration
}

// Limiter is a leaky-bucket rate limiter. It is safe for concurrent use.
type Limiter struct {
	p     params
	clock clock.Clock
	keys  *keyed.Map[state]
}

// New returns a Limiter for cfg. If clk is nil, the real system clock is
// used. It returns an error if cfg is invalid.
func New(cfg Config, clk clock.Clock) (*Limiter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if clk == nil {
		clk = clock.Real{}
	}
	return &Limiter{
		p:     newParams(int64(cfg.Rate), int64(cfg.Per), int64(cfg.Depth)),
		clock: clk,
		keys:  keyed.New[state](keyed.WithShards(cfg.Shards)),
	}, nil
}

// Allow reports whether one request may join key's queue now.
func (l *Limiter) Allow(key string) Result {
	// n = 1 is always valid because Depth >= 1, so there is no error.
	r, _ := l.AllowN(key, 1)
	return r
}

// AllowN reports whether n requests may join key's queue now. They are
// admitted all together or not at all.
//
// It returns ErrInvalidN if n < 1 and ErrExceedsDepth if n is greater than
// the depth; in both cases nothing is queued and the Result is zero.
func (l *Limiter) AllowN(key string, n int) (Result, error) {
	if n < 1 {
		return Result{}, ErrInvalidN
	}
	if int64(n) > l.p.depth {
		return Result{}, ErrExceedsDepth
	}

	// The clock is read outside the lock. Another goroutine may therefore
	// record a later time for this key before we get the lock; decide
	// clamps such a stale timestamp rather than treating it as an error.
	now := l.clock.Now().UnixNano()

	var d decision
	l.keys.Update(key, func(cur state, ok bool) (state, bool) {
		var next state
		d, next = decide(cur, ok, l.p, now, int64(n))
		return next, true
	})
	return Result{
		Allowed:    d.allowed,
		Delay:      d.delay,
		Remaining:  int(d.remaining),
		RetryAfter: d.retryAfter,
	}, nil
}

// Evict removes keys whose backlog has fully drained. An empty bucket is
// identical to a new key's, so as long as the clock does not move backwards
// afterwards, eviction never changes a decision; it only frees memory. Keys
// are kept if the clock currently reads earlier than the key's latest
// observation. Call it periodically if the set of keys is large or
// unbounded.
func (l *Limiter) Evict() {
	now := l.clock.Now().UnixNano()
	l.keys.DeleteFunc(func(_ string, s state) bool {
		if now < s.last {
			return false
		}
		return s.drain(l.p, now).level.isZero()
	})
}
