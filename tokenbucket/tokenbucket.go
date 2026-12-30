// Package tokenbucket implements a token-bucket rate limiter. Each key has a
// bucket that holds up to Capacity tokens and refills continuously at Rate
// tokens every Per. A request takes tokens from the bucket and is admitted
// only if enough are there.
//
// This lets a key burst up to Capacity requests at once and then sustain
// Rate per Per on average, so the two numbers control burstiness and
// long-run throughput independently. A new key starts with a full bucket.
//
// Refill uses exact integer arithmetic, with no floating point and no
// rounding drift: after any sequence of calls, the tokens earned over a
// span of time are exactly elapsed*Rate/Per, whether the span was observed
// in one step or a million. Products that could overflow 64 bits are
// computed in 128 bits.
//
// Behaviour worth knowing:
//   - Capacity may be smaller or larger than Rate. A small Capacity just
//     means small bursts; a large one means long idle periods bank a large
//     burst.
//   - A denied request does not consume tokens, including a partial AllowN.
//   - RetryAfter is exact: the shortest delay after which the same request
//     would succeed if no other traffic arrived for the key. It saturates
//     at math.MaxInt64 nanoseconds (about 292 years) for extreme
//     parameters.
//   - If the clock moves backwards, the limiter behaves as if time had stood
//     still; it neither refunds nor removes tokens because of a regression.
//   - A request larger than Capacity can never succeed. AllowN reports that
//     with ErrExceedsCapacity instead of a retry delay.
//   - Times are converted with time.Time.UnixNano, so they must fall
//     between the years 1678 and 2262.
package tokenbucket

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
	ErrInvalidRate     = errors.New("rate must be at least 1")
	ErrInvalidPer      = errors.New("per must be positive")
	ErrInvalidCapacity = errors.New("capacity must be at least 1")
	ErrInvalidShards   = errors.New("shards must not be negative")

	// ErrInvalidN is returned by AllowN when n is less than 1.
	ErrInvalidN = errors.New("n must be at least 1")
	// ErrExceedsCapacity is returned by AllowN when n is greater than the
	// bucket capacity. Such a request can never be allowed, so no retry
	// delay is meaningful.
	ErrExceedsCapacity = errors.New("n exceeds the capacity, so the request can never be allowed")
)

// ConfigError describes one invalid Config field. It wraps one of the
// ErrInvalid* sentinels, so errors.Is and errors.As both work.
type ConfigError struct {
	Field string
	Value any
	Err   error
}

func (e *ConfigError) Error() string {
	return fmt.Sprintf("tokenbucket: invalid %s %v: %v", e.Field, e.Value, e.Err)
}

func (e *ConfigError) Unwrap() error { return e.Err }

// Config configures a Limiter.
type Config struct {
	// Rate is the number of tokens added every Per. Must be >= 1. For
	// example, Rate 10 with Per time.Second refills 10 tokens a second.
	Rate int
	// Per is the period over which Rate tokens are added. Must be > 0. Any
	// positive duration is accepted, down to one nanosecond.
	Per time.Duration
	// Capacity is the largest number of tokens a bucket holds, and so the
	// largest burst. Must be >= 1.
	Capacity int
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
	if c.Capacity < 1 {
		errs = append(errs, &ConfigError{"Capacity", c.Capacity, ErrInvalidCapacity})
	}
	if c.Shards < 0 {
		errs = append(errs, &ConfigError{"Shards", c.Shards, ErrInvalidShards})
	}
	return errors.Join(errs...)
}

// Result is the outcome of a rate-limit check.
type Result struct {
	// Allowed reports whether the request was admitted.
	Allowed bool
	// Remaining is the number of whole tokens left after this call.
	Remaining int
	// RetryAfter is how long until the request would be admitted, assuming
	// no other traffic for the key. It is zero when Allowed is true.
	RetryAfter time.Duration
}

// Limiter is a token-bucket rate limiter. It is safe for concurrent use.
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
		p: params{
			rate:     int64(cfg.Rate),
			per:      int64(cfg.Per),
			capacity: int64(cfg.Capacity),
		},
		clock: clk,
		keys:  keyed.New[state](keyed.WithShards(cfg.Shards)),
	}, nil
}

// Allow reports whether one token may be taken by key now.
func (l *Limiter) Allow(key string) Result {
	// n = 1 is always valid because Capacity >= 1, so there is no error.
	r, _ := l.AllowN(key, 1)
	return r
}

// AllowN reports whether n tokens may be taken by key now. The tokens are
// taken all together or not at all.
//
// It returns ErrInvalidN if n < 1 and ErrExceedsCapacity if n is greater
// than the capacity; in both cases nothing is consumed and the Result is
// zero.
func (l *Limiter) AllowN(key string, n int) (Result, error) {
	if n < 1 {
		return Result{}, ErrInvalidN
	}
	if int64(n) > l.p.capacity {
		return Result{}, ErrExceedsCapacity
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
		Remaining:  int(d.remaining),
		RetryAfter: d.retryAfter,
	}, nil
}

// Evict removes keys whose bucket has refilled completely. A full bucket is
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
		return s.refill(l.p, now).tokens == l.p.capacity
	})
}
