// Package slidinglog implements an exact sliding-window rate limiter. It
// remembers when each admitted request happened, and admits a new one only
// if the units admitted in the preceding window, plus the new request, stay
// within the limit.
//
// Unlike a fixed window it has no boundary burst: in any span of one window
// length, at most Limit units are admitted. That exactness makes it the
// accuracy oracle the other algorithms are compared against. The price is
// memory: each key stores one entry per distinct admission timestamp still
// inside the window, up to Limit entries, so cost grows with the limit and
// with traffic rather than being constant per key.
//
// Behaviour worth knowing:
//   - A request at time t counts the units admitted in (t-window, t]; an
//     entry stops counting exactly Window after it was admitted.
//   - A denied request does not consume quota, including a partial AllowN.
//   - RetryAfter is exact: the shortest delay after which the same request
//     would succeed if no other traffic arrived for the key.
//   - If the clock moves backwards, the limiter behaves as if time had stood
//     still; it never grants quota because of a regression.
//   - A request larger than Limit can never succeed. AllowN reports that
//     with ErrExceedsLimit instead of a retry delay.
//   - Times are converted with time.Time.UnixNano, so they must fall
//     between the years 1678 and 2262.
package slidinglog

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
	ErrInvalidLimit  = errors.New("limit must be at least 1")
	ErrInvalidWindow = errors.New("window must be positive")
	ErrInvalidShards = errors.New("shards must not be negative")

	// ErrInvalidN is returned by AllowN when n is less than 1.
	ErrInvalidN = errors.New("n must be at least 1")
	// ErrExceedsLimit is returned by AllowN when n is greater than the
	// limit. Such a request can never be allowed, so no retry delay is
	// meaningful.
	ErrExceedsLimit = errors.New("n exceeds the limit, so the request can never be allowed")
)

// ConfigError describes one invalid Config field. It wraps one of the
// ErrInvalid* sentinels, so errors.Is and errors.As both work.
type ConfigError struct {
	Field string
	Value any
	Err   error
}

func (e *ConfigError) Error() string {
	return fmt.Sprintf("slidinglog: invalid %s %v: %v", e.Field, e.Value, e.Err)
}

func (e *ConfigError) Unwrap() error { return e.Err }

// Config configures a Limiter.
type Config struct {
	// Limit is the number of units allowed per key in any span of one
	// Window. Must be >= 1.
	Limit int
	// Window is the window length. Must be > 0. Any positive duration is
	// accepted, down to one nanosecond.
	Window time.Duration
	// Shards is the number of lock shards for per-key state. 0 or 1 uses a
	// single lock shared by all keys. Must not be negative.
	Shards int
}

// Validate reports every invalid field, joined into one error. Each element
// is a *ConfigError.
func (c Config) Validate() error {
	var errs []error
	if c.Limit < 1 {
		errs = append(errs, &ConfigError{"Limit", c.Limit, ErrInvalidLimit})
	}
	if c.Window <= 0 {
		errs = append(errs, &ConfigError{"Window", c.Window, ErrInvalidWindow})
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
	// Remaining is the quota left in the current window after this call.
	Remaining int
	// RetryAfter is how long until the request would be admitted, assuming
	// no other traffic for the key. It is zero when Allowed is true.
	RetryAfter time.Duration
}

// Limiter is a sliding-log rate limiter. It is safe for concurrent use.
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
		p:     params{limit: int64(cfg.Limit), window: int64(cfg.Window)},
		clock: clk,
		keys:  keyed.New[state](keyed.WithShards(cfg.Shards)),
	}, nil
}

// Allow reports whether one unit may be used by key now.
func (l *Limiter) Allow(key string) Result {
	// n = 1 is always valid because Limit >= 1, so there is no error.
	r, _ := l.AllowN(key, 1)
	return r
}

// AllowN reports whether n units may be used by key now. The units are
// consumed all together or not at all.
//
// It returns ErrInvalidN if n < 1 and ErrExceedsLimit if n is greater than
// the limit; in both cases nothing is consumed and the Result is zero.
func (l *Limiter) AllowN(key string, n int) (Result, error) {
	if n < 1 {
		return Result{}, ErrInvalidN
	}
	if int64(n) > l.p.limit {
		return Result{}, ErrExceedsLimit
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

// Evict removes keys whose entries have all expired, freeing their memory.
// An expired key behaves like a fresh one, so as long as the clock does not
// move backwards afterwards, eviction never changes a decision. Keys are
// kept if the clock currently reads earlier than the key's latest
// observation, since a regressing clock is clamped to it.
func (l *Limiter) Evict() {
	now := l.clock.Now().UnixNano()
	l.keys.DeleteFunc(func(_ string, s state) bool {
		if now < s.last {
			return false
		}
		if s.head >= len(s.entries) {
			return true
		}
		return now-s.entries[len(s.entries)-1].ts >= l.p.window
	})
}
