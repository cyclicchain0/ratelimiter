package harness

import (
	"time"

	"github.com/cyclicchain0/ratelimiter/clock"
	"github.com/cyclicchain0/ratelimiter/fixedwindow"
	"github.com/cyclicchain0/ratelimiter/leakybucket"
	"github.com/cyclicchain0/ratelimiter/slidingcounter"
	"github.com/cyclicchain0/ratelimiter/slidinglog"
	"github.com/cyclicchain0/ratelimiter/tokenbucket"
)

// Subject is the capability the harness needs from a limiter: admit n units
// for key, or not. A request that can never be admitted (n above the
// limit) is simply denied.
type Subject interface {
	Allow(key string, n int) bool
}

// Factory builds a fresh Subject that reads time from clk.
type Factory func(clk clock.Clock) (Subject, error)

// Algorithm names a Factory.
type Algorithm struct {
	Name string
	New  Factory
}

// adapt wraps an AllowN method. Errors mean the request was invalid or can
// never be admitted, and count as a denial.
type adapt func(key string, n int) bool

func (a adapt) Allow(key string, n int) bool { return a(key, n) }

// Oracle is the sliding log: exactly limit units per sliding window.
func Oracle(limit int, window time.Duration) Algorithm {
	return Algorithm{"slidinglog", func(clk clock.Clock) (Subject, error) {
		l, err := slidinglog.New(slidinglog.Config{Limit: limit, Window: window}, clk)
		if err != nil {
			return nil, err
		}
		return adapt(func(k string, n int) bool {
			r, err := l.AllowN(k, n)
			return err == nil && r.Allowed
		}), nil
	}}
}

// Candidates returns every algorithm other than the oracle, configured to
// the same nominal rate: limit units per window. The two buckets take
// limit as both their rate per window and their burst size (capacity or
// depth), which is the natural equivalent configuration.
func Candidates(limit int, window time.Duration) []Algorithm {
	return []Algorithm{
		{"fixedwindow", func(clk clock.Clock) (Subject, error) {
			l, err := fixedwindow.New(fixedwindow.Config{Limit: limit, Window: window}, clk)
			if err != nil {
				return nil, err
			}
			return adapt(func(k string, n int) bool {
				r, err := l.AllowN(k, n)
				return err == nil && r.Allowed
			}), nil
		}},
		{"slidingcounter", func(clk clock.Clock) (Subject, error) {
			l, err := slidingcounter.New(slidingcounter.Config{Limit: limit, Window: window}, clk)
			if err != nil {
				return nil, err
			}
			return adapt(func(k string, n int) bool {
				r, err := l.AllowN(k, n)
				return err == nil && r.Allowed
			}), nil
		}},
		{"tokenbucket", func(clk clock.Clock) (Subject, error) {
			l, err := tokenbucket.New(tokenbucket.Config{Rate: limit, Per: window, Capacity: limit}, clk)
			if err != nil {
				return nil, err
			}
			return adapt(func(k string, n int) bool {
				r, err := l.AllowN(k, n)
				return err == nil && r.Allowed
			}), nil
		}},
		{"leakybucket", func(clk clock.Clock) (Subject, error) {
			l, err := leakybucket.New(leakybucket.Config{Rate: limit, Per: window, Depth: limit}, clk)
			if err != nil {
				return nil, err
			}
			return adapt(func(k string, n int) bool {
				r, err := l.AllowN(k, n)
				return err == nil && r.Allowed
			}), nil
		}},
	}
}
