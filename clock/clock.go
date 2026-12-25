// Package clock provides a minimal time source abstraction so that
// time-dependent code can be tested deterministically.
//
// Production code uses Real. Tests use Fake, which only moves when told to.
package clock

import "time"

// Clock is a source of the current time.
type Clock interface {
	Now() time.Time
}

// Real is a Clock backed by the system clock. The zero value is ready to use.
type Real struct{}

// Now returns the current system time.
func (Real) Now() time.Time { return time.Now() }

// Compile-time interface checks.
var (
	_ Clock = Real{}
	_ Clock = (*Fake)(nil)
)
