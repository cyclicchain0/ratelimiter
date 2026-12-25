package clock

import (
	"sync"
	"time"
)

// Fake is a manually controlled Clock for tests. Time stands still until
// Advance or Set is called. It is safe for concurrent use.
type Fake struct {
	mu  sync.Mutex
	now time.Time
}

// NewFake returns a Fake clock reading start.
func NewFake(start time.Time) *Fake {
	return &Fake{now: start}
}

// Now returns the fake clock's current time.
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Advance moves the clock forward by d. It panics if d is negative, since
// that is almost certainly a test bug; use Set to move time backwards
// deliberately.
func (f *Fake) Advance(d time.Duration) {
	if d < 0 {
		panic("clock: Fake.Advance called with negative duration; use Set to move time backwards")
	}
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
}

// Set moves the clock to t. t may be earlier than the current time, which
// lets tests simulate clock regressions (e.g. NTP adjustments).
func (f *Fake) Set(t time.Time) {
	f.mu.Lock()
	f.now = t
	f.mu.Unlock()
}
