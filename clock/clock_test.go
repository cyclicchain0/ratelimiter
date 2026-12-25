package clock_test

import (
	"sync"
	"testing"
	"time"

	"github.com/cyclicchain0/ratelimiter/clock"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestRealTracksSystemTime(t *testing.T) {
	before := time.Now()
	got := clock.Real{}.Now()
	after := time.Now()
	if got.Before(before) || got.After(after) {
		t.Fatalf("Real.Now() = %v, want between %v and %v", got, before, after)
	}
}

func TestFakeStartsAtGivenTime(t *testing.T) {
	f := clock.NewFake(epoch)
	if got := f.Now(); !got.Equal(epoch) {
		t.Fatalf("Now() = %v, want %v", got, epoch)
	}
}

func TestFakeStandsStill(t *testing.T) {
	f := clock.NewFake(epoch)
	a := f.Now()
	time.Sleep(5 * time.Millisecond)
	if b := f.Now(); !b.Equal(a) {
		t.Fatalf("Fake moved on its own: %v -> %v", a, b)
	}
}

func TestFakeAdvance(t *testing.T) {
	tests := []struct {
		name string
		d    time.Duration
	}{
		{"zero", 0},
		{"nanosecond", time.Nanosecond},
		{"second", time.Second},
		{"one hour", time.Hour},
		{"one year", 365 * 24 * time.Hour},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := clock.NewFake(epoch)
			f.Advance(tc.d)
			if got, want := f.Now(), epoch.Add(tc.d); !got.Equal(want) {
				t.Fatalf("Now() = %v, want %v", got, want)
			}
		})
	}
}

func TestFakeAdvanceAccumulates(t *testing.T) {
	f := clock.NewFake(epoch)
	f.Advance(time.Second)
	f.Advance(2 * time.Second)
	if got, want := f.Now(), epoch.Add(3*time.Second); !got.Equal(want) {
		t.Fatalf("Now() = %v, want %v", got, want)
	}
}

func TestFakeAdvanceNegativePanics(t *testing.T) {
	f := clock.NewFake(epoch)
	defer func() {
		if recover() == nil {
			t.Fatal("Advance(-1) did not panic")
		}
		if !f.Now().Equal(epoch) {
			t.Fatal("clock changed despite panic")
		}
	}()
	f.Advance(-time.Nanosecond)
}

func TestFakeSetForwardAndBackward(t *testing.T) {
	f := clock.NewFake(epoch)

	later := epoch.Add(time.Hour)
	f.Set(later)
	if got := f.Now(); !got.Equal(later) {
		t.Fatalf("after forward Set, Now() = %v, want %v", got, later)
	}

	earlier := epoch.Add(-time.Hour)
	f.Set(earlier)
	if got := f.Now(); !got.Equal(earlier) {
		t.Fatalf("after backward Set, Now() = %v, want %v", got, earlier)
	}
}

// Run with -race: concurrent readers and writers must not race, and the
// final time must equal the sum of all advances.
func TestFakeConcurrentUse(t *testing.T) {
	const (
		goroutines = 16
		advances   = 1000
		step       = time.Millisecond
	)
	f := clock.NewFake(epoch)

	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < advances; j++ {
				f.Advance(step)
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < advances; j++ {
				_ = f.Now()
			}
		}()
	}
	wg.Wait()

	want := epoch.Add(goroutines * advances * step)
	if got := f.Now(); !got.Equal(want) {
		t.Fatalf("Now() = %v, want %v", got, want)
	}
}
