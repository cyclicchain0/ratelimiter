// Package harness runs the same traffic through every rate-limiting
// algorithm and compares the results against the sliding log, which is
// exact and therefore serves as the accuracy oracle.
//
// It has four parts:
//   - Trace and the seeded generators build reproducible traffic.
//   - Subject and the adapters give the algorithms, which share no
//     interface, a common shape.
//   - Run replays a Trace through a Subject on a fake clock.
//   - Compare, PeakAdmitted and Evaluate turn the outcomes into numbers.
//
// The harness imports the algorithms; they never import it.
package harness

import (
	"fmt"
	"math/rand"
	"sort"
	"time"
)

// Event is one request: Key asks for N units At after the start of the
// trace.
type Event struct {
	At  time.Duration
	Key string
	N   int
}

// Trace is a sequence of events in non-decreasing order of At.
type Trace []Event

// Validate reports the first malformed event: out of order, negative time,
// or N < 1.
func (t Trace) Validate() error {
	var prev time.Duration
	for i, e := range t {
		switch {
		case e.At < 0:
			return fmt.Errorf("harness: event %d has negative time %v", i, e.At)
		case e.At < prev:
			return fmt.Errorf("harness: event %d at %v is before event %d at %v", i, e.At, i-1, prev)
		case e.N < 1:
			return fmt.Errorf("harness: event %d has N = %d", i, e.N)
		}
		prev = e.At
	}
	return nil
}

// Merge combines traces into one, ordered by time. Events at the same time
// keep the order of the arguments.
func Merge(traces ...Trace) Trace {
	var out Trace
	for _, t := range traces {
		out = append(out, t...)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].At < out[j].At })
	return out
}

// Constant is one request every interval for dur, starting at 0.
func Constant(key string, interval, dur time.Duration) Trace {
	var out Trace
	for at := time.Duration(0); at < dur; at += interval {
		out = append(out, Event{At: at, Key: key, N: 1})
	}
	return out
}

// Poisson is a Poisson arrival process with the given mean gap, for dur.
func Poisson(rng *rand.Rand, key string, meanGap, dur time.Duration) Trace {
	var out Trace
	at := time.Duration(0)
	for {
		at += time.Duration(rng.ExpFloat64() * float64(meanGap))
		if at >= dur {
			return out
		}
		out = append(out, Event{At: at, Key: key, N: 1})
	}
}

// Bursts sends size simultaneous requests every period, for dur, starting at
// 0.
func Bursts(key string, size int, period, dur time.Duration) Trace {
	var out Trace
	for at := time.Duration(0); at < dur; at += period {
		for i := 0; i < size; i++ {
			out = append(out, Event{At: at, Key: key, N: 1})
		}
	}
	return out
}

// BoundaryBursts is the traffic that fixed windows handle worst. Every
// other window boundary, it sends limit requests 1ns before the boundary and
// limit more at it, so a limiter that resets at the boundary admits 2*limit
// within 1ns. window must be > 1ns and divide the epoch alignment used by
// Run, which holds for any window.
func BoundaryBursts(key string, limit int, window time.Duration, pairs int) Trace {
	var out Trace
	for k := 0; k < pairs; k++ {
		edge := time.Duration(2*k+1) * window
		for i := 0; i < limit; i++ {
			out = append(out, Event{At: edge - 1, Key: key, N: 1})
		}
		for i := 0; i < limit; i++ {
			out = append(out, Event{At: edge, Key: key, N: 1})
		}
	}
	return out
}

// ZipfKeys is Poisson arrivals over nKeys keys named k0, k1, ..., with key
// popularity following a Zipf law of exponent s (> 1). A few keys are hot
// and most are cold.
func ZipfKeys(rng *rand.Rand, nKeys int, s float64, meanGap, dur time.Duration) Trace {
	z := rand.NewZipf(rng, s, 1, uint64(nKeys-1))
	var out Trace
	at := time.Duration(0)
	for {
		at += time.Duration(rng.ExpFloat64() * float64(meanGap))
		if at >= dur {
			return out
		}
		out = append(out, Event{At: at, Key: fmt.Sprintf("k%d", z.Uint64()), N: 1})
	}
}

// Weighted returns a copy of t with each N drawn uniformly from 1..maxN.
func Weighted(rng *rand.Rand, t Trace, maxN int) Trace {
	out := make(Trace, len(t))
	for i, e := range t {
		e.N = 1 + rng.Intn(maxN)
		out[i] = e
	}
	return out
}
