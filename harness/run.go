package harness

import (
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/cyclicchain0/ratelimiter/clock"
)

// Start is the instant trace time 0 maps to: the Unix epoch, which is
// aligned to every window length, so window boundaries fall at multiples of
// the window from the start of the trace.
var Start = time.Unix(0, 0)

// Outcome is the decision for each event of a trace, in order.
type Outcome []bool

// Run replays t through a new Subject from f on a fake clock and returns the
// decision for every event.
func Run(t Trace, f Factory) (Outcome, error) {
	if err := t.Validate(); err != nil {
		return nil, err
	}
	fake := clock.NewFake(Start)
	s, err := f(fake)
	if err != nil {
		return nil, err
	}
	out := make(Outcome, len(t))
	for i, e := range t {
		fake.Set(Start.Add(e.At))
		out[i] = s.Allow(e.Key, e.N)
	}
	return out, nil
}

// Deviation measures how one outcome differs from the oracle's on the same
// trace. A false allow admits what the oracle denied (the limit is
// exceeded); a false deny rejects what the oracle admitted (capacity is
// wasted).
type Deviation struct {
	Requests    int
	FalseAllows int
	FalseDenies int

	OracleUnits     int // units the oracle admitted
	Units           int // units this outcome admitted
	FalseAllowUnits int
	FalseDenyUnits  int
}

// Compare measures got against oracle for trace t.
func Compare(t Trace, oracle, got Outcome) Deviation {
	var d Deviation
	d.Requests = len(t)
	for i, e := range t {
		if oracle[i] {
			d.OracleUnits += e.N
		}
		if got[i] {
			d.Units += e.N
		}
		switch {
		case got[i] && !oracle[i]:
			d.FalseAllows++
			d.FalseAllowUnits += e.N
		case !got[i] && oracle[i]:
			d.FalseDenies++
			d.FalseDenyUnits += e.N
		}
	}
	return d
}

// Agreement is the fraction of requests decided the same as the oracle.
func (d Deviation) Agreement() float64 {
	if d.Requests == 0 {
		return 1
	}
	return float64(d.Requests-d.FalseAllows-d.FalseDenies) / float64(d.Requests)
}

// PeakAdmitted is the most units admitted for any single key within any
// sliding window of the given length: the largest burst a downstream
// service would actually see. A window covers events at times t with
// start < t <= end, matching the sliding log's expiry rule.
func PeakAdmitted(t Trace, got Outcome, window time.Duration) int {
	byKey := map[string][]Event{}
	for i, e := range t {
		if got[i] {
			byKey[e.Key] = append(byKey[e.Key], e)
		}
	}
	peak := 0
	for _, evs := range byKey {
		sum, j := 0, 0
		for _, e := range evs {
			sum += e.N
			for e.At-evs[j].At >= window {
				sum -= evs[j].N
				j++
			}
			if sum > peak {
				peak = sum
			}
		}
	}
	return peak
}

// Report is one algorithm's result on a trace.
type Report struct {
	Name string
	Deviation
	Peak int // PeakAdmitted over one window
}

// Evaluate runs t through the oracle and every candidate, all configured to
// limit units per window. The first report is the oracle's (zero
// deviation); the rest follow in Candidates order.
func Evaluate(t Trace, limit int, window time.Duration) ([]Report, error) {
	oracle := Oracle(limit, window)
	want, err := Run(t, oracle.New)
	if err != nil {
		return nil, err
	}
	reports := []Report{{
		Name:      oracle.Name,
		Deviation: Compare(t, want, want),
		Peak:      PeakAdmitted(t, want, window),
	}}
	for _, a := range Candidates(limit, window) {
		got, err := Run(t, a.New)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", a.Name, err)
		}
		reports = append(reports, Report{
			Name:      a.Name,
			Deviation: Compare(t, want, got),
			Peak:      PeakAdmitted(t, got, window),
		})
	}
	return reports, nil
}

// Format writes reports as an aligned table.
func Format(w io.Writer, reports []Report, limit int) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "algorithm\tagree\tfalse allow\tfalse deny\tadmitted\tpeak/window (limit %d)\n", limit)
	for _, r := range reports {
		fmt.Fprintf(tw, "%s\t%.2f%%\t%d\t%d\t%d\t%d\n",
			r.Name, 100*r.Agreement(), r.FalseAllows, r.FalseDenies, r.Units, r.Peak)
	}
	return tw.Flush()
}
