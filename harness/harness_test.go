package harness

import (
	"bytes"
	"errors"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cyclicchain0/ratelimiter/clock"
)

const (
	limit = 10
	win   = time.Second
)

func TestTraceValidate(t *testing.T) {
	ok := Trace{{0, "a", 1}, {0, "b", 2}, {time.Second, "a", 1}}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid trace: %v", err)
	}
	for name, bad := range map[string]Trace{
		"negative time": {{-1, "a", 1}},
		"out of order":  {{2, "a", 1}, {1, "a", 1}},
		"zero n":        {{0, "a", 0}},
	} {
		if bad.Validate() == nil {
			t.Errorf("%s: want error", name)
		}
		if _, err := Run(bad, Oracle(limit, win).New); err == nil {
			t.Errorf("%s: Run should reject it", name)
		}
	}
}

func TestGenerators(t *testing.T) {
	c := Constant("a", 100*time.Millisecond, time.Second)
	if len(c) != 10 || c[9].At != 900*time.Millisecond {
		t.Fatalf("Constant: %d events, last %v", len(c), c[len(c)-1].At)
	}
	b := Bursts("a", 3, time.Second, 2*time.Second)
	if len(b) != 6 || b[2].At != 0 || b[3].At != time.Second {
		t.Fatalf("Bursts: %+v", b)
	}
	bb := BoundaryBursts("a", 4, time.Second, 2)
	if len(bb) != 16 || bb[0].At != time.Second-1 || bb[4].At != time.Second || bb[8].At != 3*time.Second-1 {
		t.Fatalf("BoundaryBursts: %+v", bb)
	}
	m := Merge(Constant("a", time.Second, 3*time.Second), Constant("b", time.Second, 3*time.Second))
	if err := m.Validate(); err != nil || len(m) != 6 || m[0].Key != "a" || m[1].Key != "b" {
		t.Fatalf("Merge: %v %+v", err, m)
	}
	for name, tr := range map[string]Trace{
		"poisson": Poisson(rand.New(rand.NewSource(1)), "a", time.Millisecond, time.Second),
		"zipf":    ZipfKeys(rand.New(rand.NewSource(1)), 50, 1.2, time.Millisecond, time.Second),
	} {
		if err := tr.Validate(); err != nil || len(tr) < 500 {
			t.Errorf("%s: %v, %d events", name, err, len(tr))
		}
	}
	w := Weighted(rand.New(rand.NewSource(1)), c, 5)
	if len(w) != len(c) || c[0].N != 1 {
		t.Fatal("Weighted must copy, not modify")
	}
	seen := map[int]bool{}
	for _, e := range w {
		if e.N < 1 || e.N > 5 {
			t.Fatalf("weight %d out of range", e.N)
		}
		seen[e.N] = true
	}
	if len(seen) < 2 {
		t.Fatal("Weighted produced no variety")
	}
}

func TestSeededGeneratorsAreReproducible(t *testing.T) {
	gen := func(seed int64) Trace {
		rng := rand.New(rand.NewSource(seed))
		return Weighted(rng, ZipfKeys(rng, 20, 1.3, time.Millisecond, time.Second), 4)
	}
	if !reflect.DeepEqual(gen(7), gen(7)) {
		t.Fatal("same seed gave different traces")
	}
	if reflect.DeepEqual(gen(7), gen(8)) {
		t.Fatal("different seeds gave the same trace")
	}
}

func TestZipfIsSkewed(t *testing.T) {
	tr := ZipfKeys(rand.New(rand.NewSource(3)), 100, 1.2, time.Millisecond, 10*time.Second)
	counts := map[string]int{}
	for _, e := range tr {
		counts[e.Key]++
	}
	if counts["k0"] < 10*counts["k50"] {
		t.Fatalf("k0=%d k50=%d: not skewed", counts["k0"], counts["k50"])
	}
}

func TestRunIsDeterministic(t *testing.T) {
	tr := Poisson(rand.New(rand.NewSource(5)), "a", 50*time.Millisecond, 30*time.Second)
	for _, a := range append(Candidates(limit, win), Oracle(limit, win)) {
		x, err := Run(tr, a.New)
		if err != nil {
			t.Fatal(err)
		}
		y, _ := Run(tr, a.New)
		if !reflect.DeepEqual(x, y) {
			t.Errorf("%s: two runs differ", a.Name)
		}
	}
}

func TestRunPropagatesFactoryErrors(t *testing.T) {
	boom := errors.New("boom")
	if _, err := Run(nil, func(clock.Clock) (Subject, error) { return nil, boom }); !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
	// Invalid config surfaces from every adapter and from Evaluate.
	for _, a := range append(Candidates(0, win), Oracle(0, win)) {
		if _, err := Run(nil, a.New); err == nil {
			t.Errorf("%s: want a config error", a.Name)
		}
	}
	if _, err := Evaluate(nil, 0, win); err == nil {
		t.Error("Evaluate with limit 0: want error")
	}
	if _, err := Evaluate(Trace{{0, "a", 0}}, limit, win); err == nil {
		t.Error("Evaluate with bad trace: want error")
	}
}

func TestOversizedRequestIsDenied(t *testing.T) {
	tr := Trace{{0, "a", limit + 1}, {0, "a", 1}}
	for _, a := range append(Candidates(limit, win), Oracle(limit, win)) {
		got, err := Run(tr, a.New)
		if err != nil || got[0] || !got[1] {
			t.Errorf("%s: %v %v", a.Name, got, err)
		}
	}
}

func TestCompareCountsEachKindOfDisagreement(t *testing.T) {
	tr := Trace{{0, "a", 1}, {0, "a", 2}, {0, "a", 3}, {0, "a", 4}}
	oracle := Outcome{true, true, false, false}
	got := Outcome{true, false, true, false}
	d := Compare(tr, oracle, got)
	want := Deviation{Requests: 4, FalseAllows: 1, FalseDenies: 1,
		OracleUnits: 3, Units: 4, FalseAllowUnits: 3, FalseDenyUnits: 2}
	if d != want {
		t.Fatalf("got %+v, want %+v", d, want)
	}
	if d.Agreement() != 0.5 {
		t.Fatalf("agreement %v", d.Agreement())
	}
	if (Deviation{}).Agreement() != 1 {
		t.Fatal("empty trace agrees")
	}
}

func TestPeakAdmitted(t *testing.T) {
	tr := Trace{
		{0, "a", 3}, {500 * time.Millisecond, "a", 4}, {time.Second, "a", 5}, // [0.5s,1.5s) has 4+5
		{0, "b", 2}, {0, "b", 2},
		{2 * time.Second, "a", 100}, // denied: ignored
	}
	tr = Merge(tr)
	got := make(Outcome, len(tr))
	for i, e := range tr {
		got[i] = e.N != 100
	}
	// The window is (end-1s, end]: the event at 0 has expired at 1s, so the
	// peak for "a" is 4+5 = 9, and for "b" 2+2 = 4.
	if p := PeakAdmitted(tr, got, time.Second); p != 9 {
		t.Fatalf("peak %d, want 9", p)
	}
	// With a window of 2s, 0 and 1s are within reach: 3+4+5.
	if p := PeakAdmitted(tr, got, 2*time.Second); p != 12 {
		t.Fatalf("peak %d, want 12", p)
	}
	if p := PeakAdmitted(nil, nil, time.Second); p != 0 {
		t.Fatalf("empty: %d", p)
	}
}

// TestOracleNeverExceedsLimit is the oracle's defining property, checked on
// varied traffic: no key ever gets more than limit units in any window.
func TestOracleNeverExceedsLimit(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		rng := rand.New(rand.NewSource(seed))
		tr := Merge(
			Weighted(rng, Poisson(rng, "a", 30*time.Millisecond, 20*time.Second), 3),
			Bursts("b", 25, 700*time.Millisecond, 20*time.Second),
			ZipfKeys(rng, 30, 1.3, 5*time.Millisecond, 20*time.Second),
		)
		got, err := Run(tr, Oracle(limit, win).New)
		if err != nil {
			t.Fatal(err)
		}
		if p := PeakAdmitted(tr, got, win); p > limit {
			t.Fatalf("seed %d: oracle admitted %d in one window, limit %d", seed, p, limit)
		}
	}
}

// TestBucketsAgree: a token bucket and a leaky bucket with the same rate
// and capacity admit exactly the same requests. This ties two independently
// written packages to one another.
func TestBucketsAgree(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		rng := rand.New(rand.NewSource(seed))
		tr := Merge(
			Weighted(rng, Poisson(rng, "a", 40*time.Millisecond, 30*time.Second), 4),
			ZipfKeys(rng, 30, 1.3, 8*time.Millisecond, 30*time.Second),
		)
		c := Candidates(limit, win)
		tb, _ := Run(tr, find(t, c, "tokenbucket").New)
		lb, _ := Run(tr, find(t, c, "leakybucket").New)
		if !reflect.DeepEqual(tb, lb) {
			t.Fatalf("seed %d: token bucket and leaky bucket disagree", seed)
		}
	}
}

func find(t *testing.T, as []Algorithm, name string) Algorithm {
	t.Helper()
	for _, a := range as {
		if a.Name == name {
			return a
		}
	}
	t.Fatalf("no algorithm %q", name)
	return Algorithm{}
}

// TestBoundaryBurst pins the known weakness of each algorithm on the
// traffic designed to expose it.
func TestBoundaryBurst(t *testing.T) {
	tr := BoundaryBursts("a", limit, win, 5)
	reports, err := Evaluate(tr, limit, win)
	if err != nil {
		t.Fatal(err)
	}
	by := map[string]Report{}
	for _, r := range reports {
		by[r.Name] = r
	}
	if r := by["slidinglog"]; r.Peak != limit || r.FalseAllows+r.FalseDenies != 0 {
		t.Errorf("oracle: %+v", r)
	}
	// Fixed windows admit twice the limit 1ns apart, every time.
	if r := by["fixedwindow"]; r.Peak != 2*limit || r.FalseAllows != 5*limit || r.FalseDenies != 0 {
		t.Errorf("fixedwindow: %+v", r)
	}
	// The others do not.
	for _, n := range []string{"slidingcounter", "tokenbucket", "leakybucket"} {
		if r := by[n]; r.Peak != limit || r.FalseAllows != 0 {
			t.Errorf("%s: %+v", n, r)
		}
	}
}

// TestSteadyUnderLimitAgreesEverywhere: traffic comfortably below the limit
// is admitted in full by every algorithm.
func TestSteadyUnderLimitAgreesEverywhere(t *testing.T) {
	tr := Constant("a", 200*time.Millisecond, 30*time.Second) // 5/s vs 10/s
	reports, err := Evaluate(tr, limit, win)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range reports {
		if r.Agreement() != 1 || r.Units != len(tr) {
			t.Errorf("%s: %+v", r.Name, r)
		}
	}
}

// TestSaturatedLoadThroughput: under heavy sustained load the exact
// algorithms admit the limit per window in the long run. The sliding counter
// under-admits by about 10%: the previous window's full count keeps weighing
// on the estimate, so each window admits fewer than the limit. This is the
// price of its O(1) memory, and the harness is what makes it visible.
func TestSaturatedLoadThroughput(t *testing.T) {
	tr := Constant("a", 10*time.Millisecond, 100*time.Second) // 100/s vs 10/s
	reports, err := Evaluate(tr, limit, win)
	if err != nil {
		t.Fatal(err)
	}
	want := 100 * limit
	for _, r := range reports {
		lo, hi := want-limit, want+2*limit
		if r.Name == "slidingcounter" {
			lo = want * 85 / 100
		}
		if r.Units < lo || r.Units > hi {
			t.Errorf("%s admitted %d, want within [%d, %d]", r.Name, r.Units, lo, hi)
		}
	}
}

// TestApproximationsStayWithinTheirBounds on random traffic: no algorithm
// admits more in one window than its design allows.
func TestApproximationsStayWithinTheirBounds(t *testing.T) {
	for seed := int64(0); seed < 10; seed++ {
		rng := rand.New(rand.NewSource(seed))
		tr := Merge(
			Poisson(rng, "a", 40*time.Millisecond, 60*time.Second),
			Bursts("b", 30, 1300*time.Millisecond, 60*time.Second),
		)
		reports, err := Evaluate(tr, limit, win)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range reports {
			// Fixed window, and the buckets (full burst plus a window's
			// refill), can reach at most twice the limit.
			if r.Peak > 2*limit {
				t.Errorf("seed %d %s: peak %d > %d", seed, r.Name, r.Peak, 2*limit)
			}
			if r.Name == "slidinglog" && r.Peak > limit {
				t.Errorf("seed %d: oracle peak %d", seed, r.Peak)
			}
		}
	}
}

func TestFormat(t *testing.T) {
	reports, err := Evaluate(BoundaryBursts("a", limit, win, 2), limit, win)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := Format(&buf, reports, limit); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, name := range []string{"slidinglog", "fixedwindow", "slidingcounter", "tokenbucket", "leakybucket", "agree"} {
		if !strings.Contains(out, name) {
			t.Errorf("missing %q in:\n%s", name, out)
		}
	}
	if lines := strings.Count(out, "\n"); lines != 6 {
		t.Errorf("%d lines, want 6", lines)
	}
}
