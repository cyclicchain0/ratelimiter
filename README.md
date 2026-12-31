# Rate Limiter

A Go library for building and comparing rate-limiting algorithms.

Each algorithm is a modular, decoupled package. All of them are meant to be
tested and benchmarked against the same traffic and across many parameter
sets, so their behaviour and cost can be compared directly.

- **Module:** `github.com/cyclicchain0/ratelimiter`
- **Go version:** 1.25+
- **Storage:** in-memory only 

## Architecture

Every algorithm is built from the same three layers. The layers are
separate so that each can be tested, replaced or benchmarked on its own.

```
        caller
          |
          v
 +-----------------------------------------------+
 |  Algorithm package (e.g. fixedwindow)         |
 |  public API: Allow, AllowN, ...               |
 |  returns Result{allowed, remaining, retry}    |
 +-----------------------------------------------+
      |                    |
      | 1. read time       | 2. atomic update per key
      v                    v
 +-------------+     +-------------------------------+
 |   clock     |     |  internal/keyed.Map[S]        |
 |  Clock      |     |  Update(key, fn)              |
 |  Real, Fake |     |  single lock or N shards      |
 +-------------+     +-------------------------------+
                                   |
                                   | 3. fn runs under the key's lock
                                   v
                     +-------------------------------+
                     |  decide(state, cfg, now, n)   |
                     |  pure function                |
                     |  -> (decision, newState)      |
                     +-------------------------------+
```

The same flow as a Mermaid diagram, which GitHub renders:

```mermaid
flowchart TD
    Caller --> API["Algorithm API<br/>Allow / AllowN"]
    API -->|"1. Now()"| Clock["clock.Clock<br/>Real or Fake"]
    API -->|"2. Update(key, fn)"| Map["keyed.Map[S]<br/>single lock or sharded"]
    Map -->|"3. fn under key lock"| Decide["decide(state, cfg, now, n)<br/>pure function"]
    Decide -->|"decision, newState"| Map
    Map --> API
    API --> Result["Result: allowed, remaining, retry-after"]
```

### Layers

**Public API.** Each algorithm package has its own API and parameters
(for example `limit` and `window` for a fixed window, `rate` and `capacity`
for a token bucket). There is deliberately no shared `Limiter` interface:
algorithms differ in parameters and natural operations, and a common
interface would distort them. The harness adapts each algorithm to its own
small capability interfaces instead. Calls return a `Result` with whether the
request was allowed, how much quota remains, and a retry-after delay, rather
than a bare bool.

**`clock`.** A `Clock` has one method, `Now()`. `Real` reads the system
clock. `Fake` only moves when told to, via `Advance(d)` (panics on a negative
duration) or `Set(t)` (may go backwards, to simulate clock regressions). There
are no timers: algorithms return a retry-after delay and the caller decides
how to wait.

**`internal/keyed`.** A generic `Map[S]` of per-key state. `Update(key, fn)`
runs `fn(cur, ok) (next, keep)` while holding the lock for that key, so the
check and the update happen as one atomic step. Without this, two concurrent
requests could both see "one token left". Returning `keep=false` removes the
key, which is safe because a fully refilled or expired key is equivalent to a
fresh one. `WithShards(n)` switches from one shared lock to `n` independently
locked shards, so lock strategies can be benchmarked without touching any
algorithm.

**`decide`.** The core logic of each algorithm is a pure function,
`decide(state, cfg, now, n) -> (decision, newState)`. It does no locking and
no I/O, so it can be unit-tested with explicit timestamps and replayed
against identical traffic. Refill and expiry are computed lazily from elapsed
time, so there is no goroutine or timer per key.

### Dependency rules

- `clock` and `internal/keyed` import only the standard library.
- Algorithm packages import only `clock`, `internal/keyed` and the standard
  library.
- Algorithms never import each other, or the harness.
- The harness depends on the algorithms (through adapters), never the reverse.

```
harness ---> algorithms ---> clock
                  |
                  +--------> internal/keyed
```

### Algorithms

Built in this order:

1. **Fixed window.** The baseline. Shows the 2x burst at a window boundary.
2. **Sliding log.** Exact. Serves as the accuracy oracle for the others.
3. **Token bucket.** Allows bursts, with steady refill.
4. **Sliding counter.** Approximate, with O(1) memory per key.
5. **Leaky bucket.** Smooths output.

### Parameter hazards

These are handled explicitly in each algorithm:

- **Precision:** integer math scaled to nanoseconds, not floats.
- **Overflow:** `limit x period_ns` can overflow `int64`.
- **Degenerate values:** `limit=1`, a request larger than capacity (reported
  distinctly, never with a misleading retry delay), and tiny periods.
- **Clock regression:** elapsed time is clamped so it is never negative.
- **Validation:** invalid configuration returns typed errors.
- **Denied requests:** whether a denied request consumes quota is explicit
  per algorithm and tested.

## Running tests

All commands run from the repository root.

```sh
# Run every test
go test ./...

# Run with the race detector (recommended; required for concurrency tests)
go test -race ./...

# Bypass the test cache and run verbosely
go test -race -count=1 -v ./...

# Test one package
go test -race ./clock
go test -race ./internal/keyed

# Run tests whose names match a pattern
go test -race -run TestUpdateIsAtomicPerKey ./internal/keyed
go test -race -run 'TestFake.*' ./clock

# Run a test many times to shake out flaky concurrency bugs
go test -race -count=50 -run Atomic ./internal/keyed

# Coverage summary, and an HTML report
go test -race -coverprofile=coverage.out ./...
go tool cover -func=coverage.out
go tool cover -html=coverage.out
```

Static checks to run alongside the tests:

```sh
gofmt -l .      # lists files that need formatting; no output means clean
go vet ./...
```

Each algorithm package is planned to include:

1. Unit tests on `decide` with explicit timestamps.
2. API tests using `clock.Fake`, asserting exact allow and deny sequences.
3. Concurrency tests with frozen time, where exactly `limit` of N racing
   goroutines succeed. Run these with `-race`.
4. Parameter sweeps over a grid the package owns, including edge cases and
   invalid configs.
5. Clock-regression tests.

## Running benchmarks

Benchmarks use the real clock.

```sh
# Run all benchmarks, skipping unit tests
go test -run '^$' -bench . ./...

# Include allocation counts
go test -run '^$' -bench . -benchmem ./...

# One package, longer run for steadier numbers
go test -run '^$' -bench . -benchtime 2s ./internal/keyed

# Choose CPU counts to see how contention scales
go test -run '^$' -bench . -cpu 1,4,16 ./internal/keyed

# Compare two runs (install benchstat once)
go install golang.org/x/perf/cmd/benchstat@latest
go test -run '^$' -bench . -count=10 ./internal/keyed > old.txt
# ...change something...
go test -run '^$' -bench . -count=10 ./internal/keyed > new.txt
benchstat old.txt new.txt
```

The cross-algorithm suite lives in `bench/`. It runs the same scenarios
against every algorithm:

| Benchmark | What it measures |
|---|---|
| `Allow`, `Deny` | The admit and reject paths on one hot key |
| `Keys` | Parallel traffic over 1K and 100K keys, with 1, 16 and 256 lock shards |
| `Contended` | Every goroutine on one key, the worst case for locking |
| `MemoryPerKey` | Heap held per key at 1K, 100K and 1M keys, reported as `B/key` |

```sh
# The whole suite, with allocations
go test -run '^$' -bench . -benchmem ./bench

# One scenario across 1, 4 and 16 CPUs
go test -run '^$' -bench Keys -cpu 1,4,16 ./bench

# Memory per key (one iteration is enough; it is a heap measurement)
go test -run '^$' -bench MemoryPerKey -benchtime 1x ./bench
```

`MemoryPerKey` excludes the key strings themselves, so it is the limiter's
own cost per key: map entry, state and shard overhead.
