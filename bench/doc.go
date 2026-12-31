// Package bench holds the cross-algorithm benchmarks. Everything is in
// _test.go files; run them with
//
//	go test -run '^$' -bench . -benchmem ./bench
//
// Unlike the unit tests, these use the real clock. The same scenarios run
// against every algorithm so the numbers are comparable:
//
//   - Allow and Deny measure the two paths through a limiter on one hot key.
//   - Keys spreads traffic over 1K or 100K keys and compares a single lock
//     with sharded locks.
//   - Contended sends all goroutines at one key: the worst case for locking.
//   - MemoryPerKey reports the heap cost of holding 1K, 100K or 1M keys, as
//     the custom metric B/key.
//
// Use -cpu 1,4,16 to see how each scenario scales with parallelism.
package bench
