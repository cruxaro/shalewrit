# Verification

```sh
cargo test --offline --locked -j 1 -- --test-threads=1
cargo fmt --check
cargo doc --offline --no-deps
```

Tests compare 900 deterministic mixed operations with a separately maintained
ordered map, including interval queries, snapshots and reopen. A subprocess
test kills writers at ten boundaries from WAL append through old-file
retirement. Damaged fixtures cover every byte truncation of one final frame,
complete-frame corruption, table-block corruption and retention of recovery
evidence. Other tests exercise lock exclusion, link rejection, snapshot
limits and multi-block cache behavior.

## Measurement

Compile optimized code once and then use a fresh directory for each sample.

```sh
cargo build --release --offline --locked
bench_dir="$(mktemp -d)"
target/release/shalewrit "$bench_dir/buffered" bench 2048 --buffered
target/release/shalewrit "$bench_dir/sync" bench 2048
```

Use `/usr/bin/time -l` on macOS or `/usr/bin/time -v` on Linux to record peak
process memory. Record machine, OS, compiler, build profile and repeated
samples before comparing results. The workload inserts monotonic eight-byte
keys with 256-byte values into a new store, compacts, reopens and verifies
point reads in reverse key order. There is no warmup. Percentiles describe
individual operations in a single process. Fast timings include clock
overhead and the workload can benefit from the OS page cache.
