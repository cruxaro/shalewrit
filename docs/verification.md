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

The [native SQLite comparison](performance.md) includes matched singleton and
16-edit transactions, warmed queries, maintenance pauses, memory and file
sizes. Its standalone benchmark also measures decoded-cache allocation costs.

## Candidate packaging

Run the full suite on the minimum Rust version and the current stable compiler. From a clean checkout, use Python 3.12 or newer with `python3 scripts/package.py native /path/to/new-output` to build a native archive and checksum. The packager takes its Rust source, manuals and examples from the reviewed Git tree. The archive includes dependency notices, a target-specific inventory, compiler identity, lockfile digest and revision. `python3 scripts/package.py source /path/to/another-new-output` assembles a format-compatible offline source kit using the locked Cargo registry inputs. Copying the source checkout alone requires a dependency fetch on a fresh machine.

The expected-sequence tests check every publication boundary against the old or new state and verify a stale retry cannot advance the history again. The model test applies 10,240 operations in 320 batches, periodically reopens the store, and checks the complete visible keyspace against a separate ordered map. The independent checkpoint tests kill backup and restore during staging and after rename. They do not simulate a lost kernel, disk controller or power supply. Hardware durability requires separate validation.
