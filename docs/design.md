# Storage design

Application developers who need local ordered key-value persistence can embed
the Rust library. Operators can inspect a copy of the database with the same
checks that recovery uses. Logmantle addresses replicated event logs, whereas
this store indexes arbitrary mutable keys and supports point-in-time reads.

The LSM design batches updates in a sorted memory component, records each
operation in a write-ahead log, and writes immutable sorted runs.
[O'Neil et al.](https://www.cs.umb.edu/~poneil/lsmtree.pdf)

LevelDB and RocksDB use version metadata to describe the live files. Shalewrit
publishes a complete small manifest with one rename and removes obsolete
generations after the publication barrier. Its initial compactor replaces the
entire visible set. This simplifies tombstone reclamation and trades bounded
read amplification for rewriting cold data on compaction.
[LevelDB implementation notes](https://raw.githubusercontent.com/google/leveldb/main/doc/impl.md),
[RocksDB manifest](https://github.com/meta/rocksdb/wiki/MANIFEST)

The latest in-memory value precedes disk runs from newest to oldest. Compaction
uses the same priority while merging sorted streams and can clear tombstones
because all older runs participate. Snapshots own a frozen copy of the
memtable and share immutable runs through open file handles, so publication and
compaction cannot change their view. A sorted range merge keeps one block per
run and emits each visible key once. Point lookups use the Bloom filter and
binary-search the run's indexed fences. A per-open bounded block cache shares
decoded blocks across the live database and its snapshots.

A process crash can leave a partial final WAL frame or files from a pending
generation. Recovery accepts the previous complete frames, validates the
manifest's referenced files, truncates only incomplete final frames and
retires recognizable obsolete files. A complete bad frame reports corruption.
An error after a write may leave its outcome uncertain. Close and recover before
retrying. Verify the guarantees by comparing randomized operations to an
independent ordered map and by killing child writers at publication boundaries.

Rust's advisory file lock serializes cooperating opens. Use a dedicated,
trusted local directory on macOS or Linux. The process-crash model keeps the
OS and filesystem mounted; strict writes also issue synchronization calls.
Physical power-loss durability depends on platform, filesystem and hardware.
The publication ordering includes directory synchronization.
[Rust file lock](https://doc.rust-lang.org/stable/std/fs/struct.File.html#method.try_lock),
[Linux fsync](https://man7.org/linux/man-pages/man2/fsync.2.html)
