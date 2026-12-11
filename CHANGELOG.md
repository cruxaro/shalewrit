# Release notes

## 0.2.0 candidate

- Publish up to 1,024 related edits under one format-01 manifest, with an optional expected-sequence check.
- Verify closed stores without opening them for repair. Check all visible checkpoint bytes before truncating a partial tail or retiring files during recovery.
- Create and restore independent, checksummed checkpoints with explicit destination and receipt checks.
- Provide a source kit with pinned dependencies, a native CLI archive and a SQLite comparison harness.

## 0.1.0

- Embedded ordered key-value API, durable or buffered WAL writes, and
  immutable point-in-time snapshots.
- Sorted tables with checksums, Bloom lookups, an indexed block cache and
  full-set compaction.
- CLI for binary and text ingestion, ordered reads, checkpoints, corruption
  inspection and reproducible local benchmarks.
