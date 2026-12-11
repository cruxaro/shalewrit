# Verifying a closed database

Run `shalewrit <database> verify` after closing the writer. Library callers can use `shalewrit::verify_directory(path)`. Both acquire a shared lock on the existing `SHALELOCK`. A live writer returns `Error::Busy`. Multiple readers can verify the same directory. Verification requires an existing database and leaves file contents and directory entries unchanged.

The first generation requires an empty checkpoint. Later generations must list consecutive run IDs starting at the active generation, as produced by flush and compaction. The verifier reads the manifest, checks the physical structure of every referenced sorted table, and merges all rows in newest-first order. It compares the visible checkpoint's encoded row size with the manifest counter. It then accounts for overwrites, deletions and new keys from the active WAL. Each complete WAL frame must pass its checksum and carry the next sequence after the checkpoint.

| Field in `Verification` | Meaning |
| --- | --- |
| `generation` | Active manifest and WAL generation |
| `checkpoint` | Last mutation sequence recorded in the manifest |
| `sequence` | Last complete WAL sequence, or the checkpoint on an empty WAL |
| `live_bytes` | Sum of seven encoding bytes plus key and value lengths per visible row, including empty values |
| `valid_wal_bytes` | Active WAL header plus all complete valid frames |
| `incomplete_tail_bytes` | Bytes following the valid prefix of the active WAL |

A positive `incomplete_tail_bytes` reports an unfinished final frame. The verifier preserves its bytes. A complete frame with an invalid checksum or sequence fails verification. A complete, invalid length header also fails.

Writable open usually checks table headers and indexes and reads data blocks on demand. When it finds a partial WAL frame or managed files awaiting retirement, it first verifies all active table blocks, the checkpoint total and the replayed state. It then truncates and syncs an incomplete tail and retires obsolete files. Files more than one generation ahead of the manifest, or a next-generation WAL longer than its initial header, contradict the publication order and stop recovery before any truncation or retirement.

Checksums and sequence checks detect structural and accounting errors within the selected history. An internally consistent earlier copy can pass verification. Compare a checkpoint against its separately retained SHA-256 digest when the identity of a particular backup matters.
