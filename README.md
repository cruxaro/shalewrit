# Shalewrit

Shalewrit stores ordered byte-string keys in a local directory. Embed the Rust
library for point lookups, range scans and snapshots. Use the CLI to inspect WAL
recovery and sorted runs in the same format the library reads. Use a checked batch to publish related keys together, or verify a closed store before making a portable checkpoint.

The 0.2 candidate reads and writes format 01. Build with Rust 1.89 or newer on macOS or Linux. Source checkouts require one locked dependency fetch. The source kit includes those dependencies for offline installation.

```sh
cargo fetch --locked  # omit when using the vendored source kit
cargo install --path . --locked --offline
shalewrit ./catalog init
shalewrit ./catalog put item:42 hex:00ff
shalewrit ./catalog get item:42
shalewrit ./catalog flush
shalewrit ./catalog scan 'item:' 'item;'
shalewrit ./catalog inspect
```

Quote a range endpoint containing shell punctuation, for example
`shalewrit ./catalog scan 'item:' 'item;'`. The `get` result for the example
above is `00ff`. Scan output is one hexadecimal key and value per line,
separated by a tab. `put-file KEY FILE` reads a binary value. `delete KEY`
records a tombstone, and `compact` rewrites live values into a single sorted run.

## Embedding

Add the checkout as a Cargo path dependency. `cargo doc --offline --no-deps`
generates the complete public API reference.

```rust
use shalewrit::{Database, Options};

fn example(path: &std::path::Path) -> shalewrit::Result<()> {
    let mut db = Database::open(path, Options::default())?;
    db.put(b"item:42", b"reserved")?;
    let before = db.snapshot()?;
    db.delete(b"item:42")?;
    db.compact()?;

    assert_eq!(db.get(b"item:42")?, None);
    assert_eq!(before.get(b"item:42")?.as_deref(), Some(b"reserved".as_slice()));
    Ok(())
}
```

Open one handle per directory. Snapshots are read-only and keep old runs
alive through file descriptors, even after their paths are retired. The live
handle supports eight owned snapshots and eight current runs. Snapshots held
across repeated compaction can retain old disk blocks. Keys are 1–256 bytes,
values are 0–65,536 bytes, and scans return up to 1,024 rows. Read additional
pages with the last key as the next inclusive start and skip its repeated row.
The encoded live keyspace is limited to 256 MiB. Compaction uses additional
disk space for the new run before removing obsolete files.

The default acknowledgment waits for the active WAL's synchronization call.
Buffered writes can use `Database::sync` or the separate `sync` command for
an explicit barrier. The tested recovery model is a killed process with the
filesystem still mounted. Hardware and filesystem behavior determine what
survives power loss. Reopen after an I/O error. A complete frame may have
reached the WAL before an error reached the caller.

- [Storage format and recovery](docs/format.md)
- [Design and literature](docs/design.md)
- [Verification and measurement](docs/verification.md)
- [Security boundaries](SECURITY.md)


## Atomic changes, verification and recovery

Use [guarded batches](docs/batches.md) for related edits. Each batch publishes one ordinary format-01 generation, which existing v0.1 readers can open. Use [read-only verification](docs/integrity.md) before altering a damaged store. The [checkpoint guide](docs/checkpoints.md) explains how to back up a closed store and restore it to a new directory using a separately retained digest. The [storage diagram](docs/architecture.mmd) shows how these operations share the original publication boundary.

For a binary distribution, compare the SHA-256 of the native archive with the release checksum, unpack into a new directory and run the included `shalewrit --version`. For offline source builds, change into the source kit root so Cargo can discover the vendored dependency configuration. Keep a verified checkpoint before changing application versions. A return to v0.1 loses the read-only verifier, checkpoint commands and guarded batch API. The on-disk format stays compatible. Neither CLI authenticates the application's logical database identity.
