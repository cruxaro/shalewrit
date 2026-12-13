# Shalewrit

Shalewrit stores ordered byte-string keys in a local directory. Embed the Rust
library for point lookups, range scans and snapshots. Use the CLI to inspect WAL
recovery and sorted runs in the same format the library reads.

Build with Rust 1.89 or newer on macOS or Linux. The project has no external
Cargo dependencies. Download the [verified v0.1.0 source archive](https://github.com/cruxaro/shalewrit/releases/tag/v0.1.0)
with an account that has repository access and verify it with its SHA-256
manifest before extracting it. Run the installation commands in that directory
or from a source checkout.

```sh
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
