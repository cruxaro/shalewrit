//! Embedded ordered byte strings with write-ahead recovery and immutable snapshots.
//!
//! An open database owns the local directory's exclusive advisory lock.
//! Applications serialize mutations through the database and can share read-only
//! snapshots. See the repository's format and durability documentation.

#![forbid(unsafe_code)]

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
compile_error!("Shalewrit supports macOS and Linux");

mod batch;
pub use batch::{BatchReceipt, MAX_BATCH_BYTES, MAX_BATCH_OPS, Mutation};

mod checkpoint;
mod format;
mod store;
mod table;
mod verify;

pub use verify::{Verification, verify_directory};

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub use checkpoint::{
    CheckpointInfo, create_checkpoint, restore_checkpoint, restore_checkpoint_verified,
};

use format::Row;
use store::{Kind, Manifest, Wal};
use table::{Cache, Table};

/// Maximum key length in bytes. An empty key is reserved for unbounded scan starts.
pub const MAX_KEY: usize = 256;
/// Maximum value length in bytes.
pub const MAX_VALUE: usize = 65_536;
/// Maximum number of visible entries in one scan.
pub const MAX_SCAN: usize = 1024;
/// Maximum encoded byte size of all currently live records together.
pub const MAX_LIVE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_TABLES: usize = 8;
const MAX_FLUSH_BYTES: usize = 16 * 1024 * 1024;
const MAX_SNAPSHOTS: usize = 8;

type Mem = BTreeMap<Vec<u8>, Option<Vec<u8>>>;
type Rows<'a> = Box<dyn Iterator<Item = Result<Row>> + 'a>;
/// A live binary key and its associated value.
pub type Pair = (Vec<u8>, Vec<u8>);
/// A Shalewrit operation result.
pub type Result<T> = std::result::Result<T, Error>;

/// Failure categories surfaced by the storage engine.
#[derive(Debug)]
pub enum Error {
    /// A filesystem operation failed.
    Io(io::Error),
    /// A stored structure failed an integrity check.
    Corrupt(&'static str),
    /// An argument or location violates the API contract.
    Invalid(&'static str),
    /// A configured or format limit was reached.
    Limit(&'static str),
    /// A guarded batch expected another mutation sequence. No batch was written.
    Conflict {
        /// Sequence supplied by the caller.
        expected: u64,
        /// Current sequence on this handle.
        actual: u64,
    },
    /// A cooperating database handle holds the lock.
    Busy,
    /// A prior write or publication failed. Close and reopen to recover.
    Unavailable,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(source) => write!(f, "storage I/O failed: {source}"),
            Self::Corrupt(reason) => write!(f, "corrupt storage: {reason}"),
            Self::Invalid(reason) => write!(f, "invalid input: {reason}"),
            Self::Limit(reason) => write!(f, "storage limit: {reason}"),
            Self::Conflict { expected, actual } => {
                write!(f, "batch expected sequence {expected}, found {actual}")
            }
            Self::Busy => f.write_str("database is already open"),
            Self::Unavailable => {
                f.write_str("close and reopen the database to recover from a prior write failure")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(source) => Some(source),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(source: io::Error) -> Self {
        Self::Io(source)
    }
}

/// Determines when acknowledgment waits for the WAL synchronization call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Durability {
    /// Synchronize the active WAL after every successful append.
    Sync,
    /// Append to the OS; use [Database::sync] for an explicit barrier.
    Buffered,
}

/// Per-open resource and acknowledgment settings.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// WAL acknowledgment setting.
    pub durability: Durability,
    /// Rotate the WAL before a write would cross this target.
    /// A single maximum-size record may exceed a small target.
    pub flush_bytes: usize,
    /// Decoded blocks retained between operations, including snapshot reads.
    pub cache_blocks: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            durability: Durability::Sync,
            flush_bytes: 4 * 1024 * 1024,
            cache_blocks: 32,
        }
    }
}

/// Exclusive open database handle.
pub struct Database {
    root: PathBuf,
    options: Options,
    wal: Wal,
    manifest: Manifest,
    mem: Mem,
    last_sequence: u64,
    live_bytes: u64,
    wal_frames: usize,
    recovered_tail_bytes: u64,
    tables: Vec<Arc<Table>>,
    cache: Arc<Cache>,
    snapshots: Arc<AtomicUsize>,
    failed: bool,
    _lock: File,
}

/// Owned point-in-time read view. Up to eight snapshots per open handle.
pub struct Snapshot {
    sequence: u64,
    mem: Mem,
    tables: Vec<Arc<Table>>,
    cache: Arc<Cache>,
    count: Arc<AtomicUsize>,
}

/// Verified summary of one immutable run, including shadowed entries.
#[derive(Debug)]
pub struct RunInfo {
    /// File generation.
    pub id: u64,
    /// File size in bytes.
    pub bytes: u64,
    /// Number of data blocks.
    pub blocks: usize,
    /// Number of value and tombstone records.
    pub records: usize,
    /// Number of deletion markers.
    pub tombstones: usize,
}

/// Physical summary of the active database generation.
#[derive(Debug)]
pub struct StorageInfo {
    /// Manifest and WAL generation.
    pub generation: u64,
    /// Last sequence made obsolete by a manifest publication.
    pub checkpoint: u64,
    /// Last accepted mutation sequence.
    pub sequence: u64,
    /// Encoded byte size of the live records.
    pub live_bytes: u64,
    /// Bytes in the active WAL including its file header.
    pub wal_bytes: usize,
    /// Current WAL frames including overwritten keys.
    pub wal_frames: usize,
    /// Final WAL bytes removed while opening this database.
    pub recovered_tail_bytes: u64,
    /// Distinct in-memory keys including tombstones.
    pub memtable_keys: usize,
    /// Number of currently cached data blocks.
    pub cached_blocks: usize,
    /// Verified run summaries in newest-first order.
    pub runs: Vec<RunInfo>,
}

impl Database {
    /// Open or initialize a dedicated database directory and recover its active WAL.
    pub fn open(directory: impl AsRef<Path>, options: Options) -> Result<Self> {
        if !(1..=MAX_FLUSH_BYTES).contains(&options.flush_bytes) || options.cache_blocks > 256 {
            return Err(Error::Invalid(
                "flush_bytes must be 1..=16777216 and cache_blocks 0..=256",
            ));
        }
        let absolute = std::path::absolute(directory)?;
        let root = absolute.as_path();
        let lock = store::lock(root)?;
        let manifest = Manifest::open(root)?;
        let tables: Vec<Arc<Table>> = manifest
            .tables
            .iter()
            .map(|&id| open_table(root, id))
            .collect::<Result<_>>()?;
        let (wal, recovery) = Wal::recover(root, &manifest)?;
        let cache = Arc::new(Cache::new(options.cache_blocks));
        let obsolete = manifest.obsolete_paths(root)?;
        let live_bytes = if recovery.truncated != 0 || !obsolete.is_empty() {
            // Validate the entire selected history before modifying any recovery evidence.
            let live = verify::logical_bytes(&manifest, &tables, &recovery.mem)?;
            if recovery.truncated != 0 {
                wal.file.set_len(recovery.valid_bytes as u64)?;
                wal.file.sync_all()?;
            }
            if !obsolete.is_empty() {
                store::sync_dir(root)?;
                for old in obsolete {
                    store::remove_if_present(&old)?;
                }
            }
            live
        } else {
            // A clean open needs only the final value of each replayed key.
            let mut delta = 0_i64;
            for (key, value) in &recovery.mem {
                let old = disk_get(&tables, &cache, key)?;
                delta +=
                    row_bytes(key, value.as_deref()) as i64 - row_bytes(key, old.as_deref()) as i64;
            }
            manifest
                .live_bytes
                .checked_add_signed(delta)
                .filter(|bytes| *bytes <= MAX_LIVE_BYTES)
                .ok_or(Error::Corrupt("WAL and manifest live-byte totals disagree"))?
        };
        Ok(Self {
            root: root.to_owned(),
            options,
            wal,
            manifest,
            tables,
            mem: recovery.mem,
            last_sequence: recovery.last_sequence,
            live_bytes,
            recovered_tail_bytes: recovery.truncated,
            wal_frames: recovery.frames,
            cache,
            snapshots: Arc::new(AtomicUsize::new(0)),
            failed: false,
            _lock: lock,
        })
    }

    fn ready(&self) -> Result<()> {
        if self.failed {
            Err(Error::Unavailable)
        } else {
            Ok(())
        }
    }

    /// Insert or replace a value, returning its sequence number.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<u64> {
        if value.len() > MAX_VALUE {
            return Err(Error::Invalid("value exceeds 65536 bytes"));
        }
        self.write(key, Some(value))
    }

    /// Delete a key, including a key that is currently absent.
    pub fn delete(&mut self, key: &[u8]) -> Result<u64> {
        self.write(key, None)
    }

    fn write(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<u64> {
        self.ready()?;
        check_key(key)?;
        let old = self.get(key)?;
        let live_bytes = self
            .live_bytes
            .checked_sub(row_bytes(key, old.as_deref()))
            .ok_or(Error::Corrupt("live-byte total contradicts visible record"))?
            + row_bytes(key, value);
        if live_bytes > MAX_LIVE_BYTES {
            return Err(Error::Limit("live records exceed 256 MiB"));
        }
        let sequence = self
            .last_sequence
            .checked_add(1)
            .ok_or(Error::Limit("sequence space exhausted"))?;
        let mut body = sequence.to_le_bytes().to_vec();
        format::encode_row(&mut body, key, value);
        let frame = format::frame(&body);
        if self.wal_frames != 0 && self.wal.bytes + frame.len() > self.options.flush_bytes {
            self.flush()?;
        }
        // Once an append begins, an error can leave a complete frame or partial tail.
        // Prevent subsequent appends until reopening reconciles that uncertainty.
        self.failed = true;
        self.wal.file.write_all(&frame)?;
        boundary("wal-written");
        if self.options.durability == Durability::Sync {
            self.wal.file.sync_all()?;
            boundary("wal-synced");
        }
        self.mem.insert(key.to_vec(), value.map(<[u8]>::to_vec));
        self.last_sequence = sequence;
        self.live_bytes = live_bytes;
        self.wal.bytes += frame.len();
        self.wal_frames += 1;
        self.failed = false;
        Ok(sequence)
    }

    /// Issue an explicit synchronization barrier on the active WAL.
    pub fn sync(&mut self) -> Result<()> {
        self.ready()?;
        self.failed = true;
        self.wal.file.sync_all()?;
        self.failed = false;
        Ok(())
    }

    /// Look up the latest value of a byte-string key.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.ready()?;
        get(&self.mem, &self.tables, &self.cache, key)
    }

    /// Return up to `limit` entries in ascending byte order over `[start, end)`.
    /// An empty `start` or absent `end` leaves that bound open.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> Result<Vec<Pair>> {
        self.ready()?;
        scan(&self.mem, &self.tables, &self.cache, start, end, limit)
    }

    /// Freeze the current logical view, independent of later mutations or compaction.
    #[allow(deprecated)] // fetch_update is available on the minimum supported Rust.
    pub fn snapshot(&self) -> Result<Snapshot> {
        self.ready()?;
        self.snapshots
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                (count < MAX_SNAPSHOTS).then_some(count + 1)
            })
            .map_err(|_| Error::Limit("too many simultaneously open snapshots"))?;
        Ok(Snapshot {
            sequence: self.last_sequence,
            mem: self.mem.clone(),
            tables: self.tables.clone(),
            cache: Arc::clone(&self.cache),
            count: Arc::clone(&self.snapshots),
        })
    }

    /// Checkpoint pending writes into a sorted run. Merge all runs if the
    /// next checkpoint would exceed the run count bound.
    pub fn flush(&mut self) -> Result<()> {
        self.ready()?;
        if self.wal_frames == 0 {
            return Ok(());
        }
        self.publish(self.tables.len() == MAX_TABLES)
    }

    /// Merge the current keyspace and remove tombstones from the new run.
    pub fn compact(&mut self) -> Result<()> {
        self.ready()?;
        if self.wal_frames == 0 && self.tables.is_empty() {
            return Ok(());
        }
        self.publish(true)
    }

    fn publish(&mut self, compact: bool) -> Result<()> {
        let id = self
            .manifest
            .generation
            .checked_add(1)
            .ok_or(Error::Limit("file generation space exhausted"))?;
        self.failed = true;
        let file = store::create_file(&store::path(&self.root, Kind::Table, id))?;
        let mut writer = table::Writer::start(file, id)?;
        if compact {
            merge(&self.mem, &self.tables, &self.cache, &[], None, |row| {
                if let Some(value) = row.value {
                    writer.insert(&row.key, Some(&value))?;
                }
                Ok(true)
            })?;
        } else {
            for (key, value) in &self.mem {
                writer.insert(key, value.as_deref())?;
            }
        }
        writer.finish()?;
        boundary("table-synced");
        let table = open_table(&self.root, id)?;
        table.verify()?;
        let wal = Wal::create(&self.root, id)?;
        boundary("next-wal-synced");
        store::sync_dir(&self.root)?;
        boundary("files-dir-synced");
        let mut tables = vec![table];
        if !compact {
            tables.extend(self.tables.iter().cloned());
        }
        let manifest = Manifest {
            generation: id,
            checkpoint: self.last_sequence,
            live_bytes: self.live_bytes,
            tables: tables.iter().map(|table| table.id).collect(),
        };
        manifest.publish(&self.root, boundary)?;
        self.manifest = manifest;
        self.wal = wal;
        self.wal_frames = 0;
        self.tables = tables;
        self.mem.clear();
        self.manifest.retire(&self.root, || Ok(()))?;
        boundary("files-retired");
        self.failed = false;
        Ok(())
    }

    /// Read and validate every on-disk data block, bypassing the block cache.
    /// The WAL was validated when the handle opened.
    pub fn inspect(&self) -> Result<StorageInfo> {
        self.ready()?;
        let runs = self
            .tables
            .iter()
            .map(|table| {
                let (blocks, records, tombstones) = table.verify()?;
                Ok(RunInfo {
                    id: table.id,
                    bytes: table.bytes,
                    blocks,
                    records,
                    tombstones,
                })
            })
            .collect::<Result<_>>()?;
        Ok(StorageInfo {
            generation: self.manifest.generation,
            checkpoint: self.manifest.checkpoint,
            sequence: self.last_sequence,
            live_bytes: self.live_bytes,
            wal_bytes: self.wal.bytes,
            wal_frames: self.wal_frames,
            recovered_tail_bytes: self.recovered_tail_bytes,
            memtable_keys: self.mem.len(),
            cached_blocks: self.cache.len(),
            runs,
        })
    }
}

impl Snapshot {
    /// Last mutation sequence visible in this snapshot.
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Read a value as of snapshot creation.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        get(&self.mem, &self.tables, &self.cache, key)
    }

    /// Scan the frozen view in ascending byte order.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> Result<Vec<Pair>> {
        scan(&self.mem, &self.tables, &self.cache, start, end, limit)
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::Relaxed);
    }
}

fn open_table(root: &Path, id: u64) -> Result<Arc<Table>> {
    let file = store::read_file(&store::path(root, Kind::Table, id))?;
    Ok(Arc::new(Table::open(file, id)?))
}

fn check_key(key: &[u8]) -> Result<()> {
    if !(1..=MAX_KEY).contains(&key.len()) {
        return Err(Error::Invalid("key must contain 1 to 256 bytes"));
    }
    Ok(())
}

fn get(mem: &Mem, tables: &[Arc<Table>], cache: &Cache, key: &[u8]) -> Result<Option<Vec<u8>>> {
    check_key(key)?;
    if let Some(value) = mem.get(key) {
        return Ok(value.clone());
    }
    disk_get(tables, cache, key)
}

fn row_bytes(key: &[u8], value: Option<&[u8]>) -> u64 {
    value.map_or(0, |value| (7 + key.len() + value.len()) as u64)
}

fn disk_get(tables: &[Arc<Table>], cache: &Cache, key: &[u8]) -> Result<Option<Vec<u8>>> {
    for table in tables {
        if let Some(row) = table.lookup(key, cache)? {
            return Ok(row.value);
        }
    }
    Ok(None)
}

fn scan(
    mem: &Mem,
    tables: &[Arc<Table>],
    cache: &Cache,
    start: &[u8],
    end: Option<&[u8]>,
    limit: usize,
) -> Result<Vec<Pair>> {
    if start.len() > MAX_KEY || end.is_some_and(|end| end.len() > MAX_KEY || end < start) {
        return Err(Error::Invalid("invalid scan bounds"));
    }
    if !(1..=MAX_SCAN).contains(&limit) {
        return Err(Error::Invalid("scan limit must be 1..=1024"));
    }
    let mut entries = Vec::new();
    merge(mem, tables, cache, start, end, |row| {
        if let Some(value) = row.value {
            entries.push((row.key, value));
        }
        Ok(entries.len() < limit)
    })?;
    Ok(entries)
}

fn merge(
    mem: &Mem,
    tables: &[Arc<Table>],
    cache: &Cache,
    start: &[u8],
    end: Option<&[u8]>,
    mut emit: impl FnMut(Row) -> Result<bool>,
) -> Result<()> {
    use std::ops::Bound::{Included, Unbounded};
    let newer = mem
        .range::<[u8], _>((Included(start), Unbounded))
        .map(|(key, value)| {
            Ok(Row {
                key: key.clone(),
                value: value.clone(),
            })
        });
    let mut sources: Vec<Rows<'_>> = vec![Box::new(newer)];
    for table in tables {
        sources.push(Box::new(table.rows(start, cache)));
    }
    let mut heads = sources
        .iter_mut()
        .map(|source| source.next().transpose())
        .collect::<Result<Vec<_>>>()?;
    while let Some((index, key)) = heads
        .iter()
        .enumerate()
        .filter_map(|(i, row)| row.as_ref().map(|row| (i, row.key.as_slice())))
        .min_by(|(a, left), (b, right)| left.cmp(right).then(a.cmp(b)))
    {
        if end.is_some_and(|end| key >= end) {
            break;
        }
        let row = heads[index].take().unwrap();
        let key = row.key.clone();
        if !emit(row)? {
            break;
        }
        for (i, head) in heads.iter_mut().enumerate() {
            if i == index || head.as_ref().is_some_and(|head| head.key == key) {
                *head = sources[i].next().transpose()?;
            }
        }
    }
    Ok(())
}

fn boundary(point: &str) {
    #[cfg(test)]
    if std::env::var("SHALEWRIT_CRASH_POINT").as_deref() == Ok(point) {
        // The test subprocess is killed by the parent after reaching this barrier.
        eprintln!("boundary={point}");
        loop {
            std::thread::park();
        }
    }
    let _ = point;
}

#[cfg(test)]
mod tests;
