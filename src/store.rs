use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{BufReader, ErrorKind, Write};
use std::path::{Path, PathBuf};

use crate::format::{self, FILE_HEADER, FRAME_HEADER, Frame, Input, MAX_ROW, Row};
use crate::{Error, MAX_FLUSH_BYTES, MAX_LIVE_BYTES, MAX_TABLES, Mem, Result};

const WAL_MAGIC: &[u8; 8] = b"SHALWL01";
const MANIFEST_MAGIC: &[u8; 8] = b"SHALMF01";
const LOCK: &str = "SHALELOCK";
const MANIFEST: &str = "MANIFEST";
const PENDING: &str = ".manifest.next";
const INITIAL_WAL: &str = ".wal.init";
const MAX_MANIFEST: usize = 36 + 8 * MAX_TABLES;

#[derive(Clone)]
pub(crate) struct Manifest {
    pub generation: u64,
    pub checkpoint: u64,
    pub live_bytes: u64,
    pub tables: Vec<u64>,
}

struct DirectoryEntry {
    name: String,
    managed: Option<(Kind, u64)>,
}

#[derive(PartialEq, Eq)]
pub(crate) enum Kind {
    Wal,
    Table,
}

impl Kind {
    fn prefix(&self) -> &str {
        match self {
            Self::Wal => "wal-",
            Self::Table => "sst-",
        }
    }
}

pub(crate) fn path(root: &Path, kind: Kind, id: u64) -> PathBuf {
    root.join(format!("{}{id:016x}", kind.prefix()))
}

fn managed(name: &str) -> Option<(Kind, u64)> {
    let kind = match name.get(..4)? {
        "wal-" => Kind::Wal,
        "sst-" => Kind::Table,
        _ => return None,
    };
    let id = u64::from_str_radix(name.get(4..)?, 16).ok()?;
    (name == format!("{}{id:016x}", kind.prefix()) && id != 0).then_some((kind, id))
}

fn regular(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && std::os::unix::fs::MetadataExt::nlink(&meta) == 1 => Ok(true),
        Ok(_) => Err(Error::Invalid(
            "reserved path must be a regular file with one link",
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn read_file(path: &Path) -> Result<File> {
    if !regular(path)? {
        return Err(Error::Corrupt("manifest references a missing file"));
    }
    Ok(File::open(path)?)
}

pub(crate) fn create_file(path: &Path) -> Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    Ok(OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?)
}

pub(crate) fn lock(root: &Path) -> Result<File> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    match fs::symlink_metadata(root) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Err(Error::Invalid("database path must be a directory")),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            match fs::DirBuilder::new().mode(0o700).create(root) {
                Ok(()) => sync_dir(
                    root.parent()
                        .filter(|p| !p.as_os_str().is_empty())
                        .unwrap_or(Path::new(".")),
                )?,
                Err(error)
                    if error.kind() == ErrorKind::AlreadyExists
                        && fs::symlink_metadata(root)?.is_dir() => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(error) => return Err(error.into()),
    }
    let lock_path = root.join(LOCK);
    regular(&lock_path)?;
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(lock_path)?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(TryLockError::WouldBlock) => Err(Error::Busy),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

/// Acquire the existing lock without creating any filesystem entries.
pub(crate) fn lock_existing(root: &Path) -> Result<File> {
    if !fs::symlink_metadata(root)?.is_dir() {
        return Err(Error::Invalid("database path must be a directory"));
    }
    let file = read_file(&root.join(LOCK))?;
    match file.try_lock_shared() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::Busy),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

pub(crate) fn sync_dir(root: &Path) -> Result<()> {
    File::open(root)?.sync_all()?;
    Ok(())
}

fn entries(root: &Path) -> Result<Vec<DirectoryEntry>> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(root)? {
        let name = entry?.file_name().into_string().unwrap_or_default();
        let managed = managed(&name);
        if managed.is_some() || name == PENDING || name == INITIAL_WAL {
            regular(&root.join(&name))?;
        }
        entries.push(DirectoryEntry { name, managed });
        if entries.len() > 4096 {
            return Err(Error::Limit("too many directory entries"));
        }
    }
    Ok(entries)
}

impl Manifest {
    pub fn open(root: &Path) -> Result<Self> {
        let manifest_path = root.join(MANIFEST);
        if !regular(&manifest_path)? {
            let names = entries(root)?;
            if names.iter().any(|entry| {
                !matches!(entry.name.as_str(), LOCK | PENDING | INITIAL_WAL)
                    && entry.managed != Some((Kind::Wal, 1))
            }) {
                return Err(Error::Invalid("missing manifest in a nonempty directory"));
            }
            let wal = path(root, Kind::Wal, 1);
            if regular(&wal)? {
                let mut file = read_file(&wal)?;
                format::check_header(&mut file, WAL_MAGIC, 1)?;
                if file.metadata()?.len() != FILE_HEADER {
                    return Err(Error::Corrupt("missing manifest for populated WAL"));
                }
            } else {
                remove_if_present(&root.join(INITIAL_WAL))?;
                let mut file = create_file(&root.join(INITIAL_WAL))?;
                format::write_header(&mut file, WAL_MAGIC, 1)?;
                file.sync_all()?;
                fs::rename(root.join(INITIAL_WAL), &wal)?;
            }
            sync_dir(root)?;
            remove_if_present(&root.join(PENDING))?;
            let manifest = Self {
                generation: 1,
                checkpoint: 0,
                live_bytes: 0,
                tables: Vec::new(),
            };
            manifest.publish(root, |_| {})?;
            return Ok(manifest);
        }
        Self::load(root)
    }

    pub(crate) fn load(root: &Path) -> Result<Self> {
        let mut file = read_file(&root.join(MANIFEST))?;
        let data = format::strict_frame(&mut file, MAX_MANIFEST)?;
        if file.metadata()?.len() != (FRAME_HEADER + data.len()) as u64 {
            return Err(Error::Corrupt("trailing manifest bytes"));
        }
        let mut input = Input(&data);
        if input.take(8)? != MANIFEST_MAGIC {
            return Err(Error::Corrupt("unsupported manifest format"));
        }
        let generation = input.u64()?;
        let checkpoint = input.u64()?;
        let live_bytes = input.u64()?;
        let count = input.u32()? as usize;
        if generation == 0 || count > MAX_TABLES || live_bytes > MAX_LIVE_BYTES {
            return Err(Error::Corrupt("invalid manifest counters"));
        }
        let mut tables = Vec::with_capacity(count);
        let mut expected = generation;
        for _ in 0..count {
            let id = input.u64()?;
            if id < 2 || id != expected {
                return Err(Error::Corrupt(
                    "manifest omits or misorders a table generation",
                ));
            }
            expected = id - 1;
            tables.push(id);
        }
        input.finish()?;
        if (generation == 1 && (checkpoint != 0 || live_bytes != 0 || !tables.is_empty()))
            || (generation > 1 && tables.is_empty())
        {
            return Err(Error::Corrupt(
                "manifest counters or newest table contradict generation",
            ));
        }
        Ok(Self {
            generation,
            checkpoint,
            live_bytes,
            tables,
        })
    }

    pub fn publish(&self, root: &Path, mut boundary: impl FnMut(&str)) -> Result<()> {
        let mut body = MANIFEST_MAGIC.to_vec();
        body.extend(self.generation.to_le_bytes());
        body.extend(self.checkpoint.to_le_bytes());
        body.extend(self.live_bytes.to_le_bytes());
        body.extend((self.tables.len() as u32).to_le_bytes());
        for id in &self.tables {
            body.extend(id.to_le_bytes());
        }
        let mut next = create_file(&root.join(PENDING))?;
        next.write_all(&format::frame(&body))?;
        next.sync_all()?;
        boundary("manifest-synced");
        fs::rename(root.join(PENDING), root.join(MANIFEST))?;
        boundary("manifest-renamed");
        sync_dir(root)?;
        boundary("manifest-dir-synced");
        Ok(())
    }

    pub(crate) fn obsolete_paths(&self, root: &Path) -> Result<Vec<PathBuf>> {
        let mut obsolete_paths = Vec::new();
        for entry in entries(root)? {
            if let Some((ref kind, id)) = entry.managed
                && id > self.generation
                && (Some(id) != self.generation.checked_add(1)
                    || (*kind == Kind::Wal
                        && fs::metadata(root.join(&entry.name))?.len() > FILE_HEADER))
            {
                return Err(Error::Corrupt(
                    "files ahead of manifest contain unexpected history",
                ));
            }
            let obsolete = match entry.managed {
                Some((Kind::Wal, id)) => id != self.generation,
                Some((Kind::Table, id)) => !self.tables.contains(&id),
                None => matches!(entry.name.as_str(), PENDING | INITIAL_WAL),
            };
            if obsolete {
                obsolete_paths.push(root.join(entry.name));
            }
        }
        Ok(obsolete_paths)
    }

    pub fn retire(&self, root: &Path, verify: impl FnOnce() -> Result<()>) -> Result<()> {
        let obsolete_paths = self.obsolete_paths(root)?;
        if !obsolete_paths.is_empty() {
            verify()?;
            for path in obsolete_paths {
                remove_if_present(&path)?;
            }
        }
        Ok(())
    }
}

pub(crate) fn remove_if_present(path: &Path) -> Result<()> {
    if regular(path)? {
        fs::remove_file(path)?;
    }
    Ok(())
}

pub(crate) struct Wal {
    pub file: File,
    pub bytes: usize,
}

pub(crate) struct Recovery {
    pub mem: Mem,
    pub last_sequence: u64,
    pub truncated: u64,
    pub valid_bytes: usize,
    pub frames: usize,
}

impl Wal {
    pub fn create(root: &Path, id: u64) -> Result<Self> {
        let path = path(root, Kind::Wal, id);
        let mut file = create_file(&path)?;
        format::write_header(&mut file, WAL_MAGIC, id)?;
        file.sync_all()?;
        drop(file);
        Ok(Self {
            file: OpenOptions::new().read(true).append(true).open(path)?,
            bytes: FILE_HEADER as usize,
        })
    }

    pub fn recover(root: &Path, manifest: &Manifest) -> Result<(Self, Recovery)> {
        let path = path(root, Kind::Wal, manifest.generation);
        if !regular(&path)? {
            return Err(Error::Corrupt("manifest references a missing WAL"));
        }
        let file = OpenOptions::new().read(true).append(true).open(path)?;
        let recovery = Recovery::read(&file, manifest)?;
        Ok((
            Self {
                bytes: recovery.valid_bytes,
                file,
            },
            recovery,
        ))
    }
}

impl Recovery {
    pub(crate) fn read(file: &File, manifest: &Manifest) -> Result<Self> {
        let size = file.metadata()?.len();
        if size > (MAX_FLUSH_BYTES + MAX_ROW + FRAME_HEADER + 8) as u64 + FILE_HEADER {
            return Err(Error::Corrupt("WAL exceeds format limit"));
        }
        let mut reader = BufReader::new(file);
        format::check_header(&mut reader, WAL_MAGIC, manifest.generation)?;
        let mut bytes = FILE_HEADER as usize;
        let mut last_sequence = manifest.checkpoint;
        let mut frames = 0;
        let mut mem = BTreeMap::new();
        while let Frame::Data(body) = format::read_frame(&mut reader, MAX_ROW + 8)? {
            let mut input = Input(&body);
            let seq = input.u64()?;
            if last_sequence.checked_add(1) != Some(seq) {
                return Err(Error::Corrupt("unexpected WAL sequence"));
            }
            last_sequence = seq;
            let row = Row::decode(&mut input)?;
            input.finish()?;
            mem.insert(row.key, row.value);
            bytes += FRAME_HEADER + body.len();
            frames += 1;
        }
        let truncated = size - bytes as u64;
        Ok(Self {
            mem,
            last_sequence,
            truncated,
            valid_bytes: bytes,
            frames,
        })
    }
}
