use std::path::Path;
use std::sync::Arc;

use crate::store::{self, Kind, Manifest, Recovery};
use crate::table::{Cache, Table};
use crate::{Error, MAX_LIVE_BYTES, Mem, Result, merge, open_table, row_bytes};

/// Counts established by reading the complete active image under its directory lock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verification {
    /// Active manifest generation.
    pub generation: u64,
    /// Last sequence published in the manifest's sorted tables.
    pub checkpoint: u64,
    /// Last complete contiguous sequence, including the active WAL.
    pub sequence: u64,
    /// Encoded size of visible rows after replay.
    pub live_bytes: u64,
    /// Valid prefix of the active WAL, including its file header.
    pub valid_wal_bytes: u64,
    /// Bytes of an incomplete final frame following the valid prefix.
    pub incomplete_tail_bytes: u64,
}

/// Verify an existing, closed database without repairing its WAL or retiring files.
pub fn verify_directory(path: impl AsRef<Path>) -> Result<Verification> {
    let root = std::path::absolute(path)?;
    let _lock = store::lock_existing(&root)?;
    let (_, result) = verify_locked(&root)?;
    Ok(result)
}

/// Caller holds the source directory lock, or exclusively controls a private staging directory.
pub(crate) fn verify_locked(root: &Path) -> Result<(Manifest, Verification)> {
    let manifest = Manifest::load(root)?;
    manifest.obsolete_paths(root)?;
    let tables = manifest
        .tables
        .iter()
        .map(|id| open_table(root, *id))
        .collect::<Result<Vec<_>>>()?;
    let file = store::read_file(&store::path(root, Kind::Wal, manifest.generation))?;
    let recovery = Recovery::read(&file, &manifest)?;
    let live_bytes = logical_bytes(&manifest, &tables, &recovery.mem)?;
    let result = Verification {
        generation: manifest.generation,
        checkpoint: manifest.checkpoint,
        sequence: recovery.last_sequence,
        live_bytes,
        valid_wal_bytes: recovery.valid_bytes as u64,
        incomplete_tail_bytes: recovery.truncated,
    };
    Ok((manifest, result))
}

pub(crate) fn logical_bytes(manifest: &Manifest, tables: &[Arc<Table>], mem: &Mem) -> Result<u64> {
    let mut checkpoint_bytes = 0;
    let mut live_bytes = mem
        .iter()
        .map(|(key, value)| row_bytes(key, value.as_deref()))
        .sum::<u64>();
    // Merging every table advances the iterators through shadowed rows and tombstones too.
    merge(&Mem::new(), tables, &Cache::new(0), &[], None, |row| {
        let bytes = row_bytes(&row.key, row.value.as_deref());
        checkpoint_bytes += bytes;
        if !mem.contains_key(&row.key) {
            live_bytes += bytes;
        }
        Ok(true)
    })?;
    if checkpoint_bytes != manifest.live_bytes {
        return Err(Error::Corrupt(
            "visible checkpoint bytes disagree with manifest",
        ));
    }
    if live_bytes > MAX_LIVE_BYTES {
        return Err(Error::Corrupt("replayed live bytes exceed format limit"));
    }
    Ok(live_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Database, Options, format};
    use std::collections::BTreeMap;
    use std::ffi::OsString;
    use std::fs;
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    static SCRATCH_ID: AtomicU64 = AtomicU64::new(0);

    struct Scratch(PathBuf);
    impl Scratch {
        fn new() -> Self {
            loop {
                let counter = SCRATCH_ID.fetch_add(1, Ordering::Relaxed);
                let root = std::env::temp_dir()
                    .join(format!("shalewrit-verify-{}-{counter}", std::process::id()));
                match fs::create_dir(&root) {
                    Ok(()) => return Self(root),
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(err) => panic!("could not create test directory: {err}"),
                }
            }
        }
    }
    impl Drop for Scratch {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn image(root: &Path) -> Result<BTreeMap<OsString, Vec<u8>>> {
        fs::read_dir(root)?
            .map(|entry| {
                let entry = entry?;
                Ok((entry.file_name(), fs::read(entry.path())?))
            })
            .collect()
    }

    fn append_partial(root: &Path, generation: u64) -> Result<()> {
        let path = store::path(root, Kind::Wal, generation);
        fs::OpenOptions::new()
            .append(true)
            .open(path)?
            .write_all(&[18, 0, 0])?;
        Ok(())
    }

    #[test]
    fn verification_reports_logical_state_and_preserves_partial_wal() -> Result<()> {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let mut db = Database::open(root, Options::default())?;
        db.put(b"x", b"old")?;
        db.put(b"y", b"remove")?;
        db.flush()?;
        db.put(b"x", b"new")?;
        db.flush()?;
        db.delete(b"y")?;
        db.put(b"z", b"")?;
        drop(db);
        let valid_wal_bytes = fs::metadata(store::path(root, Kind::Wal, 3))?.len();
        append_partial(root, 3)?;
        let before = image(root)?;
        let expected = Verification {
            generation: 3,
            checkpoint: 3,
            sequence: 5,
            live_bytes: 19,
            valid_wal_bytes,
            incomplete_tail_bytes: 3,
        };
        assert_eq!(verify_directory(root)?, expected);
        assert_eq!(verify_directory(root)?, expected);
        assert_eq!(image(root)?, before);
        let db = Database::open(root, Options::default())?;
        assert_eq!(db.inspect()?.recovered_tail_bytes, 3);
        assert_eq!(db.get(b"z")?, Some(Vec::new()));
        drop(db);
        assert_eq!(
            verify_directory(root)?,
            Verification {
                incomplete_tail_bytes: 0,
                ..expected
            }
        );
        Ok(())
    }

    #[test]
    fn shadowed_block_corruption_prevents_tail_and_file_retirement() -> Result<()> {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let mut db = Database::open(root, Options::default())?;
        db.put(b"x", b"first")?;
        db.flush()?;
        db.put(b"x", b"later")?;
        db.flush()?;
        drop(db);
        let path = store::path(root, Kind::Table, 2);
        let mut bytes = fs::read(&path)?;
        bytes[format::FILE_HEADER as usize + format::FRAME_HEADER] ^= 1;
        fs::write(path, bytes)?;
        fs::write(store::path(root, Kind::Wal, 1), [])?;
        append_partial(root, 3)?;
        let before = image(root)?;
        assert!(matches!(verify_directory(root), Err(Error::Corrupt(_))));
        assert!(matches!(
            Database::open(root, Options::default()),
            Err(Error::Corrupt(_))
        ));
        assert_eq!(image(root)?, before);
        Ok(())
    }

    #[test]
    fn checkpoint_total_mismatch_prevents_repair() -> Result<()> {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let mut db = Database::open(root, Options::default())?;
        db.put(b"x", b"value")?;
        db.flush()?;
        db.delete(b"x")?;
        drop(db);
        let mut manifest = Manifest::load(root)?;
        manifest.live_bytes += 1;
        manifest.publish(root, |_| {})?;
        append_partial(root, 2)?;
        let before = image(root)?;
        assert!(matches!(verify_directory(root), Err(Error::Corrupt(_))));
        assert!(matches!(
            Database::open(root, Options::default()),
            Err(Error::Corrupt(_))
        ));
        assert_eq!(image(root)?, before);
        Ok(())
    }

    #[test]
    fn missing_active_table_reference_cannot_retire_newer_values() -> Result<()> {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let mut db = Database::open(root, Options::default())?;
        db.put(b"x", b"old")?;
        db.flush()?;
        db.put(b"x", b"new")?;
        db.flush()?;
        db.put(b"z", b"other")?;
        db.flush()?;
        drop(db);
        // Substituting the older value for x costs the same number of bytes.
        // Omitting the intermediate run cannot be detected from its size alone.
        let mut manifest = Manifest::load(root)?;
        assert_eq!(manifest.tables, [4, 3, 2]);
        append_partial(root, 4)?;
        for ids in [vec![3, 2], vec![4, 2], vec![]] {
            manifest.tables = ids;
            manifest.publish(root, |_| {})?;
            let before = image(root)?;
            assert!(matches!(verify_directory(root), Err(Error::Corrupt(_))));
            assert!(matches!(
                Database::open(root, Options::default()),
                Err(Error::Corrupt(_))
            ));
            assert_eq!(image(root)?, before);
        }
        Ok(())
    }

    #[test]
    fn first_generation_requires_zero_checkpoint_and_byte_count() -> Result<()> {
        let scratch = Scratch::new();
        let root = &scratch.0;
        drop(Database::open(root, Options::default())?);
        let mut manifest = Manifest::load(root)?;
        for (checkpoint, bytes) in [(1, 0), (0, 1)] {
            manifest.checkpoint = checkpoint;
            manifest.live_bytes = bytes;
            manifest.publish(root, |_| {})?;
            assert!(matches!(Manifest::load(root), Err(Error::Corrupt(_))));
        }
        Ok(())
    }

    #[test]
    fn sequence_gap_preserves_the_complete_wal_and_partial_tail() -> Result<()> {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let mut db = Database::open(root, Options::default())?;
        db.put(b"x", b"one")?;
        db.put(b"y", b"two")?;
        drop(db);
        let path = store::path(root, Kind::Wal, 1);
        let wal = fs::read(&path)?;
        let (header, mut frames) = wal.split_at(format::FILE_HEADER as usize);
        format::strict_frame(&mut frames, format::MAX_ROW + 8)?;
        fs::write(&path, [header, frames].concat())?;
        append_partial(root, 1)?;
        let before = image(root)?;
        assert!(matches!(
            verify_directory(root),
            Err(Error::Corrupt("unexpected WAL sequence"))
        ));
        assert!(matches!(
            Database::open(root, Options::default()),
            Err(Error::Corrupt("unexpected WAL sequence"))
        ));
        assert_eq!(image(root)?, before);
        Ok(())
    }

    #[test]
    fn contradictory_future_history_cannot_be_retired() -> Result<()> {
        let scratch = Scratch::new();
        let root = &scratch.0;
        drop(Database::open(root, Options::default())?);
        append_partial(root, 1)?;
        for (name, bytes) in [
            (store::path(root, Kind::Table, 3), vec![]),
            (
                store::path(root, Kind::Wal, 2),
                vec![0; format::FILE_HEADER as usize + 1],
            ),
        ] {
            fs::write(&name, bytes)?;
            let before = image(root)?;
            assert!(matches!(verify_directory(root), Err(Error::Corrupt(_))));
            assert!(matches!(
                Database::open(root, Options::default()),
                Err(Error::Corrupt(_))
            ));
            assert_eq!(image(root)?, before);
            fs::remove_file(name)?;
        }
        let orphan = store::path(root, Kind::Wal, 2);
        store::Wal::create(root, 2)?.file.set_len(10)?;
        let before = image(root)?;
        assert_eq!(verify_directory(root)?.incomplete_tail_bytes, 3);
        assert_eq!(image(root)?, before);
        drop(Database::open(root, Options::default())?);
        assert!(!orphan.exists());
        Ok(())
    }

    #[test]
    fn verification_requires_existing_files_and_excludes_writers() -> Result<()> {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let absent = root.join("missing");
        assert!(verify_directory(&absent).is_err());
        assert!(!absent.exists());
        assert!(verify_directory(root).is_err());
        assert!(image(root)?.is_empty());
        let db = Database::open(root, Options::default())?;
        assert!(matches!(verify_directory(root), Err(Error::Busy)));
        drop(db);
        let reader = store::lock_existing(root)?;
        assert!(matches!(
            Database::open(root, Options::default()),
            Err(Error::Busy)
        ));
        assert_eq!(verify_directory(root)?.sequence, 0);
        drop(reader);
        fs::remove_file(root.join("SHALELOCK"))?;
        let before = image(root)?;
        assert!(verify_directory(root).is_err());
        assert_eq!(image(root)?, before);
        Ok(())
    }
}
