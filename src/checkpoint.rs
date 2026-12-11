//! Physical checkpoints of a stopped database. All source reads hold its existing lock.

use crate::store::{self, Manifest};
use crate::verify::verify_locked;
use crate::{Error, Result, Verification};
use rustix::fs::{RenameFlags, renameat_with};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const MAX_COPY_BYTES: u64 = 512 * 1024 * 1024;
const MAX_RECEIPT_BYTES: u64 = 2048;
const RECEIPT: &str = "CHECKPOINT";
const DATA: &str = "data";
static STAGE_ID: AtomicU64 = AtomicU64::new(0);

/// Receipt for an independently usable checkpoint or its restored database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointInfo {
    /// Mutation sequence through which all data was copied.
    pub sequence: u64,
    /// Encoded size of the verified visible records.
    pub live_bytes: u64,
    /// Number of physical storage files, excluding the lock and receipt.
    pub files: usize,
    /// Total physical bytes copied across the manifest, WAL and runs.
    pub bytes: u64,
    /// Lowercase SHA-256 of the canonical receipt including every file digest.
    pub sha256: String,
}

/// Copy one complete existing database into a new, independently verified image.
/// An incomplete WAL tail, a live writer or an existing destination is an error.
pub fn create_checkpoint(
    source: impl AsRef<Path>,
    dest: impl AsRef<Path>,
) -> Result<CheckpointInfo> {
    transfer(source.as_ref(), dest.as_ref(), Operation::Backup)
}

/// Restore an internally verified image into a new database directory.
pub fn restore_checkpoint(
    image: impl AsRef<Path>,
    dest: impl AsRef<Path>,
) -> Result<CheckpointInfo> {
    transfer(image.as_ref(), dest.as_ref(), Operation::Restore(None))
}

/// Restore only if the image also matches a separately retained SHA-256 receipt.
pub fn restore_checkpoint_verified(
    image: impl AsRef<Path>,
    dest: impl AsRef<Path>,
    expected_sha256: &str,
) -> Result<CheckpointInfo> {
    if expected_sha256.len() != 64
        || !expected_sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error::Invalid(
            "expected a lowercase SHA-256 checkpoint receipt",
        ));
    }
    transfer(
        image.as_ref(),
        dest.as_ref(),
        Operation::Restore(Some(expected_sha256)),
    )
}

#[derive(Clone, Copy)]
enum Operation<'a> {
    Backup,
    Restore(Option<&'a str>),
}

fn private_dir(path: &Path) -> Result<()> {
    fs::DirBuilder::new().mode(0o700).create(path)?;
    Ok(())
}

/// A normal error cleans up only our unpublished staging directory. A killed
/// process can leave the sibling for an operator to inspect.
struct Stage(Option<PathBuf>);

impl Stage {
    fn create(parent: &Path, destination: &Path) -> Result<Self> {
        // Make the two basenames differ in a punctuation mark that case folding
        // and canonical Unicode normalization preserve. This holds before mkdir:
        // an unpublished stage must never become visible at the requested path.
        let name = destination.file_name().expect("resolved destination name");
        let separator = if name.as_encoded_bytes().contains(&b'+') {
            '-'
        } else {
            '+'
        };
        for _ in 0..64 {
            let id = STAGE_ID.fetch_add(1, Ordering::Relaxed);
            let p = parent.join(format!(
                ".shalewrit-stage-{}{separator}{id}",
                std::process::id()
            ));
            match private_dir(&p) {
                Ok(()) => return Ok(Self(Some(p))),
                Err(Error::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Limit("too many occupied staging names"))
    }

    fn path(&self) -> &Path {
        self.0.as_deref().expect("unpublished stage")
    }

    fn publish(mut self, dest: &Path) -> Result<()> {
        let parent = File::open(dest.parent().expect("resolved destination parent"))?;
        renameat_with(
            &parent,
            self.path().file_name().unwrap(),
            &parent,
            dest.file_name().unwrap(),
            RenameFlags::NOREPLACE,
        )
        .map_err(io::Error::from)?;
        self.0.take();
        crate::boundary("checkpoint-renamed");
        parent.sync_all().map_err(|error| {
            Error::Io(io::Error::new(
                error.kind(),
                format!("destination {dest:?} is visible, parent synchronization failed: {error}"),
            ))
        })?;
        Ok(())
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = fs::remove_dir_all(path);
        }
    }
}

fn destination(source: &Path, dest: &Path) -> Result<PathBuf> {
    let name = dest
        .file_name()
        .ok_or(Error::Invalid("destination must name a new directory"))?;
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    if parent.starts_with(source) {
        return Err(Error::Invalid("destination cannot be inside source"));
    }
    let full = parent.join(name);
    match fs::symlink_metadata(&full) {
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "checkpoint destination exists",
        )
        .into()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(full),
        Err(err) => Err(err.into()),
    }
}

fn only_members(dir: &Path, names: impl IntoIterator<Item = impl AsRef<OsStr>>) -> Result<()> {
    let mut expected: BTreeSet<_> = names
        .into_iter()
        .map(|name| name.as_ref().to_owned())
        .collect();
    for entry in fs::read_dir(dir)? {
        if !expected.remove(&entry?.file_name()) {
            return Err(Error::Corrupt("unexpected checkpoint member"));
        }
    }
    if !expected.is_empty() {
        return Err(Error::Corrupt("missing checkpoint member"));
    }
    Ok(())
}

fn members(manifest: &Manifest) -> Vec<String> {
    let mut names = vec![
        "MANIFEST".to_owned(),
        format!("wal-{:016x}", manifest.generation),
    ];
    names.extend(manifest.tables.iter().map(|id| format!("sst-{id:016x}")));
    names
}

fn size_bound(bytes: u64, previous: u64) -> Result<u64> {
    previous
        .checked_add(bytes)
        .filter(|&n| n <= MAX_COPY_BYTES)
        .ok_or(Error::Limit(
            "checkpoint exceeds 512 MiB physical file limit",
        ))
}

fn preflight(dir: &Path, names: &[String]) -> Result<()> {
    let mut total = 0;
    for name in names {
        total = size_bound(store::read_file(&dir.join(name))?.metadata()?.len(), total)?;
    }
    Ok(())
}

fn clean(report: &Verification) -> Result<()> {
    if report.incomplete_tail_bytes != 0 {
        return Err(Error::Corrupt("checkpoint requires a complete WAL tail"));
    }
    Ok(())
}

fn transfer(source: &Path, dest: &Path, op: Operation<'_>) -> Result<CheckpointInfo> {
    if !fs::symlink_metadata(source)?.is_dir() {
        return Err(Error::Invalid("source must be a directory"));
    }
    let source = source.canonicalize()?;
    let dest = destination(&source, dest)?;
    let src_data = match op {
        Operation::Backup => source.clone(),
        Operation::Restore(_) => source.join(DATA),
    };
    let _source_lock = store::lock_existing(&src_data)?;
    // Test physical lengths before the full scan of every SST block.
    let names = members(&Manifest::load(&src_data)?);
    preflight(&src_data, &names)?;
    let expected = if let Operation::Restore(digest) = op {
        only_members(&source, [RECEIPT, DATA])?;
        only_members(
            &src_data,
            names.iter().map(String::as_str).chain(["SHALELOCK"]),
        )?;
        if store::read_file(&src_data.join("SHALELOCK"))?
            .metadata()?
            .len()
            != 0
        {
            return Err(Error::Corrupt("unexpected checkpoint lock contents"));
        }
        let mut receipt = Vec::new();
        store::read_file(&source.join(RECEIPT))?
            .take(MAX_RECEIPT_BYTES + 1)
            .read_to_end(&mut receipt)?;
        if receipt.len() as u64 > MAX_RECEIPT_BYTES
            || digest.is_some_and(|d| d != hex_digest(&Sha256::digest(&receipt)))
        {
            return Err(Error::Corrupt(
                "checkpoint receipt size or expected SHA-256 mismatch",
            ));
        }
        Some(receipt)
    } else {
        None
    };
    let (_, report) = verify_locked(&src_data)?;
    clean(&report)?;

    let stage = Stage::create(dest.parent().unwrap(), &dest)?;
    let target = match op {
        Operation::Backup => {
            let data = stage.path().join(DATA);
            private_dir(&data)?;
            data
        }
        Operation::Restore(_) => stage.path().to_owned(),
    };
    store::create_file(&target.join("SHALELOCK"))?.sync_all()?;
    let (receipt, info) = inventory(&src_data, &names, &report, Some(&target))?;
    if expected.is_some_and(|old| old != receipt.as_bytes()) {
        return Err(Error::Corrupt("checkpoint contents differ from receipt"));
    }
    crate::boundary("checkpoint-copied");
    {
        let _dst_lock = store::lock_existing(&target)?;
        let (manifest, verified) = verify_locked(&target)?;
        clean(&verified)?;
        let (observed, _) = inventory(&target, &members(&manifest), &verified, None)?;
        if observed != receipt {
            return Err(Error::Corrupt("staged checkpoint differs from source"));
        }
    }
    if matches!(op, Operation::Backup) {
        let mut receipt_file = store::create_file(&stage.path().join(RECEIPT))?;
        receipt_file.write_all(receipt.as_bytes())?;
        receipt_file.sync_all()?;
        store::sync_dir(&target)?;
    }
    store::sync_dir(stage.path())?;
    crate::boundary("checkpoint-verified");
    stage.publish(&dest)?;
    Ok(info)
}

fn inventory(
    source: &Path,
    names: &[String],
    report: &Verification,
    dest: Option<&Path>,
) -> Result<(String, CheckpointInfo)> {
    let mut receipt = format!(
        "SHALCP01\nsequence {}\nlive_bytes {}\n",
        report.sequence, report.live_bytes
    );
    let mut bytes = 0u64;
    let mut buf = vec![0; 64 * 1024];
    for name in names {
        let mut input = store::read_file(&source.join(name))?;
        let length = input.metadata()?.len();
        bytes = size_bound(length, bytes)?;
        let mut output = dest
            .map(|dir| store::create_file(&dir.join(name)))
            .transpose()?;
        let mut hash = Sha256::new();
        let mut left = length;
        while left != 0 {
            let n = usize::try_from(left.min(buf.len() as u64)).unwrap();
            input.read_exact(&mut buf[..n])?;
            hash.update(&buf[..n]);
            if let Some(file) = &mut output {
                file.write_all(&buf[..n])?;
            }
            left -= n as u64;
        }
        if input.read(&mut buf[..1])? != 0 {
            return Err(Error::Corrupt("file grew during checkpoint"));
        }
        if let Some(file) = output {
            file.sync_all()?;
        }
        writeln!(
            &mut receipt,
            "{name} {length} {}",
            hex_digest(&hash.finalize())
        )
        .expect("string write");
    }
    let info = CheckpointInfo {
        sequence: report.sequence,
        live_bytes: report.live_bytes,
        files: names.len(),
        bytes,
        sha256: hex_digest(&Sha256::digest(receipt.as_bytes())),
    };
    Ok((receipt, info))
}

fn hex_digest(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut hex, "{byte:02x}").expect("string write");
    }
    hex
}

#[cfg(test)]
mod interrupted {
    use super::*;
    use crate::{Database, Options};
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    use std::sync::mpsc;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    // The child is a new process with stage counter zero. Exercise names that
    // could alias its staging directory on a case-insensitive filesystem.
    fn requested_destination(root: &Path, pid: u32, restore: bool) -> PathBuf {
        let separator = if restore { '+' } else { '-' };
        root.join(format!(".SHALEWRIT-STAGE-{pid}{separator}0"))
    }

    #[test]
    fn child() {
        if let Some(root) = std::env::var_os("SHALEWRIT_CHECKPOINT_TEST_ROOT") {
            let root = Path::new(&root);
            let restore = std::env::var_os("SHALEWRIT_CHECKPOINT_TEST_RESTORE").is_some();
            let dest = requested_destination(root, std::process::id(), restore);
            if restore {
                restore_checkpoint(root.join("image"), dest).unwrap();
            } else {
                create_checkpoint(root.join("source"), dest).unwrap();
            }
        }
    }

    #[test]
    fn killed_before_and_after_checkpoint_publication() -> Result<()> {
        for restore in [false, true] {
            for point in [
                "checkpoint-copied",
                "checkpoint-verified",
                "checkpoint-renamed",
            ] {
                let root = std::env::temp_dir().join(format!(
                    "shalewrit-kill-checkpoint-{}-{}",
                    std::process::id(),
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_nanos()
                ));
                private_dir(&root)?;
                let stage_cleanup = Stage(Some(root.clone()));
                let mut db = Database::open(root.join("source"), Options::default())?;
                db.put(b"item", b"preserved")?;
                drop(db);
                let receipt = create_checkpoint(root.join("source"), root.join("image"))?;
                let mut cmd = Command::new(std::env::current_exe()?);
                cmd.args(["--exact", "checkpoint::interrupted::child", "--nocapture"])
                    .env("SHALEWRIT_CRASH_POINT", point)
                    .env("SHALEWRIT_CHECKPOINT_TEST_ROOT", &root)
                    .env_remove("SHALEWRIT_CHECKPOINT_TEST_RESTORE")
                    .stdout(Stdio::null())
                    .stderr(Stdio::piped());
                if restore {
                    cmd.env("SHALEWRIT_CHECKPOINT_TEST_RESTORE", "1");
                }
                let mut child = cmd.spawn()?;
                let stderr = child.stderr.take().unwrap();
                let (sender, recver) = mpsc::channel();
                let monitor = std::thread::spawn(move || {
                    for line in BufReader::new(stderr)
                        .lines()
                        .map_while(std::result::Result::ok)
                    {
                        if line == format!("boundary={point}") {
                            let _ = sender.send(());
                            break;
                        }
                    }
                });
                let reached = recver.recv_timeout(Duration::from_secs(10));
                let _ = child.kill();
                let status = child.wait()?;
                monitor.join().unwrap();
                assert!(reached.is_ok() && !status.success(), "{point}");
                let dest = requested_destination(&root, child.id(), restore);
                if point != "checkpoint-renamed" {
                    assert!(!dest.exists());
                    if restore {
                        restore_checkpoint_verified(root.join("image"), &dest, &receipt.sha256)?;
                    } else {
                        create_checkpoint(root.join("source"), &dest)?;
                    }
                }
                let output = if restore {
                    dest
                } else {
                    let output = root.join("recovered");
                    restore_checkpoint_verified(dest, &output, &receipt.sha256)?;
                    output
                };
                assert_eq!(
                    Database::open(output, Options::default())?
                        .get(b"item")?
                        .as_deref(),
                    Some(b"preserved".as_slice())
                );
                assert_eq!(
                    crate::verify_directory(root.join("source"))?.sequence,
                    receipt.sequence
                );
                drop(stage_cleanup);
            }
        }
        Ok(())
    }
}
