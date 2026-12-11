use shalewrit::{
    Database, Error, Options, Result, create_checkpoint, restore_checkpoint,
    restore_checkpoint_verified, verify_directory,
};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{MetadataExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "shalewrit-checkpoint-test-{}-{id}-{time}",
            std::process::id()
        ));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn wal(root: &Path) -> PathBuf {
    fs::read_dir(root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.file_name().unwrap().to_string_lossy().starts_with("wal-"))
        .unwrap()
}

#[test]
fn restored_checkpoint_preserves_sequence_runs_wal_and_empty_values() -> Result<()> {
    let scratch = Scratch::new();
    let (src, img, dest) = (
        scratch.path("source"),
        scratch.path("image"),
        scratch.path("restored"),
    );
    let mut db = Database::open(&src, Options::default())?;
    db.put(b"deleted", b"old")?;
    db.put(b"mutable", b"old")?;
    db.flush()?;
    db.delete(b"deleted")?;
    db.put(&[0, 0xff], b"")?;
    let seq = db.put(b"mutable", b"new")?;
    assert!(matches!(create_checkpoint(&src, &img), Err(Error::Busy)));
    assert!(!img.exists());
    drop(db);
    let expected = verify_directory(&src)?;
    let info = create_checkpoint(&src, &img)?;
    assert_eq!(info.sequence, seq);
    assert_eq!(info.live_bytes, expected.live_bytes);
    assert_eq!(info.files, 3);
    assert_eq!(info.sha256.len(), 64);
    assert!(info.bytes > 0);
    assert_ne!(
        fs::metadata(wal(&src))?.ino(),
        fs::metadata(wal(&img.join("data")))?.ino()
    );
    let mut db = Database::open(&src, Options::default())?;
    db.put(b"mutable", b"changed after checkpoint")?;
    db.compact()?;
    assert_eq!(
        restore_checkpoint_verified(&img, &dest, &info.sha256)?,
        info
    );
    assert_eq!(verify_directory(&dest)?, expected);
    let mut restored = Database::open(&dest, Options::default())?;
    assert_eq!(
        restored.scan(&[], None, 10)?,
        vec![
            (vec![0, 255], vec![]),
            (b"mutable".to_vec(), b"new".to_vec())
        ]
    );
    assert_eq!(restored.put(b"separate", b"write")?, seq + 1);
    drop(restored);
    assert_eq!(
        Database::open(&dest, Options::default())?.get(b"separate")?,
        Some(b"write".to_vec())
    );
    assert_eq!(db.get(b"separate")?, None);
    Ok(())
}

#[test]
fn corrupted_or_substituted_image_never_publishes() -> Result<()> {
    let s = Scratch::new();
    let (a, b, img, dest) = (s.path("a"), s.path("b"), s.path("image"), s.path("dest"));
    for (p, value) in [(&a, b"one"), (&b, b"two")] {
        let mut db = Database::open(p, Options::default())?;
        db.put(b"key", value)?;
    }
    let receipt = create_checkpoint(&a, &img)?;
    assert!(restore_checkpoint_verified(&img, &dest, &"0".repeat(64)).is_err());
    assert!(!dest.exists());
    // A same-generation, checksummed WAL from another valid store still has
    // valid v01 structure and row lengths. Its digest binds it to this image.
    let image_wal = wal(&img.join("data"));
    let original = fs::read(&image_wal)?;
    fs::copy(wal(&b), &image_wal)?;
    assert_eq!(
        verify_directory(img.join("data"))?.live_bytes,
        receipt.live_bytes
    );
    assert!(matches!(
        restore_checkpoint(&img, &dest),
        Err(Error::Corrupt(_))
    ));
    assert!(!dest.exists());
    fs::write(&image_wal, original)?;
    fs::write(img.join("data/extra"), b"unlisted")?;
    assert!(restore_checkpoint(&img, &dest).is_err());
    fs::remove_file(img.join("data/extra"))?;
    let original = fs::read(img.join("CHECKPOINT"))?;
    fs::write(
        img.join("CHECKPOINT"),
        [original.as_slice(), b"extra\n"].concat(),
    )?;
    assert!(restore_checkpoint(&img, &dest).is_err());
    assert!(!dest.exists());
    fs::write(img.join("CHECKPOINT"), &original)?;
    assert_eq!(
        restore_checkpoint_verified(&img, &dest, &receipt.sha256)?,
        receipt
    );
    Ok(())
}

#[test]
fn partial_source_and_reserved_destinations_are_preserved() -> Result<()> {
    let s = Scratch::new();
    let (src, img, dest) = (s.path("source"), s.path("image"), s.path("occupied"));
    let mut db = Database::open(&src, Options::default())?;
    db.put(b"key", b"value")?;
    drop(db);
    assert!(create_checkpoint(&src, src.join("inside")).is_err());
    symlink(&src, s.path("source-link"))?;
    assert!(create_checkpoint(s.path("source-link"), &img).is_err());
    assert!(create_checkpoint(&src, s.path("source-link").join("nested")).is_err());
    fs::create_dir(&dest)?;
    fs::write(dest.join("keep"), b"original")?;
    assert!(create_checkpoint(&src, &dest).is_err());
    assert_eq!(fs::read(dest.join("keep"))?, b"original");
    create_checkpoint(&src, &img)?;
    assert!(restore_checkpoint(&img, &dest).is_err());
    assert!(restore_checkpoint(&img, img.join("inside")).is_err());
    let source_wal = wal(&src);
    OpenOptions::new()
        .append(true)
        .open(&source_wal)?
        .write_all(&[1, 2, 3])?;
    let before = fs::read(&source_wal)?;
    assert_eq!(verify_directory(&src)?.incomplete_tail_bytes, 3);
    assert!(matches!(
        create_checkpoint(&src, s.path("partial")),
        Err(Error::Corrupt(_))
    ));
    assert!(!s.path("partial").exists());
    assert_eq!(fs::read(&source_wal)?, before);
    assert!(restore_checkpoint(&img, s.path("another")).is_ok());
    Ok(())
}

#[test]
fn concurrent_publishers_use_no_replace() -> Result<()> {
    let s = Scratch::new();
    let src = s.path("source");
    drop(Database::open(&src, Options::default())?);
    let gate = Arc::new(Barrier::new(6));
    let mut workers = vec![];
    for _ in 0..6 {
        let (src, img, gate) = (src.clone(), s.path("image"), Arc::clone(&gate));
        workers.push(thread::spawn(move || {
            gate.wait();
            create_checkpoint(src, img)
        }));
    }
    let mut winners = 0;
    for w in workers {
        match w.join().unwrap() {
            Ok(_) => winners += 1,
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            other => panic!("unexpected publication outcome: {other:?}"),
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(
        restore_checkpoint(s.path("image"), s.path("restored"))?.sequence,
        0
    );
    Ok(())
}

#[test]
fn bounded_receipt_and_physical_size_checked_before_copy() -> Result<()> {
    let s = Scratch::new();
    let (db, image, dest) = (s.path("source"), s.path("image"), s.path("dest"));
    drop(Database::open(&db, Options::default())?);
    create_checkpoint(&db, &image)?;
    fs::write(image.join("CHECKPOINT"), vec![b'x'; 2049])?;
    assert!(matches!(
        restore_checkpoint(&image, &dest),
        Err(Error::Corrupt(_))
    ));
    assert!(!dest.exists());
    // set_len extends the test file sparsely. The size preflight must refuse
    // it before verification starts reading its contents or staging a copy.
    let f = OpenOptions::new().write(true).open(wal(&db))?;
    f.set_len(512 * 1024 * 1024)?;
    assert!(matches!(
        create_checkpoint(&db, &dest),
        Err(Error::Limit(_))
    ));
    assert!(!dest.exists());
    Ok(())
}

#[test]
fn equivalent_path_spellings_preserve_the_publication_boundary() -> Result<()> {
    let s = Scratch::new();
    let source = s.path("Catalog");
    drop(Database::open(&source, Options::default())?);
    let alias = s.path("CATALOG");
    if !alias.exists() {
        return Ok(()); // This filesystem treats these as distinct names.
    }
    assert_eq!(fs::metadata(&source)?.ino(), fs::metadata(&alias)?.ino());
    assert!(create_checkpoint(&source, alias.join("nested")).is_err());
    assert!(!source.join("nested").exists());

    let image = s.path("Archive");
    let receipt = create_checkpoint(&source, &image)?;
    assert!(
        restore_checkpoint_verified(&image, s.path("ARCHIVE/nested"), &receipt.sha256).is_err()
    );
    assert!(!image.join("nested").exists());

    // One fresh CLI process starts its stage counter at zero. Try the two
    // punctuation spellings under the exact PID used for the transfer.
    for separator in ["-", "+"] {
        let output = std::process::Command::new("sh")
            .arg("-c")
            .arg(r#"exec "$1" "$2" backup "$3/.SHALEWRIT-STAGE-$$${4}0""#)
            .arg("checkpoint-test")
            .arg(env!("CARGO_BIN_EXE_shalewrit"))
            .arg(&source)
            .arg(&s.0)
            .arg(separator)
            .output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains(&receipt.sha256));
    }
    Ok(())
}
