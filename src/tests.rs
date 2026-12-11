use super::*;
use std::fs;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("shalewrit-{label}-{}-{now}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn db(&self) -> PathBuf {
        self.0.join("db")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn settings() -> Options {
    Options {
        durability: Durability::Buffered,
        flush_bytes: 900,
        cache_blocks: 2,
    }
}

fn expected(model: &BTreeMap<Vec<u8>, Vec<u8>>, start: &[u8], end: &[u8], n: usize) -> Vec<Pair> {
    model
        .iter()
        .filter(|(key, _)| start <= key.as_slice() && key.as_slice() < end)
        .take(n)
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

#[test]
fn differential_mutations_ranges_reopens_and_snapshots() -> Result<()> {
    let scratch = Scratch::new("oracle");
    let mut database = Database::open(scratch.db(), settings())?;
    let mut model = BTreeMap::new();
    let mut random = 281_572_487_u64;
    let mut sample = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random
    };
    let mut snapshots = Vec::new();
    for i in 0..900 {
        let key = vec![(sample() % 88) as u8, (sample() % 3) as u8];
        match sample() % 10 {
            0..=2 => {
                database.delete(&key)?;
                model.remove(&key);
            }
            3..=6 => {
                let mut value = sample().to_be_bytes().repeat((sample() % 5) as usize);
                value.extend(i64::from(i).to_le_bytes());
                database.put(&key, &value)?;
                model.insert(key.clone(), value);
            }
            7 => database.flush()?,
            8 => database.compact()?,
            _ => {
                drop(database);
                database = Database::open(scratch.db(), settings())?;
            }
        }
        assert_eq!(database.get(&key)?.as_ref(), model.get(&key));
        let start = [(sample() % 44) as u8];
        let end = [44 + (sample() % 44) as u8];
        assert_eq!(
            database.scan(&start, Some(&end), 13)?,
            expected(&model, &start, &end, 13)
        );
        if i % 197 == 0 {
            snapshots.push((database.snapshot()?, model.clone()));
        }
        for (view, frozen) in &snapshots {
            assert_eq!(
                view.scan(&[], None, MAX_SCAN)?,
                expected(frozen, &[], &[255], MAX_SCAN)
            );
        }
    }
    database.compact()?;
    let info = database.inspect()?;
    let expected_size = model
        .iter()
        .map(|(k, v)| 7 + k.len() + v.len())
        .sum::<usize>();
    assert_eq!(info.live_bytes, expected_size as u64);
    assert_eq!(info.runs.len(), 1);
    assert_eq!(info.runs[0].records, model.len());
    assert_eq!(info.runs[0].tombstones, 0);
    assert_eq!(info.wal_frames, 0);
    Ok(())
}

#[test]
fn newest_record_wins_and_cache_is_bounded() -> Result<()> {
    let scratch = Scratch::new("blocks");
    let options = Options {
        flush_bytes: MAX_FLUSH_BYTES,
        ..settings()
    };
    let mut database = Database::open(scratch.db(), options)?;
    let payload = vec![0xf1; MAX_VALUE];
    for key in 1..=6 {
        database.put(&[key], &payload)?;
    }
    database.flush()?;
    let original = database.snapshot()?;
    database.delete(&[3])?;
    database.flush()?;
    database.put(&[1], b"")?;
    database.compact()?;
    assert_eq!(
        database
            .scan(&[1], Some(&[5]), 10)?
            .iter()
            .map(|(k, _)| k[0])
            .collect::<Vec<_>>(),
        [1, 2, 4]
    );
    assert_eq!(database.get(&[1])?, Some(Vec::new()));
    assert_eq!(database.get(&[3])?, None);
    assert_eq!(original.get(&[3])?, Some(payload));
    assert!(original.scan(&[4], Some(&[4]), 2)?.is_empty());
    let info = database.inspect()?;
    assert!(info.runs[0].blocks > options.cache_blocks);
    assert_eq!(info.cached_blocks, options.cache_blocks);
    Ok(())
}

#[test]
fn rejects_complete_wal_corruption_and_repairs_only_partial_tail() -> Result<()> {
    let scratch = Scratch::new("tail");
    let root = scratch.db();
    let mut database = Database::open(&root, Options::default())?;
    database.put(b"first", b"committed")?;
    database.put(b"last", b"complete only with checksum")?;
    let wal_path = store::path(&root, Kind::Wal, 1);
    let full = fs::read(&wal_path)?;
    drop(database);
    let mut prefix = format::FILE_HEADER as usize;
    let mut frames = &full[prefix..];
    prefix += format::FRAME_HEADER + format::strict_frame(&mut frames, format::MAX_ROW + 8)?.len();
    for len in prefix..full.len() {
        fs::write(&wal_path, &full[..len])?;
        let database = Database::open(&root, Options::default())?;
        assert_eq!(database.get(b"first")?, Some(b"committed".to_vec()));
        assert_eq!(database.get(b"last")?, None);
        assert_eq!(
            database.inspect()?.recovered_tail_bytes,
            (len - prefix) as u64
        );
        assert_eq!(fs::metadata(&wal_path)?.len(), prefix as u64);
    }
    let mut corrupt = full;
    *corrupt.last_mut().unwrap() ^= 1;
    fs::write(&wal_path, &corrupt)?;
    assert!(matches!(
        Database::open(&root, Options::default()),
        Err(Error::Corrupt(_))
    ));
    assert_eq!(fs::read(&wal_path)?, corrupt);
    Ok(())
}

#[test]
fn validates_new_runs_before_retiring_recovery_evidence() -> Result<()> {
    let scratch = Scratch::new("corrupt");
    let root = scratch.db();
    let mut database = Database::open(&root, settings())?;
    database.put(b"record", b"payload")?;
    database.flush()?;
    drop(database);
    let path = store::path(&root, Kind::Table, 2);
    let mut file = fs::OpenOptions::new().write(true).open(path)?;
    file.seek(SeekFrom::Start(
        format::FILE_HEADER + format::FRAME_HEADER as u64,
    ))?;
    file.write_all(&[0xff])?;
    drop(file);
    let database = Database::open(&root, settings())?;
    assert!(matches!(database.get(b"record"), Err(Error::Corrupt(_))));
    assert!(matches!(database.inspect(), Err(Error::Corrupt(_))));
    drop(database);
    let obsolete = store::path(&root, Kind::Wal, 1);
    store::create_file(&obsolete)?;
    assert!(matches!(
        Database::open(&root, settings()),
        Err(Error::Corrupt(_))
    ));
    assert!(obsolete.exists());
    Ok(())
}

#[test]
fn directory_and_snapshot_limits_and_lock() -> Result<()> {
    use std::os::unix::fs::symlink;
    let scratch = Scratch::new("scope");
    let database = Database::open(scratch.db(), settings())?;
    assert!(matches!(
        Database::open(scratch.db(), settings()),
        Err(Error::Busy)
    ));
    let snapshots = (0..MAX_SNAPSHOTS)
        .map(|_| database.snapshot())
        .collect::<Result<Vec<_>>>()?;
    assert!(matches!(database.snapshot(), Err(Error::Limit(_))));
    drop(snapshots);
    database.snapshot()?;
    let link = scratch.0.join("link");
    symlink(scratch.db(), &link)?;
    assert!(matches!(
        Database::open(link, settings()),
        Err(Error::Invalid(_))
    ));
    drop(database);
    let orphan = store::path(&scratch.db(), Kind::Wal, 2);
    symlink(scratch.db().join("SHALELOCK"), orphan)?;
    assert!(matches!(
        Database::open(scratch.db(), settings()),
        Err(Error::Invalid(_))
    ));
    Ok(())
}

#[test]
fn crash_child() -> Result<()> {
    let Ok(root) = std::env::var("SHALEWRIT_CRASH_DATABASE") else {
        return Ok(());
    };
    let mut database = Database::open(root, Options::default())?;
    let point = std::env::var("SHALEWRIT_CRASH_POINT").unwrap();
    if point.starts_with("wal-") {
        database.put(b"unacknowledged", b"written")?;
    } else if point == "after-ack" {
        assert_eq!(database.put(b"acknowledged", b"durable")?, 4);
        boundary("after-ack");
    } else {
        database.compact()?;
    }
    panic!("child did not stop at expected boundary");
}

#[test]
fn anchored_path_child() -> Result<()> {
    let Ok(root) = std::env::var("SHALEWRIT_CWD_TEST") else {
        return Ok(());
    };
    let root = PathBuf::from(root);
    let owner = root.join("owner");
    let other = root.join("other");
    fs::create_dir(&owner)?;
    fs::create_dir(&other)?;
    std::env::set_current_dir(&owner)?;
    let mut database = Database::open("store", settings())?;
    database.put(b"owner", b"first")?;
    std::env::set_current_dir(&other)?;
    let mut unrelated = Database::open("store", settings())?;
    unrelated.put(b"other", b"second")?;
    database.flush()?;
    assert_eq!(unrelated.get(b"owner")?, None);
    drop(unrelated);
    drop(database);
    let database = Database::open(owner.join("store"), settings())?;
    assert_eq!(database.get(b"owner")?, Some(b"first".to_vec()));
    assert_eq!(database.inspect()?.wal_frames, 0);
    Ok(())
}

#[test]
fn flush_uses_original_directory_after_cwd_changes() -> Result<()> {
    let scratch = Scratch::new("cwd");
    let output = Command::new(std::env::current_exe()?)
        .args(["--exact", "tests::anchored_path_child", "--nocapture"])
        .env("SHALEWRIT_CWD_TEST", &scratch.0)
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    Ok(())
}

#[test]
fn killed_writers_preserve_acknowledged_state() -> Result<()> {
    const POINTS: &[&str] = &[
        "wal-written",
        "wal-synced",
        "after-ack",
        "table-synced",
        "next-wal-synced",
        "files-dir-synced",
        "manifest-synced",
        "manifest-renamed",
        "manifest-dir-synced",
        "files-retired",
    ];
    for point in POINTS {
        let scratch = Scratch::new(point);
        let mut database = Database::open(scratch.db(), Options::default())?;
        database.put(b"remove", b"old")?;
        database.flush()?;
        database.delete(b"remove")?;
        database.put(b"keep", b"new")?;
        drop(database);
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "tests::crash_child", "--nocapture"])
            .env("SHALEWRIT_CRASH_DATABASE", scratch.db())
            .env("SHALEWRIT_CRASH_POINT", point)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let stderr = child.stderr.take().unwrap();
        let (send, recv) = mpsc::channel();
        let monitor = std::thread::spawn(move || {
            for line in BufReader::new(stderr)
                .lines()
                .map_while(std::result::Result::ok)
            {
                if line.starts_with("boundary=") {
                    let _ = send.send(line);
                    break;
                }
            }
        });
        let observed = recv.recv_timeout(Duration::from_secs(5));
        let _ = child.kill();
        assert!(!child.wait()?.success());
        monitor.join().unwrap();
        assert_eq!(observed.unwrap(), format!("boundary={point}"));
        let database = Database::open(scratch.db(), Options::default())?;
        assert_eq!(database.get(b"remove")?, None, "{point}");
        assert_eq!(database.get(b"keep")?, Some(b"new".to_vec()), "{point}");
        if *point == "after-ack" {
            assert_eq!(database.get(b"acknowledged")?, Some(b"durable".to_vec()));
        }
        database.inspect()?;
    }
    Ok(())
}
