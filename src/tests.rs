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
        kill_at_boundary(&scratch.db(), point, "tests::crash_child")?;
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

#[test]
fn batch_validation_snapshots_and_sequence_guard() -> Result<()> {
    let scratch = Scratch::new("batch");
    let mut db = Database::open(scratch.db(), settings())?;
    db.put(b"stock", b"four")?;
    let frozen = db.snapshot()?;
    let group = [
        Mutation::Put(b"stock", b"three"),
        Mutation::Delete(b"stock"),
        Mutation::Put(b"stock", b"two"),
        Mutation::Put(b"empty", b""),
    ];
    let bad = [Mutation::Delete(b"stock"), Mutation::Put(b"", b"invalid")];
    assert!(matches!(db.write_batch(&bad), Err(Error::Invalid(_))));
    assert_eq!(db.sequence()?, 1);
    let large = vec![0; MAX_VALUE];
    assert!(matches!(
        db.write_batch(&[Mutation::Put(b"x", &large); 17]),
        Err(Error::Limit(_))
    ));
    assert!(matches!(
        db.write_batch(&[Mutation::Delete(b"x"); MAX_BATCH_OPS + 1]),
        Err(Error::Invalid(_))
    ));
    assert_eq!(
        db.write_batch_at(1, &group)?,
        BatchReceipt {
            first_sequence: 2,
            last_sequence: 5
        }
    );
    assert_eq!(frozen.get(b"stock")?.as_deref(), Some(b"four".as_slice()));
    assert_eq!(frozen.get(b"empty")?, None);
    assert_eq!(db.get(b"empty")?, Some(Vec::new()));
    assert_eq!(db.get(b"stock")?.as_deref(), Some(b"two".as_slice()));
    assert!(matches!(
        db.write_batch_at(1, &group),
        Err(Error::Conflict {
            expected: 1,
            actual: 5
        })
    ));
    drop(db);
    let db = Database::open(scratch.db(), settings())?;
    assert_eq!(db.sequence()?, 5);
    assert_eq!(db.inspect()?.live_bytes, 27); // two row headers, two five-byte keys and a three-byte value
    Ok(())
}

#[test]
fn long_mixed_batches_match_reference() -> Result<()> {
    let scratch = Scratch::new("model-batch");
    let mut db = Database::open(scratch.db(), settings())?;
    let mut state = BTreeMap::new();
    let mut seed = 912372_u64;
    let mut seq = 0;
    for round in 0..320 {
        let mut input = vec![];
        for index in 0..32 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let key = ((seed >> 32) % 521).to_be_bytes().to_vec();
            let value =
                (!seed.is_multiple_of(7)).then(|| (index as u64 ^ seed).to_be_bytes().to_vec());
            input.push((key, value));
        }
        let commands: Vec<_> = input
            .iter()
            .map(|(k, v)| match v {
                Some(v) => Mutation::Put(k, v),
                None => Mutation::Delete(k),
            })
            .collect();
        seq = db.write_batch_at(seq, &commands)?.last_sequence;
        for (k, v) in input {
            if let Some(v) = v {
                state.insert(k, v);
            } else {
                state.remove(&k);
            }
        }
        if round % 23 == 0 {
            drop(db);
            db = Database::open(scratch.db(), settings())?;
            assert_eq!(
                db.scan(b"", None, MAX_SCAN)?,
                state.clone().into_iter().collect::<Vec<_>>()
            );
        }
    }
    assert_eq!(seq, 10240);
    assert_eq!(
        db.scan(b"", None, MAX_SCAN)?,
        state.into_iter().collect::<Vec<_>>()
    );
    Ok(())
}

fn kill_at_boundary(root: &Path, point: &str, test_name: &str) -> Result<()> {
    let mut child = Command::new(std::env::current_exe()?)
        .args(["--exact", test_name, "--nocapture"])
        .env("SHALEWRIT_CRASH_DATABASE", root)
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
    Ok(())
}

#[test]
fn batch_kill_child() -> Result<()> {
    let Ok(root) = std::env::var("SHALEWRIT_CRASH_DATABASE") else {
        return Ok(());
    };
    let mut db = Database::open(root, Options::default())?;
    db.write_batch_at(
        4,
        &[
            Mutation::Delete(b"old"),
            Mutation::Put(b"new", b"one"),
            Mutation::Put(b"new", b"two"),
        ],
    )?;
    boundary("after-batch-ack");
    panic!("missing worker barrier");
}

#[test]
fn killed_batch_exposes_one_complete_generation() -> Result<()> {
    for (point, committed) in [
        ("table-synced", false),
        ("next-wal-synced", false),
        ("files-dir-synced", false),
        ("manifest-synced", false),
        ("manifest-renamed", true),
        ("manifest-dir-synced", true),
        ("files-retired", true),
        ("after-batch-ack", true),
    ] {
        let tmp = Scratch::new(point);
        let root = tmp.db();
        let mut db = Database::open(&root, Options::default())?;
        db.put(b"old", b"value")?;
        db.put(b"always", b"first")?;
        db.flush()?;
        db.put(b"always", b"second")?;
        db.put(b"pending", b"wal")?;
        drop(db);
        kill_at_boundary(&root, point, "tests::batch_kill_child")?;
        let mut db = Database::open(&root, Options::default())?;
        assert_eq!(db.sequence()?, if committed { 7 } else { 4 }, "{point}");
        assert_eq!(
            db.get(b"always")?.as_deref(),
            Some(b"second".as_slice()),
            "{point}"
        );
        assert_eq!(
            db.get(b"pending")?.as_deref(),
            Some(b"wal".as_slice()),
            "{point}"
        );
        assert_eq!(
            db.get(b"new")?.as_deref(),
            committed.then_some(b"two".as_slice()),
            "{point}"
        );
        assert_eq!(
            db.get(b"old")?.as_deref(),
            (!committed).then_some(b"value".as_slice()),
            "{point}"
        );
        let retry = db.write_batch_at(
            4,
            &[
                Mutation::Delete(b"old"),
                Mutation::Put(b"new", b"one"),
                Mutation::Put(b"new", b"two"),
            ],
        );
        if committed {
            assert!(matches!(retry, Err(Error::Conflict { actual: 7, .. })));
        } else {
            assert_eq!(retry?.last_sequence, 7);
        }
    }
    Ok(())
}
