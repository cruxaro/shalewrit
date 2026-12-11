use shalewrit::{Database, Options, Pair};
use std::collections::BTreeMap;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::Instant;

const VALUE_BYTES: usize = 256;
type Key = [u8; 8];
type Model = BTreeMap<Key, Vec<u8>>;
struct Op {
    key: Key,
    value: Option<Vec<u8>>,
}

unsafe extern "C" {
    fn bench_open(path: *const c_char) -> *mut c_void;
    fn bench_close(db: *mut c_void);
    fn bench_begin(db: *mut c_void);
    fn bench_commit(db: *mut c_void);
    fn bench_put(db: *mut c_void, key: *const u8, value: *const u8, n: c_int);
    fn bench_del(db: *mut c_void, key: *const u8);
    fn bench_get(db: *mut c_void, key: *const u8, out: *mut u8, n: c_int) -> c_int;
    fn bench_scan(
        db: *mut c_void,
        start: *const u8,
        end: *const u8,
        cap: c_int,
        emit: extern "C" fn(*mut c_void, *const u8, *const u8, c_int),
        ctx: *mut c_void,
    );
    fn bench_checkpoint(db: *mut c_void);
    fn bench_compact(db: *mut c_void);
    fn bench_sqlite_version() -> *const c_char;
    fn bench_rss() -> u64;
    fn bench_io(read_bytes: *mut u64, write_bytes: *mut u64) -> c_int;
}

struct Sqlite(*mut c_void);
impl Drop for Sqlite {
    fn drop(&mut self) {
        unsafe { bench_close(self.0) }
    }
}
extern "C" fn emit(ctx: *mut c_void, key: *const u8, value: *const u8, n: c_int) {
    // The caller retains the Vec during this synchronous call. SQLite owns its column data until step/reset.
    unsafe {
        let output = &mut *ctx.cast::<Vec<Pair>>();
        output.push((
            std::slice::from_raw_parts(key, 8).to_vec(),
            std::slice::from_raw_parts(value, n as usize).to_vec(),
        ));
    }
}

// Each trial holds one engine on the stack and switches only between processes.
#[allow(clippy::large_enum_variant)]
enum Engine {
    Shale(Database),
    Sql(Sqlite),
}
impl Engine {
    fn open(kind: &str, path: &Path) -> Self {
        match kind {
            "shalewrit" => Self::Shale(Database::open(path, Options::default()).unwrap()),
            "sqlite" => {
                let filename =
                    CString::new(path.join("kv.sqlite").as_os_str().as_encoded_bytes()).unwrap();
                Self::Sql(Sqlite(unsafe { bench_open(filename.as_ptr()) }))
            }
            _ => panic!("unknown engine"),
        }
    }
    fn write(&mut self, ops: &[Op]) {
        match self {
            Self::Shale(db) if ops.len() == 1 => {
                let op = &ops[0];
                if let Some(val) = &op.value {
                    db.put(&op.key, val).unwrap();
                } else {
                    db.delete(&op.key).unwrap();
                }
            }
            #[cfg(feature = "atomic")]
            Self::Shale(db) => {
                let batch: Vec<_> = ops
                    .iter()
                    .map(|o| match &o.value {
                        Some(v) => shalewrit::Mutation::Put(&o.key, v),
                        None => shalewrit::Mutation::Delete(&o.key),
                    })
                    .collect();
                db.write_batch(&batch).unwrap();
            }
            #[cfg(not(feature = "atomic"))]
            Self::Shale(_) => panic!("v0.1.0 has no atomic write batches"),
            Self::Sql(Sqlite(db)) => unsafe {
                if ops.len() > 1 {
                    bench_begin(*db);
                }
                for op in ops {
                    if let Some(v) = &op.value {
                        bench_put(*db, op.key.as_ptr(), v.as_ptr(), v.len() as i32);
                    } else {
                        bench_del(*db, op.key.as_ptr());
                    }
                }
                if ops.len() > 1 {
                    bench_commit(*db);
                }
            },
        }
    }
    fn get(&self, key: &Key) -> Option<Vec<u8>> {
        match self {
            Self::Shale(db) => db.get(key).unwrap(),
            Self::Sql(Sqlite(db)) => {
                let mut dst = Vec::with_capacity(VALUE_BYTES);
                unsafe {
                    if bench_get(*db, key.as_ptr(), dst.as_mut_ptr(), VALUE_BYTES as i32) == 0 {
                        return None;
                    }
                    dst.set_len(VALUE_BYTES);
                }
                Some(dst)
            }
        }
    }
    fn scan(&self, start: &Key, end: &Key, cap: usize) -> Vec<Pair> {
        match self {
            Self::Shale(db) => db.scan(start, Some(end), cap).unwrap(),
            Self::Sql(Sqlite(db)) => {
                let mut result = Vec::new();
                unsafe {
                    bench_scan(
                        *db,
                        start.as_ptr(),
                        end.as_ptr(),
                        cap as i32,
                        emit,
                        (&mut result as *mut Vec<Pair>).cast(),
                    )
                }
                result
            }
        }
    }
    fn checkpoint(&mut self) {
        match self {
            Self::Shale(db) => db.flush().unwrap(),
            Self::Sql(Sqlite(db)) => unsafe { bench_checkpoint(*db) },
        }
    }
    fn compact(&mut self) {
        match self {
            Self::Shale(db) => db.compact().unwrap(),
            Self::Sql(Sqlite(db)) => unsafe { bench_compact(*db) },
        }
    }
}
fn key(i: usize) -> Key {
    (i as u64).to_be_bytes()
}
fn payload(i: usize, version: usize) -> Vec<u8> {
    let mut state = (i as u64 + 1) ^ ((version as u64 + 1) << 48);
    (0..VALUE_BYTES)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}
fn expected(model: &Model, start: Key, end: Key, cap: usize) -> Vec<Pair> {
    model
        .range(start..end)
        .take(cap)
        .map(|(k, v)| (k.to_vec(), v.clone()))
        .collect()
}
fn validate(db: &Engine, model: &Model, n: usize) {
    let mut all = Vec::new();
    let mut lo = 0;
    while lo < n {
        let high = (lo + 128).min(n);
        all.extend(db.scan(&key(lo), &key(high), 128));
        lo = high;
    }
    assert_eq!(all, expected(model, key(0), key(n), usize::MAX));
    for i in 0..n {
        assert_eq!(db.get(&key(i)).as_ref(), model.get(&key(i)));
    }
}
fn directory_bytes(path: &Path) -> (u64, u64) {
    let mut sum = (0, 0);
    for item in fs::read_dir(path).unwrap() {
        let m = item.unwrap().metadata().unwrap();
        assert!(m.is_file());
        sum.0 += m.len();
        sum.1 += m.blocks() * 512;
    }
    sum
}
fn disk_io() -> Option<(u64, u64)> {
    let (mut r, mut w) = (0, 0);
    (unsafe { bench_io(&mut r, &mut w) } == 1).then_some((r, w))
}
struct Measurements {
    ops: Vec<(&'static str, u128)>,
    sizes: Vec<SizeSample>,
}
struct SizeSample {
    phase: &'static str,
    logical: u64,
    length: u64,
    allocated: u64,
    io: Option<(u64, u64)>,
}
impl Measurements {
    fn sample<T>(&mut self, phase: &'static str, f: impl FnOnce() -> T) -> T {
        let begin = Instant::now();
        let result = f();
        let ns = begin.elapsed().as_nanos();
        self.ops.push((phase, ns));
        result
    }
    fn size(&mut self, label: &'static str, dir: &Path, model: &Model) {
        let (length, allocated) = directory_bytes(dir);
        let logical = model.iter().map(|(k, v)| (k.len() + v.len()) as u64).sum();
        self.sizes.push(SizeSample {
            phase: label,
            logical,
            length,
            allocated,
            io: disk_io(),
        });
    }
}
fn write_phase(
    db: &mut Engine,
    model: &mut Model,
    metrics: &mut Measurements,
    phase: &'static str,
    ops: Vec<Op>,
    batch: usize,
) {
    for group in ops.chunks(batch) {
        metrics.sample(phase, || db.write(group));
        for o in group {
            if let Some(v) = &o.value {
                model.insert(o.key, v.clone());
            } else {
                model.remove(&o.key);
            }
        }
    }
}
fn main() {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(
        args.len(),
        5,
        "driver ENGINE ROWS BATCH EXISTING_EMPTY_OUTPUT_DIR"
    );
    let kind = &args[1];
    let n: usize = args[2].parse().unwrap();
    let batch: usize = args[3].parse().unwrap();
    assert!((128..=65_536).contains(&n) && n.is_power_of_two() && [1, 16].contains(&batch));
    let out = Path::new(&args[4]);
    let root = out.join("db");
    fs::create_dir(&root).unwrap();
    let mut model = Model::new();
    let mut m = Measurements {
        ops: Vec::new(),
        sizes: Vec::new(),
    };
    let mut db = Engine::open(kind, &root);
    m.size("empty", &root, &model);
    let inserts = (0..n)
        .map(|i| Op {
            key: key(i),
            value: Some(payload(i, 0)),
        })
        .collect();
    write_phase(&mut db, &mut model, &mut m, "load", inserts, batch);
    m.size("loaded", &root, &model);
    m.sample("load_checkpoint", || db.checkpoint());
    m.size("checkpointed", &root, &model);
    for i in 0..128 {
        let k = key((i * 71) % (n + n / 4));
        assert_eq!(db.get(&k).as_ref(), model.get(&k));
    }
    for i in 0..32 {
        let lo = (i * 67) % (n - 32);
        assert_eq!(
            db.scan(&key(lo), &key(lo + 32), 16),
            expected(&model, key(lo), key(lo + 32), 16)
        );
    }
    let mut point_hits = 0;
    for i in 0..n * 2 {
        let k = key((i * 1543 + 17) % (n + n / 4));
        let found = m.sample("point", || db.get(&k));
        point_hits += usize::from(found.is_some());
        assert_eq!(found.as_ref(), model.get(&k));
    }
    for i in 0..256 {
        let lo = (i * 37) % (n - 32);
        let rows = m.sample("range16", || db.scan(&key(lo), &key(lo + 32), 16));
        assert_eq!(rows, expected(&model, key(lo), key(lo + 32), 16));
    }
    let mix = (0..n / 2)
        .map(|i| {
            let target = (i * 67) % n;
            Op {
                key: key(target),
                value: (i % 4 != 3).then(|| payload(target, 1)),
            }
        })
        .collect();
    write_phase(&mut db, &mut model, &mut m, "mixed", mix, batch);
    m.size("mixed", &root, &model);
    m.sample("maintenance", || db.compact());
    m.size("maintained", &root, &model);
    validate(&db, &model, n);
    drop(db);
    let db = m.sample("reopen", || Engine::open(kind, &root));
    validate(&db, &model, n);
    drop(db);
    m.size("closed", &root, &model);
    assert_eq!(model.len(), n - n / 8);
    let mut raw = BufWriter::new(File::create(out.join("latencies.tsv")).unwrap());
    writeln!(raw, "phase\tns").unwrap();
    for (phase, ns) in m.ops {
        writeln!(raw, "{phase}\t{ns}").unwrap();
    }
    let mut sizes = File::create(out.join("bytes.tsv")).unwrap();
    writeln!(
        sizes,
        "phase\tuser_live_bytes\tfile_lengths\tallocated_bytes\tprocess_io_read\tprocess_io_written"
    )
    .unwrap();
    for sample in m.sizes {
        let (r, w) = sample
            .io
            .map(|(r, w)| (r.to_string(), w.to_string()))
            .unwrap_or(("NA".into(), "NA".into()));
        writeln!(
            sizes,
            "{}\t{}\t{}\t{}\t{r}\t{w}",
            sample.phase, sample.logical, sample.length, sample.allocated
        )
        .unwrap();
    }
    let version = unsafe { CStr::from_ptr(bench_sqlite_version()) }
        .to_str()
        .unwrap();
    println!(
        "engine={kind}\nrows={n}\nbatch={batch}\nhits={point_hits}\npoint_reads={}\nranges=256\nrange_limit=16\nmixed_updates={}\nmixed_deletes={}\nverified_live={}\npeak_rss_bytes={}\nsqlite_version={version}",
        2 * n,
        3 * n / 8,
        n / 8,
        model.len(),
        unsafe { bench_rss() }
    );
}
