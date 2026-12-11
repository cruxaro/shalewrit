#![forbid(unsafe_code)]

mod batch_input;

use std::ffi::{OsStr, OsString};
use std::fmt::Write as _;
use std::io::{self, Read, Write};
use std::path::Path;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use shalewrit::{Database, Durability, Error, MAX_KEY, MAX_SCAN, MAX_VALUE, Options};

const HELP: &str = "Usage: shalewrit DATABASE COMMAND [ARGUMENTS]
  init                              Initialize or recover a directory
  put KEY VALUE [--buffered]         Write text or hex: bytes
  put-file KEY FILE [--buffered]     Write a bounded binary file
  get KEY                           Print a value as hex
  delete KEY [--buffered]           Append a tombstone
  scan [START [END [LIMIT]]]        Print hex pairs over [START, END)
  flush | compact | sync            Checkpoint, merge all runs, or sync the WAL
  batch EXPECTED FILE               Commit a checked tab-separated hex batch
  verify                            Audit without changing the source
  backup DEST                       Create an independently restorable checkpoint
  restore DEST SHA256               Restore this checkpoint to a new directory
  inspect                           Recover and describe physical storage
  bench ROWS [--buffered]            Measure a new database with 1..=10000 rows

Use an empty START or END argument to leave the corresponding bound open.
A missing key exits 1. Errors exit 2. A busy database exits 3. A stale batch exits 4.";

fn bytes(arg: &OsStr, max: usize) -> Result<Vec<u8>, Error> {
    let value = arg.to_str().ok_or(Error::Invalid("expected UTF-8"))?;
    if let Some(encoded) = value.strip_prefix("hex:") {
        if encoded.len() > max * 2
            || !encoded.len().is_multiple_of(2)
            || !encoded.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(Error::Invalid("invalid or oversized hex bytes"));
        }
        return encoded
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| {
                let pair = std::str::from_utf8(pair).expect("checked ASCII");
                u8::from_str_radix(pair, 16).map_err(|_| Error::Invalid("invalid hex bytes"))
            })
            .collect();
    }
    if value.len() > max {
        return Err(Error::Invalid("argument exceeds byte limit"));
    }
    Ok(value.as_bytes().to_vec())
}

fn hex(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut encoded, "{byte:02x}").unwrap();
    }
    encoded
}

fn number(arg: &OsStr) -> Result<usize, Error> {
    arg.to_str()
        .and_then(|value| value.parse().ok())
        .ok_or(Error::Invalid("expected a nonnegative integer"))
}

fn value_file(path: &OsStr) -> Result<Vec<u8>, Error> {
    let meta = std::fs::metadata(path)?;
    if !meta.is_file() || meta.len() > MAX_VALUE as u64 {
        return Err(Error::Invalid(
            "expected a regular value file up to 65536 bytes",
        ));
    }
    let mut value = Vec::new();
    std::fs::File::open(path)?
        .take((MAX_VALUE + 1) as u64)
        .read_to_end(&mut value)?;
    if value.len() > MAX_VALUE {
        return Err(Error::Invalid("value file exceeds 65536 bytes"));
    }
    Ok(value)
}

fn run(args: Vec<OsString>, out: &mut impl Write) -> Result<bool, Error> {
    match args.as_slice() {
        [arg] if arg == "--help" || arg == "-h" => {
            writeln!(out, "{HELP}")?;
            return Ok(true);
        }
        [arg] if arg == "--version" => {
            writeln!(out, "shalewrit {}", env!("CARGO_PKG_VERSION"))?;
            return Ok(true);
        }
        _ => {}
    }
    let [root, name, params @ ..] = args.as_slice() else {
        return Err(Error::Invalid(
            "expected DATABASE COMMAND; run shalewrit --help",
        ));
    };
    let root = Path::new(root);
    let name = name
        .to_str()
        .ok_or(Error::Invalid("expected UTF-8 command"))?;
    let (params, durability) = match params.split_last() {
        Some((flag, leading))
            if flag == "--buffered"
                && matches!(
                    (name, leading.len()),
                    ("put" | "put-file", 2) | ("bench" | "delete", 1)
                ) =>
        {
            (leading, Durability::Buffered)
        }
        _ => (params, Durability::Sync),
    };
    let options = Options {
        durability,
        ..Options::default()
    };
    let key = |arg: &OsString| bytes(arg, MAX_KEY);
    if let ("bench", [rows]) = (name, params) {
        return bench(root, number(rows)?, options, out).map(|()| true);
    }
    match (name, params) {
        ("verify", []) => {
            let report = shalewrit::verify_directory(root)?;
            writeln!(
                out,
                "sequence={} live_bytes={} valid_wal_bytes={} incomplete_tail_bytes={}",
                report.sequence,
                report.live_bytes,
                report.valid_wal_bytes,
                report.incomplete_tail_bytes
            )?;
            return Ok(true);
        }
        ("backup", [dest]) => {
            let receipt = shalewrit::create_checkpoint(root, Path::new(dest))?;
            writeln!(
                out,
                "sequence={} live_bytes={} files={} bytes={} sha256={}",
                receipt.sequence, receipt.live_bytes, receipt.files, receipt.bytes, receipt.sha256
            )?;
            return Ok(true);
        }
        ("restore", [dest, hash]) => {
            let pin = hash
                .to_str()
                .ok_or(Error::Invalid("expected checkpoint SHA-256"))?;
            let receipt = shalewrit::restore_checkpoint_verified(root, Path::new(dest), pin)?;
            writeln!(
                out,
                "sequence={} live_bytes={} sha256={}",
                receipt.sequence, receipt.live_bytes, receipt.sha256
            )?;
            return Ok(true);
        }
        ("batch", [sequence, path]) => {
            let expected = sequence
                .to_str()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or(Error::Invalid("expected unsigned mutation sequence"))?;
            let items = batch_input::load(path)?;
            if !root.join("MANIFEST").is_file() {
                return Err(Error::Invalid("missing database manifest"));
            }
            let mut db = Database::open(root, options)?;
            let ops: Vec<_> = items.iter().map(|i| i.mutation()).collect();
            let receipt = db.write_batch_at(expected, &ops)?;
            writeln!(
                out,
                "first_sequence={} last_sequence={}",
                receipt.first_sequence, receipt.last_sequence
            )?;
            return Ok(true);
        }
        _ => {}
    }
    let valid = matches!(
        (name, params),
        ("put" | "put-file", [_, _])
            | ("get" | "delete", [_])
            | ("init" | "flush" | "compact" | "sync" | "inspect", [])
    ) || (name == "scan" && params.len() <= 3);
    if !valid {
        return Err(Error::Invalid(
            "unknown command or arguments; run shalewrit --help",
        ));
    }
    if name != "init" && !root.join("MANIFEST").is_file() {
        return Err(Error::Invalid(
            "missing database manifest; run init for a new directory",
        ));
    }
    let mut db = Database::open(root, options)?;
    match (name, params) {
        ("init", []) => writeln!(out, "ready")?,
        ("put", [k, v]) => writeln!(out, "sequence={}", db.put(&key(k)?, &bytes(v, MAX_VALUE)?)?)?,
        ("put-file", [k, path]) => {
            writeln!(out, "sequence={}", db.put(&key(k)?, &value_file(path)?)?)?
        }
        ("get", [k]) => {
            let Some(value) = db.get(&key(k)?)? else {
                return Ok(false);
            };
            writeln!(out, "{}", hex(&value))?;
        }
        ("delete", [k]) => writeln!(out, "sequence={}", db.delete(&key(k)?)?)?,
        ("scan", params) => {
            let start = params.first().map(key).transpose()?.unwrap_or_default();
            let end = params
                .get(1)
                .map(key)
                .transpose()?
                .filter(|end| !end.is_empty());
            let limit = params
                .get(2)
                .map(|arg| number(arg))
                .transpose()?
                .unwrap_or(MAX_SCAN);
            for (key, value) in db.scan(&start, end.as_deref(), limit)? {
                writeln!(out, "{}\t{}", hex(&key), hex(&value))?;
            }
        }
        ("flush", []) => db.flush()?,
        ("compact", []) => db.compact()?,
        ("sync", []) => db.sync()?,
        ("inspect", []) => inspect(&db, out)?,
        _ => unreachable!(),
    }
    Ok(true)
}

fn inspect(db: &Database, out: &mut impl Write) -> Result<(), Error> {
    let info = db.inspect()?;
    writeln!(
        out,
        "generation={} checkpoint={} sequence={} live_bytes={}",
        info.generation, info.checkpoint, info.sequence, info.live_bytes
    )?;
    writeln!(
        out,
        "wal_bytes={} wal_frames={} repaired_tail_bytes={} memtable_keys={} cached_blocks={}",
        info.wal_bytes,
        info.wal_frames,
        info.recovered_tail_bytes,
        info.memtable_keys,
        info.cached_blocks
    )?;
    for run in info.runs {
        writeln!(
            out,
            "run={:016x} bytes={} blocks={} records={} tombstones={}",
            run.id, run.bytes, run.blocks, run.records, run.tombstones
        )?;
    }
    Ok(())
}

fn bench(path: &Path, rows: usize, options: Options, out: &mut impl Write) -> Result<(), Error> {
    if !(1..=10_000).contains(&rows) {
        return Err(Error::Invalid("benchmark rows must be 1..=10000"));
    }
    std::fs::create_dir(path)?;
    let mut database = Database::open(path, options)?;
    let payload = [0x83; 256];
    let mut writes = Vec::with_capacity(rows);
    let mut reads = Vec::with_capacity(rows);
    for i in 0..rows as u64 {
        let start = Instant::now();
        database.put(&i.to_be_bytes(), &payload)?;
        writes.push(start.elapsed());
    }
    let start = Instant::now();
    database.compact()?;
    let compact = start.elapsed();
    drop(database);
    let start = Instant::now();
    let database = Database::open(path, options)?;
    let reopen = start.elapsed();
    for i in (0..rows as u64).rev() {
        let start = Instant::now();
        let result = database.get(&i.to_be_bytes())?;
        reads.push(start.elapsed());
        if result.as_deref() != Some(&payload) {
            return Err(Error::Corrupt(
                "benchmark read disagrees with inserted value",
            ));
        }
    }
    writeln!(
        out,
        "rows={rows} key_bytes=8 value_bytes=256 mode={:?} warmup=none",
        options.durability
    )?;
    report("write", &mut writes, out)?;
    report("read", &mut reads, out)?;
    writeln!(
        out,
        "compaction_us={} reopen_us={}",
        compact.as_micros(),
        reopen.as_micros()
    )?;
    Ok(())
}

fn report(label: &str, values: &mut [Duration], out: &mut impl Write) -> Result<(), Error> {
    values.sort_unstable();
    let percentile = |p: usize| values[(values.len() * p).div_ceil(100) - 1].as_nanos();
    writeln!(
        out,
        "{label}_p50_ns={} {label}_p95_ns={} {label}_max_ns={}",
        percentile(50),
        percentile(95),
        values.last().unwrap().as_nanos()
    )?;
    Ok(())
}

fn main() -> ExitCode {
    let mut out = io::BufWriter::new(io::stdout().lock());
    match run(std::env::args_os().skip(1).collect(), &mut out)
        .and_then(|found| out.flush().map(|()| found).map_err(Error::from))
    {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(error @ Error::Conflict { .. }) => {
            eprintln!("shalewrit: {error}");
            ExitCode::from(4)
        }
        Err(Error::Busy) => {
            eprintln!("shalewrit: {}", Error::Busy);
            ExitCode::from(3)
        }
        Err(error) => {
            eprintln!("shalewrit: {error}");
            ExitCode::from(2)
        }
    }
}
