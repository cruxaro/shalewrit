"""Run paired native engines with a fresh store and process for each trial."""

import argparse
import csv
import hashlib
import json
import math
import platform
import statistics
import subprocess
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--binary", required=True, type=Path)
parser.add_argument("--out", required=True, type=Path)
parser.add_argument("--revision", required=True)
parser.add_argument("--rows", type=int, default=2048)
parser.add_argument("--batch", type=int, choices=[1, 16], default=1)
parser.add_argument("--trials", type=int, default=5)
args = parser.parse_args()
if args.trials < 2:
    parser.error("at least two paired trials are required")
if not 128 <= args.rows <= 65536 or args.rows & (args.rows - 1):
    parser.error("rows must be a power of two in 128..65536")
binary = args.binary.resolve()
out = args.out.resolve()
out.mkdir(mode=0o700)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def command(*args):
    return subprocess.check_output(args, text=True).strip()


def dump(name, data):
    (out / name).write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")


def stats(samples):
    mean = statistics.mean(samples)
    return dict(
        median=statistics.median(samples),
        min=min(samples),
        max=max(samples),
        sd=statistics.stdev(samples),
        cv_percent=statistics.stdev(samples) / mean * 100 if mean else None,
    )


def pct(v, p):
    return sorted(v)[max(0, math.ceil(len(v) * p) - 1)]


is_mac = platform.system() == "Darwin"
dump(
    "environment.json",
    dict(
        revision=args.revision,
        runner_sha256=sha(binary),
        host=platform.platform(),
        cpu=command("sysctl", "-n", "machdep.cpu.brand_string")
        if is_mac
        else platform.machine(),
        cpu_count=command("sysctl", "-n", "hw.logicalcpu") if is_mac else None,
        ram_bytes=command("sysctl", "-n", "hw.memsize") if is_mac else None,
        filesystem=command("df", "-P", str(out)),
        rows=args.rows,
        batch=args.batch,
        trials=args.trials,
        engine_order="Shalewrit, SQLite on even zero-based pair number; reverse on odd.",
        clock="std::time::Instant nanoseconds",
        sqlite_shared_library=command("otool", "-L", str(binary))
        if is_mac
        else command("ldd", str(binary)),
    ),
)
trials = []
for t in range(args.trials):
    order = ["shalewrit", "sqlite"] if t % 2 == 0 else ["sqlite", "shalewrit"]
    for kind in order:
        run = out / f"trial-{t + 1}-{kind}"
        run.mkdir()
        with (
            (run / "stats.txt").open("w") as stdout,
            (run / "time.txt").open("w") as stderr,
        ):
            subprocess.run(
                [
                    "/usr/bin/time",
                    "-l" if is_mac else "-v",
                    str(binary),
                    kind,
                    str(args.rows),
                    str(args.batch),
                    str(run),
                ],
                check=True,
                stdout=stdout,
                stderr=stderr,
            )
        meta = dict(
            line.split("=", 1) for line in (run / "stats.txt").read_text().splitlines()
        )
        raw = {}
        with (run / "latencies.tsv").open() as f:
            for row in csv.DictReader(f, delimiter="\t"):
                raw.setdefault(row["phase"], []).append(int(row["ns"]))
        phases = {
            k: dict(
                count=len(v),
                p50_ns=pct(v, 0.5),
                p95_ns=pct(v, 0.95),
                p99_ns=pct(v, 0.99),
                max_ns=max(v),
                total_ns=sum(v),
            )
            for k, v in raw.items()
        }
        with (run / "bytes.tsv").open() as f:
            sizes = {
                r["phase"]: {
                    k: (None if v == "NA" else int(v))
                    for k, v in r.items()
                    if k != "phase"
                }
                for r in csv.DictReader(f, delimiter="\t")
            }
        # Logical operation payload = raw keys plus supplied values, including keys of deletes.
        input_bytes = (
            args.rows * 264 + (args.rows // 2) * 8 + (3 * args.rows // 8) * 256
        )
        before = sizes["empty"]["process_io_written"]
        after = sizes["maintained"]["process_io_written"]
        io = None if before is None or after is None else after - before
        trials.append(
            dict(
                trial=t + 1,
                engine=kind,
                phases=phases,
                metadata=meta,
                sizes=sizes,
                submitted_bytes=input_bytes,
                os_write_bytes=io,
                os_write_ratio=None if io is None else io / input_bytes,
                closed_space_ratio=sizes["closed"]["file_lengths"]
                / sizes["closed"]["user_live_bytes"],
            )
        )
        print(
            f"trial={t + 1} engine={kind} verified={meta['verified_live']} peak_rss={meta['peak_rss_bytes']}",
            flush=True,
        )
        dump("trials.json", trials)
summary = {}
for kind in ("shalewrit", "sqlite"):
    entries = [r for r in trials if r["engine"] == kind]
    summary[kind] = {}
    for name in entries[0]["phases"]:
        summary[kind][name] = {
            measure: stats([r["phases"][name][measure] for r in entries])
            for measure in ("p50_ns", "p95_ns", "p99_ns", "max_ns", "total_ns")
        }
    for label, read in [
        ("peak_rss_bytes", lambda r: int(r["metadata"]["peak_rss_bytes"])),
        ("closed_file_bytes", lambda r: r["sizes"]["closed"]["file_lengths"]),
        ("closed_allocated_bytes", lambda r: r["sizes"]["closed"]["allocated_bytes"]),
        ("closed_space_ratio", lambda r: r["closed_space_ratio"]),
        ("os_write_bytes", lambda r: r["os_write_bytes"]),
        ("os_write_ratio", lambda r: r["os_write_ratio"]),
    ]:
        values = [read(r) for r in entries]
        if all(v is not None for v in values):
            summary[kind][label] = stats(values)
dump("summary.json", summary)
