"""Build a native binary archive or a locked source kit from a clean Git revision."""

import argparse
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]


def output(*args, cwd=ROOT, env=None):
    return subprocess.check_output(args, cwd=cwd, env=env, text=True).strip()


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def save(path, obj):
    path.write_text(json.dumps(obj, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def build(mode, destination):
    if output("git", "status", "--porcelain=v1"):
        raise ValueError("packaging requires a clean checkout")
    head = output("git", "rev-parse", "HEAD")
    version = tomllib.loads((ROOT / "Cargo.toml").read_text())["package"]["version"]
    rustc = output("rustc", "-vV")
    host = next(l.split(": ", 1)[1] for l in rustc.splitlines() if l.startswith("host: "))
    platform = host if mode == "native" else "source"
    destination.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(dir=destination) as tmp:
        work = Path(tmp)
        stage = work / f"shalewrit-{version}-{platform}"
        stage.mkdir()
        source = stage if mode == "source" else work / "source"
        source.mkdir(exist_ok=True)
        data = subprocess.check_output(["git", "archive", head], cwd=ROOT)
        with tarfile.open(fileobj=io.BytesIO(data)) as archive:
            if any(member.issym() or member.islnk() for member in archive):
                raise ValueError("release inputs must be regular tracked files")
            archive.extractall(source, filter="data")
        version_at_head = tomllib.loads((source / "Cargo.toml").read_text())["package"]["version"]
        if version_at_head != version:
            raise ValueError("version differs from reviewed commit")
        if mode == "source":
            output("cargo", "vendor", "--offline", "--locked", "--versioned-dirs", "vendor", cwd=stage)
            (stage / ".cargo").mkdir(exist_ok=True)
            (stage / ".cargo/config.toml").write_text(
                '[source.crates-io]\nreplace-with = "vendored"\n[source.vendored]\ndirectory = "vendor"\n'
            )
        else:
            env = {**os.environ, "CARGO_TARGET_DIR": str(work / "target"),
                   "CARGO_INCREMENTAL": "0", "CARGO_ENCODED_RUSTFLAGS": "\x1f".join([f"--remap-path-prefix={source}=shalewrit", f"--remap-path-prefix={Path.home()}=/build/home"])}
            subprocess.run(["cargo", "build", "--release", "--offline", "--locked", "--bin", "shalewrit"],
                           cwd=source, env=env, check=True)
            shutil.copyfile(work / "target/release/shalewrit", stage / "shalewrit")
            (stage / "shalewrit").chmod(0o755)
            for name in ["LICENSE", "README.md", "SECURITY.md", "CHANGELOG.md"]:
                shutil.copyfile(source / name, stage / name)
            shutil.copytree(source / "docs", stage / "docs")
            shutil.copytree(source / "examples", stage / "examples")
            shutil.copytree(source / "benchmarks", stage / "benchmarks")
            notices = stage / "licenses"
            metadata = json.loads(output("cargo", "metadata", "--locked", "--offline", "--format-version",
                                         "1", "--filter-platform", host, cwd=source))
            sums = {p["name"]:p.get("checksum") for p in tomllib.loads((source/"Cargo.lock").read_text())["package"]}
            inventory = []
            for pkg in metadata["packages"]:
                if not pkg["source"]:
                    continue
                folder = Path(pkg["manifest_path"]).parent
                licenses = [f for f in folder.iterdir() if f.is_file() and
                            f.name.upper().startswith(("LICENSE", "COPYING", "COPYRIGHT", "NOTICE"))]
                if not licenses or not sums.get(pkg["name"]):
                    raise ValueError("missing license or lock checksum for " + pkg["name"])
                sub = notices / (pkg["name"] + "-" + pkg["version"])
                sub.mkdir(parents=True)
                for f in licenses:
                    shutil.copyfile(f, sub/f.name)
                inventory.append({"type": "library","name":pkg["name"],"version":pkg["version"],
                                  "purl":"pkg:cargo/"+pkg["name"]+"@"+pkg["version"],
                                  "hashes":[{"alg":"SHA-256","content":sums[pkg["name"]]}],
                                  "licenses":[{"expression":pkg["license"]}]})
            sysroot = Path(output("rustc","--print","sysroot")) / "share/doc/rust"
            shutil.copytree(sysroot/"licenses", notices/"rust")
            shutil.copyfile(sysroot/"COPYRIGHT-library.html", notices/"rust/COPYRIGHT-library.html")
            inventory.append({"type":"framework","name":"Rust standard library",
                              "version":output("rustc","--version").split()[1]})
            save(stage/"sbom.cdx.json", {"bomFormat":"CycloneDX","specVersion":"1.5","version":1,
                 "metadata":{"component":{"name":"shalewrit","type":"application","version":version}},
                 "components":sorted(inventory,key=lambda x:x["name"])})
        save(stage/"BUILD.json", {"version":version,"revision":head,"target":platform,"compiler":rustc,
                                  "cargo_lock_sha256": digest(source/"Cargo.lock")})
        tarpath = destination / (stage.name + ".tar.gz")
        with tarpath.open("xb") as target, gzip.GzipFile(fileobj=target,filename="",mode="wb",mtime=0) as gz:
            with tarfile.open(fileobj=gz, mode="w|",format=tarfile.PAX_FORMAT) as archive:
                for f in sorted(stage.rglob("*")):
                    if f.is_symlink():
                        raise ValueError("unexpected archive symlink")
                    if not f.is_file():
                        continue
                    info=tarfile.TarInfo(f.relative_to(stage.parent).as_posix())
                    info.size=f.stat().st_size
                    info.mode=0o755 if f.stat().st_mode & 0o111 else 0o644
                    with f.open("rb") as src:
                        archive.addfile(info,src)
        tarpath.with_suffix(tarpath.suffix + ".sha256").write_text(digest(tarpath) + "  " + tarpath.name + "\n")
        print(tarpath)


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("native","source"))
    parser.add_argument("output",type=Path,help="new output directory")
    args=parser.parse_args()
    build(args.mode,args.output.absolute())
