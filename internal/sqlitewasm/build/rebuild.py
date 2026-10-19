#!/usr/bin/env python3
"""Rebuild on Linux x86-64; requires Python 3 with tar data filters, curl, patch, bash.

Use --work-dir for a new directory and --cache-dir for verified downloads.
The upstream compiler/options/exports are retained verbatim. --unpatched
requires --output and reproduces the original sqlite-vec-go-bindings bundle.
Downloads and build products stay in the supplied directories for inspection.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tarfile
import zipfile


HERE = Path(__file__).resolve().parent


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def run(*args, cwd):
    subprocess.run(args, cwd=cwd, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--cache-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--unpatched", action="store_true")
    args = parser.parse_args()
    if platform.system() != "Linux" or platform.machine() != "x86_64":
        parser.error("the pinned toolchains require Linux x86-64")
    if args.unpatched and args.output is None:
        parser.error("--unpatched requires an explicit --output")
    for command in ("curl", "patch", "bash"):
        if shutil.which(command) is None:
            parser.error(f"missing prerequisite: {command}")

    work = args.work_dir.resolve()
    work.mkdir(parents=True, exist_ok=False)
    cache = args.cache_dir.resolve()
    cache.mkdir(parents=True, exist_ok=True)
    manifest = json.loads((HERE / "sources.json").read_text())
    for source in manifest["inputs"]:
        archive = cache / source["file"]
        if not archive.exists():
            temporary = archive.with_suffix(archive.suffix + ".part")
            run("curl", "--fail", "--location", "--retry", "2", "--output",
                str(temporary), source["url"], cwd=work)
            if sha256(temporary) != source["sha256"]:
                raise RuntimeError(f"download checksum mismatch: {archive.name}")
            temporary.replace(archive)
        if sha256(archive) != source["sha256"]:
            raise RuntimeError(f"cached checksum mismatch: {archive.name}")
        if archive.name.endswith(".tar.gz"):
            with tarfile.open(archive) as contents:
                contents.extractall(work, filter="data")

    ncruces = work / "go-sqlite3-0.20.0"
    sqlite = ncruces / "sqlite3"
    with zipfile.ZipFile(cache / "sqlite-amalgamation-3470000.zip") as contents:
        for name in ("sqlite3.c", "sqlite3.h", "sqlite3ext.h"):
            (sqlite / name).write_bytes(
                contents.read(f"sqlite-amalgamation-3470000/{name}"))
    (sqlite / "ext").mkdir()
    with zipfile.ZipFile(cache / "sqlite-src-3470000.zip") as contents:
        for name in ("anycollseq", "base64", "decimal", "ieee754", "regexp",
                     "series", "spellfix", "uint"):
            (sqlite / "ext" / f"{name}.c").write_bytes(
                contents.read(f"sqlite-src-3470000/ext/misc/{name}.c"))

    # Match ncruces sqlite3/download.sh without unpinned individual downloads.
    for patch in ("busy_timeout.patch", "vfs_find.patch"):
        run("patch", "--batch", "--fuzz=0", "--no-backup-if-mismatch",
            "-i", str(sqlite / patch), cwd=sqlite)
    vec = work / "sqlite-vec-0.1.6"
    run("patch", "--batch", "--fuzz=0", "--no-backup-if-mismatch", "-p1",
        "-i", str(vec / "bindings/go/ncruces/go-sqlite3.patch"), cwd=ncruces)
    if not args.unpatched:
        # Preserve source line counts: SQLite uses __LINE__ in error codes.
        for patch in ("hash-no-shrink.patch", "topic-bm25.patch"):
            run("patch", "--batch", "--fuzz=0", "--no-backup-if-mismatch",
                "-i", str(HERE / patch), cwd=sqlite)

    # The release header contains its original fixed date and source commit;
    # using it avoids generating version metadata from the local clock or git.
    bindings = work / "sqlite-vec-go-bindings-0.1.6"
    shutil.copyfile(vec / "sqlite-vec.c", work / "sqlite-vec.c")
    shutil.copyfile(bindings / "cgo/sqlite-vec.h", work / "sqlite-vec.h")
    tools = ncruces / "tools"
    tools.mkdir()
    (tools / "wasi-sdk").symlink_to(work / "wasi-sdk-24.0-x86_64-linux")
    (tools / "binaryen").symlink_to(work / "binaryen-version_119")
    # Limit Binaryen's thread pool even on builders with many logical CPUs.
    os.environ["BINARYEN_CORES"] = "4"
    run("bash", "embed/build.sh", cwd=ncruces)

    artifact = ncruces / "embed/sqlite3.wasm"
    digest = sha256(artifact)
    key = "unpatched_sha256" if args.unpatched else "patched_sha256"
    if digest != manifest[key]:
        raise RuntimeError(f"rebuilt checksum mismatch: {digest}")
    output = (args.output or HERE.parent / "sqlite3.wasm").resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_suffix(output.suffix + ".tmp")
    shutil.copyfile(artifact, temporary)
    temporary.replace(output)
    print(f"{digest}  {output}", flush=True)


if __name__ == "__main__":
    main()
