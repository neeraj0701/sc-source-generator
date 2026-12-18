"""Sync baseline or incremental 3-source data cleanly into a catalog's raw_landing Volumes."""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GENERATOR = ROOT / "src" / "generators" / "generate_3_sources.py"
FOLDERS = ("erp_extracts", "telemetry_stream", "pos_events_stream", "documents")


def _cli(args: list[str], profile: str | None = None, check: bool = True) -> subprocess.CompletedProcess[str]:
    cmd = ["databricks", *args]
    if profile:
        cmd.extend(["--profile", profile])
    res = subprocess.run(cmd, capture_output=True, text=True)
    if check and res.returncode != 0:
        msg = (res.stderr or res.stdout or "").strip()
        raise RuntimeError(f"Command failed ({' '.join(cmd)}): {msg}")
    return res


def _fs_ls(volume_path: str, profile: str | None) -> list[dict]:
    res = _cli(["fs", "ls", volume_path, "--output", "json"], profile=profile, check=False)
    if res.returncode != 0 or not res.stdout.strip():
        return []
    items = json.loads(res.stdout)
    return [items] if isinstance(items, dict) else items


def _download_erp_state(vol_root: str, local_erp: Path, profile: str | None) -> None:
    tables = _fs_ls(f"{vol_root}/erp_extracts", profile)
    for tbl in tables:
        name = tbl["name"].rstrip("/")
        if not tbl.get("is_directory"):
            continue
        dst_dir = local_erp / name
        dst_dir.mkdir(parents=True, exist_ok=True)
        for item in _fs_ls(f"{vol_root}/erp_extracts/{name}", profile):
            if item.get("is_directory") or not item["name"].endswith(".parquet"):
                continue
            _cli(["fs", "cp", f"{vol_root}/erp_extracts/{name}/{item['name']}", str(dst_dir / item["name"])], profile)


def _touch_existing_bol_names(vol_root: str, local_docs: Path, profile: str | None) -> None:
    local_docs.mkdir(parents=True, exist_ok=True)
    for item in _fs_ls(f"{vol_root}/documents", profile):
        if item["name"].startswith("bol_inspection_") and item["name"].endswith(".pdf"):
            (local_docs / item["name"]).touch()


def _clear_volume_contents(vol_root: str, profile: str | None) -> None:
    targets: list[tuple[str, bool]] = []
    for folder in FOLDERS:
        base = f"{vol_root}/{folder}"
        for item in _fs_ls(base, profile):
            name = item["name"].rstrip("/")
            targets.append((f"{base}/{name}", bool(item.get("is_directory"))))
    if not targets:
        return

    def _rm(entry: tuple[str, bool]) -> None:
        path, is_dir = entry
        _cli(["fs", "rm", "-r", path] if is_dir else ["fs", "rm", path], profile)

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(_rm, targets))


def _upload_tree(upload_root: Path, vol_root: str, profile: str | None) -> int:
    pairs = [
        (f, f"{vol_root}/{f.relative_to(upload_root).as_posix()}")
        for folder in FOLDERS
        if (upload_root / folder).exists()
        for f in (upload_root / folder).rglob("*")
        if f.is_file()
    ]
    if not pairs:
        return 0

    parent_dirs = sorted({f"{vol_root}/{f.relative_to(upload_root).parent.as_posix()}" for f, _ in pairs})
    for d in parent_dirs:
        _cli(["fs", "mkdirs", d], profile)

    def _cp(pair: tuple[Path, str]) -> None:
        local_file, dest = pair
        _cli(["fs", "cp", "--overwrite", str(local_file), dest], profile)

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(_cp, pairs))
    return len(pairs)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--mode", choices=["auto", "initial"], default="auto")
    parser.add_argument("--scale", choices=["small", "medium", "prod"], default="small")
    parser.add_argument("--sources", choices=["all", "erp", "streaming", "pdfs"], default="all")
    parser.add_argument("--profile", default=None)
    args = parser.parse_args()

    vol_root = f"dbfs:/Volumes/{args.catalog}/raw_landing"
    sample_base = ROOT / "sample_data" / args.catalog
    staging_base = ROOT / "staging_latest" / args.catalog

    if args.mode == "initial":
        print(f"[{args.catalog}] Fresh initial reload requested; clearing existing Volume contents...")
        _clear_volume_contents(vol_root, args.profile)
        mode = "initial"
    else:
        existing_ships = [
            x for x in _fs_ls(f"{vol_root}/erp_extracts/erp_shipments", args.profile)
            if x["name"].endswith(".parquet")
        ]
        mode = "incremental" if existing_ships else "initial"

    gen_cmd = [
        sys.executable,
        str(GENERATOR),
        "--output-base", str(sample_base),
        "--mode", mode,
        "--sources", args.sources,
        "--scale", args.scale,
    ]
    if mode == "incremental":
        print(f"[{args.catalog}] Existing baseline detected ({len(existing_ships)} shipment file(s)); syncing state...")
        _download_erp_state(vol_root, sample_base / "erp_extracts", args.profile)
        _touch_existing_bol_names(vol_root, sample_base / "documents", args.profile)
        gen_cmd.extend(["--staging-dir", str(staging_base)])
        upload_root = staging_base
    else:
        print(f"[{args.catalog}] Empty Volume detected; generating initial baseline...")
        upload_root = sample_base

    subprocess.run(gen_cmd, check=True)
    count = _upload_tree(upload_root, vol_root, args.profile)
    print(f"[OK] {args.catalog}: mode={mode}, uploaded {count} file(s) to {vol_root}")


if __name__ == "__main__":
    main()
