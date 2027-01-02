"""Manage temporary storage and precondition NVMe drives."""

from __future__ import annotations

import argparse
import contextlib
import errno
import math
import mmap
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

from inventory import SINGLE_MOUNT_STRIPE_COUNT

MIN_KEEP_TEMP_FREE_GIB = 100
MIN_PAIRED_KEEP_TEMP_FREE_GIB = 550
EXTRA_RUN_KEEP_TEMP_GIB = 215
# Per-run competitor footprint: foyer-tuned (18.06 GiB) + kismet (16 GiB payload + metadata headroom).
COMPETITORS_PER_RUN_GIB = 40
PRECONDITION_TEMP_GIB = 64
PRECONDITION_TOTAL_MIB = PRECONDITION_TEMP_GIB * 1024
PRECONDITION_CHUNK_BYTES = 16 << 20


def precondition_nvme_dirs(
    dirs: list[Path],
    total_mib: int = PRECONDITION_TOTAL_MIB,
    min_free_after_gib: int = MIN_PAIRED_KEEP_TEMP_FREE_GIB,
    *,
    require_preconditioned: bool = False,
) -> list[Path]:
    """Write `total_mib` MiB of incompressible O_DIRECT data across `dirs` and keep the files."""
    if not dirs:
        raise ValueError("precondition_nvme_dirs requires at least one directory")
    if total_mib <= 0:
        raise ValueError(f"total_mib must be positive, got {total_mib}")
    if min_free_after_gib < 0:
        raise ValueError(f"min_free_after_gib must be >= 0, got {min_free_after_gib}")
    settle_seconds = int(os.environ.get("T4_BENCH_NVME_SETTLE_SECONDS", "15"))
    if settle_seconds < 0:
        raise ValueError("T4_BENCH_NVME_SETTLE_SECONDS must be nonnegative")
    for path in dirs:
        path.mkdir(parents=True, exist_ok=True)

    per_dir_bytes = math.ceil(total_mib / len(dirs)) << 20
    min_free_after_bytes = min_free_after_gib << 30

    def skip_or_fail(reason: str) -> list[Path]:
        if require_preconditioned:
            raise RuntimeError(f"NVMe preconditioning required but failed: {reason}")
        sys.stderr.write(f"warning: skipping NVMe preconditioning ({reason})\n")
        return []

    needed_by_dev: dict[int, int] = {}
    dev_by_dir: list[tuple[Path, int]] = []
    for path in dirs:
        try:
            dev = os.stat(path).st_dev
        except OSError as exc:
            return skip_or_fail(f"stat {path}: {exc}")
        needed_by_dev[dev] = needed_by_dev.get(dev, 0) + per_dir_bytes
        dev_by_dir.append((path, dev))

    checked_devs: set[int] = set()
    for path, dev in dev_by_dir:
        if dev in checked_devs:
            continue
        checked_devs.add(dev)
        required = needed_by_dev[dev] + min_free_after_bytes
        try:
            free = shutil.disk_usage(path).free
        except OSError as exc:
            return skip_or_fail(f"disk_usage {path}: {exc}")
        if free < required:
            return skip_or_fail(f"on {path}: free={free / (1 << 30):.1f} GiB < required={required / (1 << 30):.1f} GiB")

    chunk_bytes = min(PRECONDITION_CHUNK_BYTES, per_dir_bytes)
    created_files: list[Path] = []
    started = time.monotonic()

    def write_file(file_path: Path, view: memoryview, flags: int) -> None:
        fd = os.open(file_path, flags, 0o600)
        if file_path not in created_files:
            created_files.append(file_path)
        try:
            remaining = per_dir_bytes
            while remaining > 0:
                to_write = min(chunk_bytes, remaining)
                written_chunk = 0
                while written_chunk < to_write:
                    with view[written_chunk:to_write] as part:
                        written = os.write(fd, part)
                    if written <= 0:
                        raise OSError(f"short write to {file_path}")
                    written_chunk += written
                remaining -= to_write
            os.fsync(fd)
        finally:
            os.close(fd)

    buf = mmap.mmap(-1, chunk_bytes)
    try:
        buf[:] = os.urandom(chunk_bytes)
        with memoryview(buf) as view:
            base_flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
            direct_flag = getattr(os, "O_DIRECT", 0)
            for path in dirs:
                file_path = path / "precondition.bin"
                try:
                    write_file(file_path, view, base_flags | direct_flag)
                except OSError as exc:
                    if direct_flag and exc.errno == errno.EINVAL:
                        write_file(file_path, view, base_flags)
                    else:
                        raise
    except BaseException:
        for file_path in created_files:
            with contextlib.suppress(OSError):
                file_path.unlink()
        raise
    finally:
        buf.close()

    elapsed = max(time.monotonic() - started, 1e-6)
    total_written_gib = (per_dir_bytes * len(dirs)) / (1 << 30)
    print(
        f"Preconditioned {len(dirs)} NVMe dir(s) with {total_written_gib:.2f} GiB"
        f" in {elapsed:.1f}s ({total_written_gib / elapsed:.2f} GiB/s)",
        flush=True,
    )
    # The controller can drain its write cache after fsync returns.
    if total_written_gib >= 1:
        os.sync()
        if settle_seconds:
            print(f"Wait {settle_seconds}s for the NVMe controllers to settle.", flush=True)
            time.sleep(settle_seconds)
    return created_files


def cmd_precondition_nvme(args: argparse.Namespace) -> int:
    nvme_dirs = [Path(d) for d in args.nvme_dirs.split(":") if d]
    if not nvme_dirs:
        raise ValueError("--nvme-dirs must list at least one directory")
    precondition_nvme_dirs(
        nvme_dirs,
        total_mib=args.total_mib,
        min_free_after_gib=args.min_free_after_gib,
        require_preconditioned=bool(getattr(args, "require_preconditioned", False)),
    )
    return 0


def has_enough_free_space(dirs: list[Path], min_free_gib: int = MIN_KEEP_TEMP_FREE_GIB) -> bool:
    min_free_bytes = min_free_gib * (1 << 30)
    for path in dirs:
        try:
            if shutil.disk_usage(path).free < min_free_bytes:
                return False
        except OSError:
            return False
    return bool(dirs)


def make_temp_dirs(nvme_dirs: list[str], prefix: str) -> list[Path]:
    created: list[Path] = []
    try:
        for d in nvme_dirs:
            created.append(Path(tempfile.mkdtemp(prefix=prefix, dir=d)))
    except BaseException:
        for path in created:
            shutil.rmtree(path, ignore_errors=True)
        raise
    return created


def resolve_striped_dirs(phase_dirs: list[Path], stripe_count: int = SINGLE_MOUNT_STRIPE_COUNT) -> list[Path]:
    if len(phase_dirs) > 1:
        return list(phase_dirs)
    if len(phase_dirs) != 1 or stripe_count < 2:
        raise ValueError(
            f"resolve_striped_dirs requires >= 1 phase dir and stripe_count >= 2,"
            f" got {len(phase_dirs)} dir(s), stripe_count={stripe_count}"
        )
    subdirs = [phase_dirs[0] / f"stripe-{idx}" for idx in range(stripe_count)]
    for subdir in subdirs:
        subdir.mkdir(parents=True, exist_ok=True)
    return subdirs


def paired_retention_gib(runs: int, *, include_competitors: bool) -> int:
    if runs < 2:
        raise ValueError(f"--runs must be >= 2, got {runs}")
    required_gib = MIN_PAIRED_KEEP_TEMP_FREE_GIB + (runs - 2) * EXTRA_RUN_KEEP_TEMP_GIB
    if include_competitors:
        required_gib += runs * COMPETITORS_PER_RUN_GIB
    return required_gib


def can_retain_paired_runs(
    nvme_dirs: list[Path], runs: int = 2, *, include_preconditioning: bool = False, include_competitors: bool = False
) -> bool:
    # Reserve the full allocation on each filesystem. Several paths can share one device.
    required_gib = paired_retention_gib(runs, include_competitors=include_competitors)
    if include_preconditioning:
        required_gib += PRECONDITION_TEMP_GIB
    return has_enough_free_space(nvme_dirs, required_gib)


def cmd_check_paired_retention(args: argparse.Namespace) -> int:
    nvme_dirs = [Path(d) for d in args.nvme_dirs.split(":") if d]
    if not nvme_dirs:
        raise ValueError("--nvme-dirs must list at least one directory")
    retain = can_retain_paired_runs(
        nvme_dirs,
        args.runs,
        include_preconditioning=args.include_preconditioning,
        include_competitors=args.include_competitors,
    )
    keep = "true" if retain else "false"
    floor = (
        paired_retention_gib(args.runs, include_competitors=args.include_competitors)
        if retain
        else MIN_KEEP_TEMP_FREE_GIB
    )
    print(f"T4_BENCH_KEEP_TEMP_DIRS={keep}")
    print(f"T4_BENCH_MIN_FREE_AFTER_GIB={floor}")
    return 0
