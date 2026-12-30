"""Prepare the host, apply resource limits and record the hardware configuration."""

from __future__ import annotations

import contextlib
import datetime as dt
import functools
import glob
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from inventory import WORKLOAD_SCHEMA_VERSION


try:
    import resource
except ImportError:
    resource = None  # type: ignore[assignment]


# `shared_reads` spawns up to 17 live threads (`HotFile`'s 3 caches + 4 Divan workers, and
# `WarmDiskFile`'s 9 threads including 4 concurrent 100 µs `SpinWait` loops), so 8 CPUs forced
# co-scheduling collisions across `SpinWait::BEFORE_SLEEP`.
MICRO_BENCH_MAX_CPUS = {"cache_paths": 16, "shared_reads": 32}
# Cap `#[tokio::main]` NVMe binaries (`cold_reads`, `disk_restart`) to 16 dedicated cores and
# `tier_workload` to a 32-core `taskset` slice with `TOKIO_WORKER_THREADS` capped at 16 across
# `base`, `head`, and `anchor` so 32-way `cold_tail_default_4k` admission churn leaves dedicated
# cores for `t4-disk-writer` / `t4-io-worker` (and `cold_point_4k_bypass`'s 16 pinned threads).
# Also disable `mimalloc` v3's background `MADV_DONTNEED` purge timer (default 1,000 ms) across
# runs so post-fill / post-`PageCache::drop_all()` buffer decommits do not inject minor-fault or
# `mmap_lock` TLB-shootdown spikes into `cpu_s_per_gb` or `disk_restart`.
NVME_SUITE_MAX_CPUS = 16
WORKLOAD_MAX_CPUS = 32
WORKLOAD_MAX_TOKIO_WORKERS = 16
BENCH_EXTRA_ENV = {"MIMALLOC_PURGE_DELAY": "-1"}
BENCH_PASSTHROUGH_ENV_KEYS = (
    "LD_LIBRARY_PATH",
    "DYLD_LIBRARY_PATH",
    "DYLD_FALLBACK_LIBRARY_PATH",
    "RUST_BACKTRACE",
    "GCS_ACCESS_TOKEN",
)


def _parse_cpu_list_prefix(cpu_spec: str, limit: int) -> list[int] | None:
    if limit <= 0 or not cpu_spec.strip():
        return None
    cpus: list[int] = []
    seen: set[int] = set()
    for part in cpu_spec.split(","):
        token = part.strip()
        if not token:
            return None
        stride = 1
        if ":" in token:
            token, stride_part = token.split(":", 1)
            if not stride_part.isdigit() or int(stride_part) <= 0:
                return None
            stride = int(stride_part)
        if "-" in token:
            start_s, end_s = token.split("-", 1)
            if not (start_s.isdigit() and end_s.isdigit()) or int(end_s) < int(start_s):
                return None
            seq = range(int(start_s), int(end_s) + 1, stride)
        else:
            if stride != 1 or not token.isdigit():
                return None
            seq = (int(token),)
        if len(cpus) <= limit:
            for cpu in seq:
                if cpu not in seen:
                    seen.add(cpu)
                    cpus.append(cpu)
                    if len(cpus) > limit:
                        break
    return cpus


def slice_cpu_list(cpu_spec: str, max_cpus: int) -> str:
    """Return the first `max_cpus` CPUs from a Linux taskset cpulist spec (or cpu_spec unchanged)."""
    cpus = _parse_cpu_list_prefix(cpu_spec, max_cpus)
    if cpus is None or len(cpus) <= max_cpus:
        return cpu_spec
    return ",".join(str(cpu) for cpu in cpus[:max_cpus])


def workload_tokio_workers(cpu_spec: str | None) -> int:
    """Cap `tier_workload` Tokio worker threads at 16 without oversubscribing smaller hosts."""
    if cpu_spec and (cpus := _parse_cpu_list_prefix(cpu_spec, WORKLOAD_MAX_TOKIO_WORKERS)):
        return min(len(cpus), WORKLOAD_MAX_TOKIO_WORKERS)
    return max(1, min(os.cpu_count() or 1, WORKLOAD_MAX_TOKIO_WORKERS))


BENCH_NOFILE_LIMIT = 65536


def prlimit_nofile_candidates() -> list[str]:
    if resource is None:
        return []
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY or soft >= BENCH_NOFILE_LIMIT:
        return []
    if hard == resource.RLIM_INFINITY:
        return [f"--nofile={BENCH_NOFILE_LIMIT}:unlimited"]
    if hard >= BENCH_NOFILE_LIMIT:
        return [f"--nofile={BENCH_NOFILE_LIMIT}:{hard}"]
    candidates = [f"--nofile={BENCH_NOFILE_LIMIT}:{BENCH_NOFILE_LIMIT}"] if os.geteuid() == 0 else []
    if hard > soft:
        candidates.append(f"--nofile={hard}:{hard}")
    return candidates


def probe_prlimit_flag(flag: str, true_bin: str) -> bool:
    return (
        subprocess.run(
            ["prlimit", flag, true_bin],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
            check=False,
        ).returncode
        == 0
    )


@functools.lru_cache(maxsize=1)
def prlimit_flags() -> tuple[str, ...]:
    if platform.system() != "Linux" or not shutil.which("prlimit"):
        return ()
    true_bin = shutil.which("true") or "/bin/true"
    flags: list[str] = []
    if os.geteuid() == 0 and probe_prlimit_flag("--memlock=unlimited:unlimited", true_bin):
        flags.append("--memlock=unlimited:unlimited")
    for candidate in prlimit_nofile_candidates():
        if probe_prlimit_flag(candidate, true_bin):
            flags.append(candidate)
            break
    return tuple(flags)


def prepare_host_memory(proc_vm_dir: Path = Path("/proc/sys/vm")) -> list[str]:
    """Flush clean page cache and compact buddy pages on Linux (root) before benchmark suites."""
    geteuid = getattr(os, "geteuid", None)
    if platform.system() != "Linux" or geteuid is None or geteuid() != 0:
        return []
    sync_fn = getattr(os, "sync", None)
    if sync_fn is not None:
        sync_fn()
    applied: list[str] = []
    for name, payload in (("drop_caches", b"3\n"), ("compact_memory", b"1\n")):
        ctl = proc_vm_dir / name
        try:
            with os.fdopen(os.open(ctl, os.O_WRONLY), "wb") as f:
                f.write(payload)
            applied.append(name)
        except OSError as exc:
            sys.stderr.write(f"warning: failed to write {ctl}: {exc}\n")
    return applied


def wrap_command(cmd: list[str], bench_cpus: str | None) -> list[str]:
    wrapped = list(cmd)
    if bench_cpus:
        wrapped = ["taskset", "-c", bench_cpus, *wrapped]
    flags = prlimit_flags()
    return ["prlimit", *flags, *wrapped] if flags else wrapped


def warm_executable(exe: Path) -> None:
    """Pre-read a staged benchmark executable into page cache after `drop_caches` so
    root-volume EBS demand paging never fires inside a timed benchmark window."""
    if not exe.is_file():
        return
    with contextlib.suppress(OSError), exe.open("rb") as f:
        while f.read(1 << 20):
            pass


def build_benchmark_env(extra_env: dict[str, str] | None = None) -> dict[str, str]:
    """Keep CI step variables out of the initial stack of each benchmark process."""
    geteuid = getattr(os, "geteuid", None)
    linux_root = platform.system() == "Linux" and geteuid is not None and geteuid() == 0
    env = {
        "PATH": os.environ.get("PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"),
        "HOME": "/root" if linux_root else os.environ.get("HOME", "/tmp"),
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "TMPDIR": os.environ.get("TMPDIR", "/tmp"),
    }
    for key in BENCH_PASSTHROUGH_ENV_KEYS:
        if key in os.environ:
            env[key] = os.environ[key]
    if extra_env is not None:
        env.update(extra_env)
    return env


def run_cmd(
    cmd: list[str],
    *,
    bench_cpus: str | None,
    timeout_s: int,
    log_path: Path,
    extra_env: dict[str, str] | None = None,
) -> tuple[str, float]:
    if cmd:
        warm_executable(Path(cmd[0]))
    full_cmd = wrap_command(cmd, bench_cpus)
    env = build_benchmark_env(extra_env)
    started = time.monotonic()
    print(f"+ {' '.join(full_cmd)}", flush=True)
    proc = subprocess.run(
        full_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=timeout_s, env=env, check=False
    )
    elapsed = time.monotonic() - started
    log_path.write_text(proc.stdout, encoding="utf-8")
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        tail = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()][-5:]
        detail = " | ".join(tail)
        if os.environ.get("GITHUB_ACTIONS") == "true":
            print(
                f"::error title=Benchmark command failed ({Path(cmd[0]).name})::"
                f"exit {proc.returncode} after {elapsed:.1f}s: {detail}",
                flush=True,
            )
        suffix = f" — {detail}" if detail else ""
        raise RuntimeError(f"command failed (exit {proc.returncode}) after {elapsed:.1f}s: {' '.join(cmd)}{suffix}")
    return proc.stdout, elapsed


def detect_rustc_version() -> str:
    """Resolve `rustc --version` across normal and `sudo -E` environments."""
    candidates: list[tuple[str | None, dict[str, str]]] = [(shutil.which("rustc"), {})]
    if cargo_home := os.environ.get("CARGO_HOME"):
        candidates.append((str(Path(cargo_home) / "bin/rustc"), {}))
    if rustup_home := os.environ.get("RUSTUP_HOME"):
        candidates += [(p, {}) for p in sorted(glob.glob(str(Path(rustup_home) / "toolchains/*/bin/rustc")))]
    if sudo_user := os.environ.get("SUDO_USER"):
        uh = Path(os.path.expanduser(f"~{sudo_user}"))
        uenv = {"HOME": str(uh), "CARGO_HOME": str(uh / ".cargo"), "RUSTUP_HOME": str(uh / ".rustup")}
        candidates.append((str(uh / ".cargo/bin/rustc"), uenv))
        candidates += [(p, uenv) for p in sorted(glob.glob(str(uh / ".rustup/toolchains/*/bin/rustc")))]
    candidates.append((str(Path.home() / ".cargo/bin/rustc"), {}))

    for rustc_bin, env_overrides in candidates:
        if rustc_bin and os.path.isfile(rustc_bin) and os.access(rustc_bin, os.X_OK):
            proc = subprocess.run(
                [rustc_bin, "--version"],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=5,
                env={**os.environ, **env_overrides},
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return proc.stdout.strip()
    return "unknown"


def _sanitize_sysfs_token(raw: str) -> str:
    cleaned = raw.replace("\x00", "").strip()
    return "_".join(cleaned.split())


def probe_linux_storage_metadata(
    nvme_dirs: list[str],
    *,
    sys_block_dir: Path = Path("/sys/block"),
    proc_mounts_path: Path = Path("/proc/mounts"),
) -> dict[str, Any]:
    """Best-effort Linux block/filesystem metadata for NVMe storage profile identification."""
    metadata: dict[str, Any] = {}
    if sys_block_dir.is_dir():
        nvme_candidates = sorted(p for p in sys_block_dir.glob("nvme*") if p.is_dir())
        ec2_nvmes: list[Path] = []
        for disk_dir in nvme_candidates:
            with contextlib.suppress(OSError):
                model = (
                    (disk_dir / "device/model")
                    .read_text(encoding="utf-8", errors="replace")
                    .replace("\x00", "")
                    .strip()
                )
                if model == "Amazon EC2 NVMe Instance Storage":
                    ec2_nvmes.append(disk_dir)
        selected_nvmes = ec2_nvmes or nvme_candidates

        firmwares: set[str] = set()
        write_caches: set[str] = set()
        md_chunks: set[str] = set()
        for disk_dir in selected_nvmes:
            with contextlib.suppress(OSError):
                if fw := _sanitize_sysfs_token(
                    (disk_dir / "device/firmware_rev").read_text(encoding="utf-8", errors="replace")
                ):
                    firmwares.add(fw)
            with contextlib.suppress(OSError):
                if wc := _sanitize_sysfs_token(
                    (disk_dir / "queue/write_cache").read_text(encoding="utf-8", errors="replace")
                ):
                    write_caches.add(wc)
            with contextlib.suppress(OSError):
                for holder_chunk in sorted(disk_dir.glob("holders/md*/md/chunk_size")):
                    if chunk := _sanitize_sysfs_token(holder_chunk.read_text(encoding="utf-8", errors="replace")):
                        md_chunks.add(chunk)

        if not md_chunks:
            with contextlib.suppress(OSError):
                for md_chunk_path in sorted(sys_block_dir.glob("md*/md/chunk_size")):
                    if chunk := _sanitize_sysfs_token(md_chunk_path.read_text(encoding="utf-8", errors="replace")):
                        md_chunks.add(chunk)

        if firmwares:
            metadata["nvme_firmware"] = ",".join(sorted(firmwares))
        if write_caches:
            metadata["nvme_write_cache"] = ",".join(sorted(write_caches))
        if md_chunks:
            sorted_chunks = sorted(md_chunks)
            if len(sorted_chunks) == 1 and sorted_chunks[0].isdigit():
                metadata["md_chunk_size"] = int(sorted_chunks[0])
            else:
                metadata["md_chunk_size"] = ",".join(sorted_chunks)

    if nvme_dirs and proc_mounts_path.is_file():
        mounts: list[tuple[str, str]] = []
        with contextlib.suppress(OSError):
            for line in proc_mounts_path.read_text(encoding="utf-8", errors="replace").splitlines():
                parts = line.split()
                if len(parts) >= 3:
                    mnt = parts[1].replace("\\040", " ").replace("\\011", "\t")
                    fstype = _sanitize_sysfs_token(parts[2])
                    if fstype:
                        mounts.append((mnt, fstype))
        if mounts:
            fstypes: set[str] = set()
            for raw_dir in nvme_dirs:
                target = os.path.realpath(raw_dir) if os.path.exists(raw_dir) else os.path.normpath(raw_dir)
                best_mnt, best_fs = "", ""
                for mnt, fstype in mounts:
                    if mnt == "/" or target == mnt or target.startswith(mnt.rstrip("/") + "/"):
                        if len(mnt) >= len(best_mnt):
                            best_mnt, best_fs = mnt, fstype
                if best_fs:
                    fstypes.add(best_fs)
            if fstypes:
                metadata["ephemeral_fstype"] = ",".join(sorted(fstypes))

    return metadata


def collect_system_info(nvme_dirs: list[str], nvme_backed: bool, bench_cpus: str | None, commit: str) -> dict[str, Any]:
    cpu_model = platform.processor() or "unknown"
    mem_gib: float | None = None
    if Path("/proc/cpuinfo").is_file():
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.lower().startswith(("model name", "hardware")):
                cpu_model = line.split(":", 1)[1].strip()
                break
    if Path("/proc/meminfo").is_file():
        for line in Path("/proc/meminfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("MemTotal:"):
                mem_gib = round(int(line.split()[1]) / (1024 * 1024), 1)
                break

    info: dict[str, Any] = {
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "commit": commit,
        "rustc_version": detect_rustc_version(),
        "workload_schema_version": WORKLOAD_SCHEMA_VERSION,
        "hostname": platform.node(),
        "os": platform.system(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_model": cpu_model,
        "cpu_count": os.cpu_count(),
        "mem_gib": mem_gib,
        "bench_cpus": bench_cpus,
        "taskset_applied": bool(bench_cpus and shutil.which("taskset")),
        "nvme_dirs": nvme_dirs,
        "nvme_backed": nvme_backed,
    }
    for env_key, sys_key in (
        ("T4_BENCH_NVME_TOPOLOGY", "nvme_topology"),
        ("T4_BENCH_CPU_GOVERNOR", "cpu_governor"),
        ("T4_BENCH_NVME_FIRMWARE", "nvme_firmware"),
        ("T4_BENCH_NVME_WRITE_CACHE", "nvme_write_cache"),
        ("T4_BENCH_EPHEMERAL_FSTYPE", "ephemeral_fstype"),
    ):
        if val := os.environ.get(env_key):
            info[sys_key] = val
    for env_key, sys_key in (
        ("T4_BENCH_RAW_NVME_COUNT", "raw_nvme_count"),
        ("T4_BENCH_VERIFIED_IRQS", "verified_irqs"),
        ("T4_BENCH_MANAGED_IRQS", "managed_irqs"),
    ):
        val = os.environ.get(env_key)
        if val is not None and val.isdigit():
            info[sys_key] = int(val)
    if md_val := os.environ.get("T4_BENCH_MD_CHUNK_SIZE"):
        info["md_chunk_size"] = int(md_val) if md_val.isdigit() else md_val
    for sys_key, probed_val in probe_linux_storage_metadata(nvme_dirs).items():
        info.setdefault(sys_key, probed_val)
    return info
