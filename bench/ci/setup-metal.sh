#!/usr/bin/env bash
# Tunes a Linux bare-metal benchmark host (e.g. RunsOn c8gd.metal-24xl) for low-variance
# measurements and mounts/discovers local NVMe instance-store drives for t4's disk tier.
#
# Writes /tmp/t4-benchmark.env with:
#   HOUSEKEEPING_CPUS, BENCH_CPUS, T4_BENCH_NVME_DIRS, T4_BENCH_NVME_BACKED
set -Eeuo pipefail

if [ "$EUID" -ne 0 ]; then
    echo "setup-metal.sh must run as root" >&2
    exit 1
fi

sysfs_write() {
    [[ -n "${2:-}" && -w "$1" ]] && echo "$2" > "$1" || true
}

expand_cpulist() {
    [[ -n "${1:-}" ]] || return 0
    local parts part
    IFS=, read -ra parts <<< "$1"
    for part in "${parts[@]}"; do
        if [[ "$part" == *-* ]]; then
            seq "${part%-*}" "${part#*-}"
        else
            echo "$part"
        fi
    done
}

# 1. Stabilize CPU clocks and kernel VM/scheduler behavior.
sysfs_write /sys/devices/system/cpu/intel_pstate/no_turbo 1
sysfs_write /sys/devices/system/cpu/cpufreq/boost 0
for policy in /sys/devices/system/cpu/cpufreq/policy*; do
    [[ -d "$policy" ]] || continue
    sysfs_write "$policy/scaling_governor" performance
    sysfs_write "$policy/scaling_min_freq" "$(cat "$policy/scaling_max_freq" 2>/dev/null || true)"
done

sysctl -w vm.swappiness=0 >/dev/null || true
swapoff -a 2>/dev/null || true
sysctl -w kernel.numa_balancing=0 >/dev/null || true
sysctl -w kernel.randomize_va_space=0 >/dev/null || true
sysctl -w kernel.sched_autogroup_enabled=0 >/dev/null || true
sysctl -w kernel.timer_migration=0 >/dev/null || true
dmesg -n 1 || true

# Stop noisy background services.
for unit in \
    apparmor \
    ModemManager \
    irqbalance \
    apt-daily.service \
    apt-daily-upgrade.service \
    apt-daily.timer \
    apt-daily-upgrade.timer \
    motd-news.service \
    motd-news.timer \
    apport
do
    systemctl disable --now "$unit" 2>/dev/null || true
    systemctl mask "$unit" 2>/dev/null || true
done
command -v aa-teardown >/dev/null 2>&1 && aa-teardown 2>/dev/null || true

# Allow unlimited locked memory for io_uring rings.
cat > /etc/security/limits.d/99-t4-benchmark.conf <<'EOF'
* soft memlock unlimited
* hard memlock unlimited
root soft memlock unlimited
root hard memlock unlimited
EOF

# 2. Split CPUs between housekeeping and benchmarks.
node_dirs=(/sys/devices/system/node/node[0-9]*)
if [[ ${#node_dirs[@]} -gt 1 && -r "${node_dirs[1]:-}/cpulist" ]]; then
    BENCH_CPUS="$(cat /sys/devices/system/node/node0/cpulist)"
    HOUSEKEEPING_CPUS="$(cat /sys/devices/system/node/node[1-9]*/cpulist | paste -sd, -)"
else
    HOUSEKEEPING_CPUS="$(expand_cpulist "$(cat /sys/devices/system/cpu/cpu{0,1}/topology/thread_siblings_list 2>/dev/null | paste -sd, -)" | sort -un | paste -sd, -)"
    if [[ -z "$HOUSEKEEPING_CPUS" ]]; then
        HOUSEKEEPING_CPUS="0"
    fi
    bench=()
    for cpu in $(expand_cpulist "$(cat /sys/devices/system/cpu/online)"); do
        [[ ",$HOUSEKEEPING_CPUS," == *",$cpu,"* ]] || bench+=("$cpu")
    done
    BENCH_CPUS="$(IFS=,; echo "${bench[*]}")"
fi

# Spread NIC and NVMe completion IRQs across BENCH_CPUS; move all other IRQs to HOUSEKEEPING_CPUS.
declare -A BENCH_IRQS=()
bench_cpu_arr=()
while IFS= read -r cpu; do
    [[ -n "$cpu" ]] && bench_cpu_arr+=("$cpu")
done < <(expand_cpulist "$BENCH_CPUS")

irq_idx=0
for msi in /sys/class/net/*/device/msi_irqs/* /sys/class/nvme/*/device/msi_irqs/*; do
    [[ -e "$msi" && ${#bench_cpu_arr[@]} -gt 0 ]] || continue
    irq="${msi##*/}"
    BENCH_IRQS["$irq"]=1
    echo "${bench_cpu_arr[irq_idx % ${#bench_cpu_arr[@]}]}" > "/proc/irq/$irq/smp_affinity_list" 2>/dev/null || true
    irq_idx=$((irq_idx + 1))
done

for f in /proc/irq/[0-9]*/smp_affinity_list; do
    [[ -e "$f" ]] || continue
    irq="${f#/proc/irq/}"
    irq="${irq%%/*}"
    [[ -n "${BENCH_IRQS[$irq]:-}" ]] && continue
    echo "$HOUSEKEEPING_CPUS" > "$f" 2>/dev/null || true
done

if command -v python3 >/dev/null 2>&1; then
    wq_mask="$(expand_cpulist "$HOUSEKEEPING_CPUS" \
        | python3 -c 'import sys; print(f"{sum(1 << int(l) for l in sys.stdin if l.strip()):x}")' || true)"
    sysfs_write /sys/devices/virtual/workqueue/cpumask "$wq_mask"
fi

# Keep background daemons and the runner agent on HOUSEKEEPING_CPUS.
mkdir -p /etc/systemd/system.conf.d
cat > /etc/systemd/system.conf.d/99-t4-benchmark.conf <<EOF
[Manager]
CPUAffinity=$HOUSEKEEPING_CPUS
EOF
systemctl daemon-reexec 2>/dev/null || true
for pid_dir in /proc/[0-9]*; do
    taskset -a -pc "$HOUSEKEEPING_CPUS" "${pid_dir##*/}" >/dev/null 2>&1 || true
done

# 3. Discover and mount local AWS NVMe instance-store drives at /mnt/t4/<n>
# (or reuse an existing verified NVMe mount such as RunsOn's /mnt/ephemeral RAID0).
is_instance_nvme() {
    local disk="$1" model=""
    [[ -r "/sys/block/${disk}/device/model" ]] || return 1
    model="$(tr -d '\0' < "/sys/block/${disk}/device/model" | sed 's/[[:space:]]*$//')"
    [[ "$model" == "Amazon EC2 NVMe Instance Storage" ]]
}

# Verify a mounted block source (raw disk, partition, or md/dm array) is backed strictly
# by Amazon EC2 NVMe Instance Storage disks.
verify_instance_nvme_source() {
    local src="$1" kname pk base slave slave_name checked=0
    [[ -b "$src" ]] || return 1
    kname="$(lsblk -ndo KNAME "$src" 2>/dev/null || true)"
    [[ -n "$kname" ]] || return 1
    pk="$(lsblk -ndo PKNAME "$src" 2>/dev/null || true)"
    base="${pk:-$kname}"
    if [[ -d "/sys/block/${base}/slaves" ]] && compgen -G "/sys/block/${base}/slaves/*" >/dev/null; then
        for slave in "/sys/block/${base}/slaves"/*; do
            [[ -e "$slave" ]] || continue
            slave_name="$(basename "$slave")"
            verify_instance_nvme_source "/dev/${slave_name}" || return 1
            checked=$((checked + 1))
        done
        [[ "$checked" -gt 0 ]]
    else
        is_instance_nvme "$base"
    fi
}

# Find a safe non-system, non-container mountpoint backed strictly by this NVMe disk
# (preferring RunsOn's /mnt/ephemeral over any other mount, and skipping docker/containerd).
find_safe_disk_mount() {
    local disk="$1" node candidate mnt src first_safe=""
    local nodes=()
    while IFS= read -r node; do
        [[ -n "$node" ]] && nodes+=("$node")
    done < <(lsblk -nr -o KNAME "/dev/${disk}" 2>/dev/null || true)

    for node in "${nodes[@]+"${nodes[@]}"}"; do
        candidate="/dev/${node}"
        [[ -b "$candidate" ]] || continue
        while IFS= read -r mnt; do
            [[ -n "$mnt" ]] || continue
            case "$mnt" in
                /|/boot|/boot/*|/dev|/dev/*|/proc|/proc/*|/run|/run/*|/sys|/sys/*|/var/lib/docker|/var/lib/docker/*|/var/lib/containerd|/var/lib/containerd/*)
                    continue
                    ;;
            esac
            src="$(findmnt --nofsroot -no SOURCE --target "$mnt" 2>/dev/null || true)"
            verify_instance_nvme_source "$src" || continue
            if [[ "$mnt" == "/mnt/ephemeral" ]]; then
                echo "$mnt"
                return 0
            fi
            [[ -z "$first_safe" ]] && first_safe="$mnt"
        done < <(findmnt --nofsroot -rn -S "$candidate" -o TARGET 2>/dev/null || true)
    done

    [[ -n "$first_safe" ]] && echo "$first_safe"
}

# Check whether a path equals or resides underneath a given directory.
path_under_dir() {
    local raw_path="$1" dir="${2%/}" resolved=""
    [[ -n "$raw_path" ]] || return 1
    if [[ "$raw_path" == "$dir" || "$raw_path" == "$dir/"* ]]; then
        return 0
    fi
    if command -v readlink >/dev/null 2>&1; then
        resolved="$(readlink -f "$raw_path" 2>/dev/null || true)"
        [[ -n "$resolved" && ( "$resolved" == "$dir" || "$resolved" == "$dir/"* ) ]] && return 0
    fi
    return 1
}

# Check that a mounted directory contains no files or subdirectories other than an optional
# empty, non-symlink top-level `lost+found` directory, failing closed on any stat/readdir error.
is_empty_filesystem_root() {
    command -v python3 >/dev/null 2>&1 || return 1
    python3 - "$1" <<'PY'
import os, stat, sys

root = sys.argv[1]
try:
    if not stat.S_ISDIR(os.lstat(root).st_mode):
        sys.exit(1)
    with os.scandir(root) as entries:
        for entry in entries:
            if entry.name != "lost+found" or not entry.is_dir(follow_symlinks=False):
                sys.exit(1)
            with os.scandir(entry.path) as lf_entries:
                if any(True for _ in lf_entries):
                    sys.exit(1)
except OSError:
    sys.exit(1)
PY
}

# Dismantle RunsOn's pre-created /mnt/ephemeral md RAID0 when it is strictly backed by
# EC2 NVMe Instance Storage, confirmed raid0, mounted at FSROOT=/, and completely empty/unused
# by the runner, then format and mount each physical NVMe drive individually at /mnt/t4/<n> so
# t4 can exercise multi-drive ChunkStriping + multi-fd io_uring.
dismantle_unused_ephemeral_raid() {
    local ephemeral="/mnt/ephemeral"
    mountpoint -q "$ephemeral" 2>/dev/null || return 0

    local src fsroot md_kname raid_level=""
    src="$(findmnt --nofsroot -no SOURCE --mountpoint "$ephemeral" 2>/dev/null || true)"
    fsroot="$(findmnt -no FSROOT --mountpoint "$ephemeral" 2>/dev/null || true)"
    [[ -n "$src" && -b "$src" ]] || return 0
    if [[ "$fsroot" != "/" ]]; then
        echo "setup-metal.sh: ${ephemeral} is a bind/sub-tree mount (FSROOT='${fsroot:-unknown}'); keeping existing mount" >&2
        return 0
    fi
    md_kname="$(lsblk -ndo KNAME "$src" 2>/dev/null || true)"
    [[ "$md_kname" == md* && -d "/sys/block/${md_kname}/slaves" ]] || return 0

    if [[ -r "/sys/block/${md_kname}/md/level" ]]; then
        raid_level="$(tr -d '[:space:]' < "/sys/block/${md_kname}/md/level")"
    fi
    if [[ "$raid_level" != "raid0" ]]; then
        echo "setup-metal.sh: ${ephemeral} (/dev/${md_kname}) level is '${raid_level:-unknown}', not raid0; keeping existing mount" >&2
        return 0
    fi

    if ! verify_instance_nvme_source "/dev/${md_kname}"; then
        echo "setup-metal.sh: ${ephemeral} (${src}) is not strictly EC2 NVMe instance storage; keeping existing mount" >&2
        return 0
    fi

    local slave slave_name holder
    local md_slaves=()
    for slave in "/sys/block/${md_kname}/slaves"/*; do
        [[ -e "$slave" ]] || continue
        slave_name="$(basename "$slave")"
        if ! is_instance_nvme "$slave_name" || [[ ! -b "/dev/${slave_name}" ]]; then
            echo "setup-metal.sh: ${ephemeral} slave ${slave_name} is not a raw EC2 NVMe disk; keeping existing mount" >&2
            return 0
        fi
        for holder in "/sys/block/${slave_name}/holders"/*; do
            [[ -e "$holder" ]] || continue
            if [[ "$(basename "$holder")" != "$md_kname" ]]; then
                echo "setup-metal.sh: ${ephemeral} slave ${slave_name} has another holder ($(basename "$holder")); keeping existing mount" >&2
                return 0
            fi
        done
        md_slaves+=("$slave_name")
    done
    [[ ${#md_slaves[@]} -gt 0 ]] || return 0

    local env_path
    for env_path in "${GITHUB_WORKSPACE:-}" "${RUNNER_TEMP:-}" "${HOME:-}" "${PWD:-}"; do
        if path_under_dir "$env_path" "$ephemeral"; then
            echo "setup-metal.sh: ${ephemeral} is in use by runner path (${env_path}); keeping existing mount" >&2
            return 0
        fi
    done

    local submounts=""
    submounts="$(findmnt --nofsroot -rn -R -o TARGET "$ephemeral" 2>/dev/null || true)"
    if [[ "$(printf '%s\n' "$submounts" | awk 'NF' | wc -l)" -gt 1 ]]; then
        echo "setup-metal.sh: ${ephemeral} has active submounts; keeping existing mount" >&2
        return 0
    fi

    if command -v fuser >/dev/null 2>&1 && fuser -m "$ephemeral" >/dev/null 2>&1; then
        echo "setup-metal.sh: ${ephemeral} is busy (fuser reported active processes); keeping existing mount" >&2
        return 0
    fi

    # Require positive evidence that the mounted filesystem root is readable and empty
    # (allowing only an empty, non-symlink top-level `lost+found` directory).
    if ! is_empty_filesystem_root "$ephemeral"; then
        echo "setup-metal.sh: ${ephemeral} is non-empty or unreadable; keeping existing mount" >&2
        return 0
    fi

    if ! command -v mdadm >/dev/null 2>&1; then
        echo "setup-metal.sh: mdadm not found; keeping existing ${ephemeral} mount" >&2
        return 0
    fi

    # Ensure mkfs.xfs is installed BEFORE unmounting or stopping the array.
    if ! command -v mkfs.xfs >/dev/null 2>&1; then
        if ! (apt-get update -qq && apt-get install -y -qq xfsprogs >/dev/null); then
            echo "setup-metal.sh: xfsprogs unavailable; keeping existing ${ephemeral} mount" >&2
            return 0
        fi
    fi

    if ! umount "$ephemeral" 2>/dev/null; then
        echo "setup-metal.sh: failed to unmount ${ephemeral} (busy); keeping existing mount" >&2
        return 0
    fi

    if ! mdadm --stop "/dev/${md_kname}" >/dev/null 2>&1; then
        echo "setup-metal.sh: mdadm --stop /dev/${md_kname} failed; remounting ${ephemeral}" >&2
        mount "/dev/${md_kname}" "$ephemeral" 2>/dev/null || true
        return 0
    fi
    command -v udevadm >/dev/null 2>&1 && udevadm settle 2>/dev/null || true

    local slave_dev mount_point next_idx="$mount_index"
    local staged_mounts=()
    local staged_disks=()
    for slave_name in "${md_slaves[@]}"; do
        slave_dev="/dev/${slave_name}"
        mdadm --zero-superblock --force "$slave_dev" >/dev/null 2>&1 || true
        command -v wipefs >/dev/null 2>&1 && wipefs -a "$slave_dev" >/dev/null 2>&1 || true
        while mountpoint -q "/mnt/t4/${next_idx}" 2>/dev/null; do
            next_idx=$((next_idx + 1))
        done
        mount_point="/mnt/t4/${next_idx}"
        next_idx=$((next_idx + 1))
        if ! mkfs.xfs -f -K "$slave_dev" >/dev/null || ! mkdir -p "$mount_point" || ! mount -o noatime "$slave_dev" "$mount_point"; then
            echo "setup-metal.sh: fatal error formatting/mounting ${slave_dev} at ${mount_point} after stopping /dev/${md_kname}" >&2
            local m
            for m in "${staged_mounts[@]+"${staged_mounts[@]}"}"; do
                umount "$m" 2>/dev/null || true
            done
            exit 1
        fi
        chmod 1777 "$mount_point"
        staged_mounts+=("$mount_point")
        staged_disks+=("$slave_name")
    done

    mount_index="$next_idx"
    nvme_dirs+=("${staged_mounts[@]}")
    for slave_name in "${staged_disks[@]}"; do
        handled_disks["$slave_name"]=1
    done
    echo "setup-metal.sh: dismantled empty ${ephemeral} (/dev/${md_kname}) into ${#staged_mounts[@]} physical NVMe drives" >&2
}

nvme_dirs=()
nvme_backed="false"

# Collect all physical EC2 NVMe instance-store block devices.
raw_nvmes=()
for block_dir in /sys/block/nvme*; do
    [[ -d "$block_dir" ]] || continue
    name="$(basename "$block_dir")"
    if is_instance_nvme "$name"; then
        raw_nvmes+=("$name")
    fi
done

if [[ ${#raw_nvmes[@]} -gt 0 ]]; then
    mount_index=0
    declare -A seen_mounts=()
    declare -A handled_disks=()

    dismantle_unused_ephemeral_raid

    for disk in "${raw_nvmes[@]}"; do
        [[ -n "${handled_disks[$disk]:-}" ]] && continue
        dev="/dev/${disk}"
        existing_mount="$(find_safe_disk_mount "$disk" || true)"
        if [[ -n "$existing_mount" ]]; then
            if [[ -z "${seen_mounts[$existing_mount]:-}" ]]; then
                seen_mounts["$existing_mount"]=1
                bench_dir="${existing_mount%/}/t4-bench"
                mkdir -p "$bench_dir"
                chmod 1777 "$bench_dir"
                nvme_dirs+=("$bench_dir")
            fi
            continue
        fi

        # Skip any disk that has partitions, holders (e.g. md/dm), or an excluded mount.
        if ! tree_lines="$(lsblk -nr -o KNAME "$dev" 2>/dev/null)" \
            || [[ "$(printf '%s\n' "$tree_lines" | awk 'NF' | wc -l)" -gt 1 ]] \
            || compgen -G "/sys/block/${disk}/holders/*" >/dev/null \
            || ! mount_table="$(findmnt --nofsroot -rn -o SOURCE,TARGET 2>/dev/null)" \
            || [[ -z "$mount_table" ]] \
            || awk -v dev="$dev" '$1 == dev { found=1 } END { exit !found }' <<< "$mount_table"; then
            echo "setup-metal.sh: skipping ${dev} (occupied by partition, holder, or excluded mount)" >&2
            continue
        fi

        blkid_rc=0
        blkid -p "$dev" >/dev/null 2>&1 || blkid_rc=$?
        if [[ "$blkid_rc" -eq 2 ]]; then
            if ! command -v mkfs.xfs >/dev/null 2>&1; then
                apt-get update -qq && apt-get install -y -qq xfsprogs >/dev/null
            fi
            # Omit -f so mkfs.xfs itself refuses to overwrite any existing filesystem or partition table.
            mkfs.xfs -K "$dev" >/dev/null
        elif [[ "$blkid_rc" -ne 0 ]]; then
            echo "setup-metal.sh: skipping ${dev} (blkid -p exit ${blkid_rc})" >&2
            continue
        fi

        while mountpoint -q "/mnt/t4/${mount_index}"; do
            mount_index=$((mount_index + 1))
        done
        mount_point="/mnt/t4/${mount_index}"
        mount_index=$((mount_index + 1))
        mkdir -p "$mount_point"
        mount -o noatime "$dev" "$mount_point"
        chmod 1777 "$mount_point"
        nvme_dirs+=("$mount_point")
    done

    if [[ ${#nvme_dirs[@]} -gt 0 ]]; then
        nvme_backed="true"
    fi
fi

if [[ ${#nvme_dirs[@]} -eq 0 ]]; then
    echo "setup-metal.sh: no EC2 NVMe instance-store drives found; falling back to /tmp/t4-bench-disk/0" >&2
    mkdir -p /tmp/t4-bench-disk/0
    chmod 1777 /tmp/t4-bench-disk/0
    nvme_dirs=(/tmp/t4-bench-disk/0)
    nvme_backed="false"
fi

write_precond_file() {
    local target="$1"
    local bytes="$2"
    local blocks="$3"
    local direct="$4"
    local -a dd_args=(
        "of=${target}"
        "bs=16M"
        "count=${blocks}"
        "iflag=fullblock"
        "conv=fdatasync"
        "status=none"
    )
    if [[ "$direct" == "true" ]]; then
        dd_args+=("oflag=direct")
    fi
    if command -v openssl >/dev/null 2>&1; then
        head -c "$bytes" /dev/zero \
            | openssl enc -aes-256-ctr -pass pass:t4-bench-slc-precondition -nosalt 2>/dev/null \
            | dd "${dd_args[@]}"
    else
        dd if=/dev/urandom "${dd_args[@]}"
    fi
}

# Precondition the primary NVMe drive past its ~40 GiB virgin dynamic pSLC cache once before
# paired Base/Head runs so both runs allocate and write in steady-state post-pSLC NAND.
precondition_nvme_slc() {
    local primary_nvme_dir="${nvme_dirs[0]}"
    local precond_file="${primary_nvme_dir}/.t4-nvme-slc-precondition"
    local precond_mib=49152
    local precond_blocks=$((precond_mib / 16))
    local precond_bytes=$((precond_mib * 1024 * 1024))
    local min_avail_kib=$((400 * 1024 * 1024))
    local existing_bytes=0

    if [[ -f "$precond_file" && ! -L "$precond_file" ]]; then
        existing_bytes="$(stat -c '%s' "$precond_file" 2>/dev/null || echo 0)"
        if [[ "$existing_bytes" =~ ^[0-9]+$ && "$existing_bytes" -ge "$precond_bytes" ]]; then
            echo "setup-metal.sh: ${precond_file} already present (${existing_bytes} bytes); skipping NVMe pSLC preconditioning" >&2
            return 0
        fi
        rm -f "$precond_file"
    elif [[ -L "$precond_file" ]]; then
        rm -f "$precond_file"
    fi

    local avail_kib=""
    avail_kib="$(df -Pk "$primary_nvme_dir" | awk 'NR==2 {print $4}')"
    if [[ ! "$avail_kib" =~ ^[0-9]+$ || "$avail_kib" -lt "$min_avail_kib" ]]; then
        echo "setup-metal.sh: skipping NVMe pSLC preconditioning on ${primary_nvme_dir} (available ${avail_kib:-unknown} KiB < ${min_avail_kib} KiB)" >&2
        return 0
    fi

    local start_s="$SECONDS"
    local wrote="false"
    if write_precond_file "$precond_file" "$precond_bytes" "$precond_blocks" "true" 2>/dev/null; then
        wrote="true"
    else
        rm -f "$precond_file"
        if write_precond_file "$precond_file" "$precond_bytes" "$precond_blocks" "false"; then
            sync
            wrote="true"
        fi
    fi

    local final_bytes=0
    if [[ "$wrote" == "true" && -f "$precond_file" ]]; then
        final_bytes="$(stat -c '%s' "$precond_file" 2>/dev/null || echo 0)"
    fi
    if [[ "$wrote" != "true" || ! "$final_bytes" =~ ^[0-9]+$ || "$final_bytes" -lt "$precond_bytes" ]]; then
        rm -f "$precond_file"
        echo "setup-metal.sh: failed to precondition NVMe pSLC at ${precond_file}" >&2
        return 1
    fi

    chmod 0644 "$precond_file"
    local elapsed_s=$((SECONDS - start_s))
    local precond_gib=$((precond_mib / 1024))
    echo "setup-metal.sh: preconditioned NVMe pSLC with ${precond_gib} GiB at ${precond_file} in ${elapsed_s}s" >&2
}

if [[ "$nvme_backed" == "true" && ${#nvme_dirs[@]} -gt 0 ]]; then
    precondition_nvme_slc
fi

T4_BENCH_NVME_DIRS="$(IFS=:; echo "${nvme_dirs[*]}")"
cat > /tmp/t4-benchmark.env <<EOF
HOUSEKEEPING_CPUS=$HOUSEKEEPING_CPUS
BENCH_CPUS=$BENCH_CPUS
T4_BENCH_NVME_DIRS=$T4_BENCH_NVME_DIRS
T4_BENCH_NVME_BACKED=$nvme_backed
EOF
chmod 0644 /tmp/t4-benchmark.env

echo "Benchmark machine configured:"
cat /tmp/t4-benchmark.env
