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

# 3. Discover and mount local AWS NVMe instance-store drives at /mnt/t4/<n>.
is_instance_nvme() {
    local disk="$1" model=""
    [[ -r "/sys/block/${disk}/device/model" ]] || return 1
    model="$(tr -d '\0' < "/sys/block/${disk}/device/model" | sed 's/[[:space:]]*$//')"
    [[ "$model" == "Amazon EC2 NVMe Instance Storage" ]]
}

# Probe a block device read-only and classify it as "blank", "filesystem", or "occupied".
# Explicitly reads the first and last 1 MiB to catch block I/O errors that util-linux
# wipefs/blkid can ignore, then requires wipefs -n and blkid -p (both with empty stderr)
# to agree, failing closed (non-zero return) on any probe error or disagreement.
probe_disk_state() {
    local dev="$1"
    local size_bytes="" skip_blocks=0
    local wipefs_out="" wipefs_err="" blkid_out="" blkid_err="" blkid_rc=0 err_file=""
    command -v blockdev >/dev/null 2>&1 || return 1
    command -v dd >/dev/null 2>&1 || return 1
    command -v wipefs >/dev/null 2>&1 || return 1
    command -v blkid >/dev/null 2>&1 || return 1

    if ! size_bytes="$(blockdev --getsize64 "$dev" 2>/dev/null)" \
        || [[ ! "$size_bytes" =~ ^[0-9]+$ ]] \
        || [[ "$size_bytes" -lt 1048576 ]]; then
        return 1
    fi
    if ! dd if="$dev" of=/dev/null bs=4096 count=256 iflag=fullblock status=none 2>/dev/null; then
        return 1
    fi
    skip_blocks=$(( (size_bytes / 4096) - 256 ))
    if ! dd if="$dev" of=/dev/null bs=4096 skip="$skip_blocks" count=256 iflag=fullblock status=none 2>/dev/null; then
        return 1
    fi

    err_file="$(mktemp)" || return 1
    if ! wipefs_out="$(wipefs -n --noheadings "$dev" 2>"$err_file")"; then
        rm -f "$err_file"
        return 1
    fi
    if ! wipefs_err="$(cat "$err_file")"; then
        rm -f "$err_file"
        return 1
    fi
    if [[ -n "$wipefs_err" ]]; then
        rm -f "$err_file"
        return 1
    fi

    blkid_out="$(blkid -p -o export "$dev" 2>"$err_file")" || blkid_rc=$?
    if ! blkid_err="$(cat "$err_file")"; then
        rm -f "$err_file"
        return 1
    fi
    rm -f "$err_file"
    if [[ -n "$blkid_err" ]]; then
        return 1
    fi

    if [[ -z "$wipefs_out" ]]; then
        if [[ "$blkid_rc" -eq 2 ]]; then
            echo "blank"
            return 0
        fi
        return 1
    fi
    if [[ "$blkid_rc" -ne 0 ]]; then
        return 1
    fi
    if printf '%s\n' "$blkid_out" | grep -q '^PTTYPE='; then
        echo "occupied"
        return 0
    fi
    if printf '%s\n' "$blkid_out" | grep -qx 'USAGE=filesystem'; then
        echo "filesystem"
        return 0
    fi
    echo "occupied"
    return 0
}

# Verify that a mounted block source (raw NVMe, partition, or nested md/dm array) is backed
# strictly by Amazon EC2 NVMe Instance Storage disks.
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

# RunsOn automatically combines EC2 NVMe instance-store drives into a RAID0 array
# (/dev/md0 mounted at /mnt/ephemeral, plus bind mounts for docker/containerd). When
# that array is strictly RAID0 over whole EC2 NVMe instance-store disks, mounted at
# /mnt/ephemeral (and optionally docker/containerd) with no foreign submounts and not
# backing /, /tmp, /home/runner, GITHUB_WORKSPACE, or RUNNER_TEMP, disassemble it so t4
# stripes directly across independent NVMe drives without software RAID overhead.
try_disassemble_instance_md() {
    command -v mdadm >/dev/null 2>&1 || return 0
    command -v findmnt >/dev/null 2>&1 || return 0
    command -v wipefs >/dev/null 2>&1 || return 0

    local protected_sources=() path src
    for path in "/" "/tmp" "/home/runner" "${GITHUB_WORKSPACE:-}" "${RUNNER_TEMP:-}"; do
        [[ -n "$path" && -e "$path" ]] || continue
        if ! src="$(findmnt --nofsroot -no SOURCE --target "$path" 2>/dev/null)" || [[ -z "$src" ]]; then
            echo "setup-metal.sh: could not determine backing source for ${path}; refusing RAID teardown" >&2
            return 0
        fi
        protected_sources+=("$src")
    done

    local md_dir md_name md_dev level slave slave_name slave_pk slave_devs slave_dev
    local findmnt_out line target fsroot opts saw_ephemeral safe_to_split
    local targets target_fsroots target_opts active_units unit unmount_ok unmounted_indices
    local submount_out sub_src idx restore_target restore_fsroot restore_opts
    for md_dir in /sys/block/md*; do
        [[ -d "$md_dir/slaves" ]] || continue
        md_name="$(basename "$md_dir")"
        md_dev="/dev/${md_name}"
        [[ -b "$md_dev" ]] || continue

        # Require an unpartitioned, unheld RAID0 array.
        [[ -r "${md_dir}/md/level" ]] || continue
        level="$(cat "${md_dir}/md/level" 2>/dev/null || true)"
        [[ "$level" == "raid0" ]] || continue
        if compgen -G "/dev/${md_name}p*" >/dev/null || compgen -G "${md_dir}/holders/*" >/dev/null; then
            continue
        fi

        # Skip if any protected path lives on this md array.
        safe_to_split="true"
        for src in "${protected_sources[@]}"; do
            if [[ "$src" == "$md_dev" || "$src" == "${md_dev}p"* ]]; then
                safe_to_split="false"
                break
            fi
        done
        [[ "$safe_to_split" == "true" ]] || continue

        # Verify every slave of this md array is a whole EC2 NVMe instance-store disk.
        slave_devs=()
        for slave in "$md_dir/slaves"/*; do
            [[ -e "$slave" ]] || continue
            slave_name="$(basename "$slave")"
            if ! slave_pk="$(lsblk -ndo PKNAME "/dev/${slave_name}" 2>/dev/null)"; then
                safe_to_split="false"
                break
            fi
            if [[ -n "$slave_pk" ]] || ! is_instance_nvme "$slave_name"; then
                safe_to_split="false"
                break
            fi
            slave_devs+=("/dev/${slave_name}")
        done
        [[ "$safe_to_split" == "true" && ${#slave_devs[@]} -gt 0 ]] || continue

        # Fail closed if findmnt fails; require at least /mnt/ephemeral and only allowed targets.
        if ! findmnt_out="$(findmnt -rn -S "$md_dev" -o TARGET,FSROOT,OPTIONS 2>/dev/null)"; then
            continue
        fi
        targets=()
        target_fsroots=()
        target_opts=()
        saw_ephemeral="false"
        while IFS= read -r line; do
            [[ -n "$line" ]] || continue
            read -r target fsroot opts <<< "$line"
            if [[ -z "$target" || "$fsroot" != /* ]]; then
                safe_to_split="false"
                break
            fi
            case "$target" in
                /mnt/ephemeral)
                    if [[ "$fsroot" != "/" ]]; then
                        safe_to_split="false"
                        break
                    fi
                    saw_ephemeral="true"
                    targets+=("$target")
                    target_fsroots+=("$fsroot")
                    target_opts+=("$opts")
                    ;;
                /mnt/ephemeral/*|/var/lib/docker|/var/lib/docker/*|/var/lib/containerd|/var/lib/containerd/*)
                    targets+=("$target")
                    target_fsroots+=("$fsroot")
                    target_opts+=("$opts")
                    ;;
                *)
                    safe_to_split="false"
                    break
                    ;;
            esac
        done <<< "$(printf '%s\n' "$findmnt_out" | sort -ru)"
        [[ "$safe_to_split" == "true" && "$saw_ephemeral" == "true" && ${#targets[@]} -gt 0 ]] || continue

        # Preflight: refuse teardown if /mnt/ephemeral already has submounts from another source.
        if ! submount_out="$(findmnt --nofsroot -rn -R -o SOURCE /mnt/ephemeral 2>/dev/null)"; then
            continue
        fi
        while IFS= read -r sub_src; do
            [[ -n "$sub_src" ]] || continue
            if [[ "$sub_src" != "$md_dev" ]]; then
                safe_to_split="false"
                break
            fi
        done <<< "$submount_out"
        [[ "$safe_to_split" == "true" ]] || continue

        echo "setup-metal.sh: disassembling RunsOn RAID0 array ${md_dev} (${slave_devs[*]}) into independent XFS NVMe mounts" >&2

        # Record active container units so we can restore them if teardown aborts.
        active_units=()
        for unit in docker.socket docker.service containerd.service; do
            if systemctl is-active --quiet "$unit" 2>/dev/null; then
                active_units+=("$unit")
            fi
        done
        for unit in "${active_units[@]+"${active_units[@]}"}"; do
            systemctl stop "$unit" 2>/dev/null || true
        done

        # After stopping docker/containerd, confirm no target still has foreign submounts.
        for target in "${targets[@]}"; do
            if ! submount_out="$(findmnt --nofsroot -rn -R -o SOURCE "$target" 2>/dev/null)"; then
                safe_to_split="false"
                break
            fi
            while IFS= read -r sub_src; do
                [[ -n "$sub_src" ]] || continue
                if [[ "$sub_src" != "$md_dev" ]]; then
                    echo "setup-metal.sh: ${target} has non-${md_dev} submount (${sub_src}); aborting RAID teardown" >&2
                    safe_to_split="false"
                    break 2
                fi
            done <<< "$submount_out"
        done

        unmount_ok="true"
        unmounted_indices=()
        if [[ "$safe_to_split" == "true" ]]; then
            for ((idx = 0; idx < ${#targets[@]}; idx++)); do
                target="${targets[idx]}"
                if mountpoint -q "$target"; then
                    if umount "$target" 2>/dev/null; then
                        unmounted_indices+=("$idx")
                    else
                        echo "setup-metal.sh: could not unmount ${target}; restoring ${md_dev} mounts" >&2
                        unmount_ok="false"
                        break
                    fi
                fi
            done
        else
            unmount_ok="false"
        fi

        if [[ "$unmount_ok" == "true" ]] && mdadm --stop "$md_dev" >/dev/null 2>&1; then
            # Point of no return: md array is stopped; fail hard if metadata wipe fails.
            local post_wipe_state
            for slave_dev in "${slave_devs[@]}"; do
                mdadm --zero-superblock "$slave_dev" >/dev/null 2>&1 || true
                if ! wipefs -a "$slave_dev" >/dev/null; then
                    echo "setup-metal.sh: ERROR: wipefs -a failed on ${slave_dev} after stopping ${md_dev}" >&2
                    exit 1
                fi
                if ! post_wipe_state="$(probe_disk_state "$slave_dev")" || [[ "$post_wipe_state" != "blank" ]]; then
                    echo "setup-metal.sh: ERROR: expected blank device on ${slave_dev} after wipefs (state=${post_wipe_state:-probe-error})" >&2
                    exit 1
                fi
            done
            udevadm settle 2>/dev/null || true
        else
            echo "setup-metal.sh: keeping ${md_dev} intact; restoring previous mounts and services" >&2
            local restore_ok="true"
            # Restore root-fsroot mounts first (e.g. /mnt/ephemeral), then bind mounts.
            for ((idx = ${#unmounted_indices[@]} - 1; idx >= 0; idx--)); do
                restore_target="${targets[unmounted_indices[idx]]}"
                restore_fsroot="${target_fsroots[unmounted_indices[idx]]}"
                restore_opts="${target_opts[unmounted_indices[idx]]}"
                if [[ "$restore_fsroot" == "/" ]] && ! mountpoint -q "$restore_target"; then
                    if ! mount -o "$restore_opts" "$md_dev" "$restore_target" 2>/dev/null \
                        && ! mount "$md_dev" "$restore_target" 2>/dev/null; then
                        echo "setup-metal.sh: ERROR: failed to restore mount ${restore_target} from ${md_dev}" >&2
                        restore_ok="false"
                    fi
                fi
            done
            for ((idx = ${#unmounted_indices[@]} - 1; idx >= 0; idx--)); do
                restore_target="${targets[unmounted_indices[idx]]}"
                restore_fsroot="${target_fsroots[unmounted_indices[idx]]}"
                if [[ "$restore_fsroot" != "/" ]] && ! mountpoint -q "$restore_target"; then
                    if ! mountpoint -q /mnt/ephemeral \
                        || [[ ! -d "/mnt/ephemeral${restore_fsroot}" ]] \
                        || ! mount --bind "/mnt/ephemeral${restore_fsroot}" "$restore_target" 2>/dev/null; then
                        echo "setup-metal.sh: ERROR: failed to restore bind mount ${restore_target} from /mnt/ephemeral${restore_fsroot}" >&2
                        restore_ok="false"
                    fi
                fi
            done
            if [[ "$restore_ok" != "true" ]]; then
                echo "setup-metal.sh: ERROR: mount rollback failed for ${md_dev}; refusing to restart services" >&2
                exit 1
            fi
            for ((idx = ${#active_units[@]} - 1; idx >= 0; idx--)); do
                if ! systemctl start "${active_units[idx]}"; then
                    echo "setup-metal.sh: ERROR: failed to restart ${active_units[idx]} during rollback" >&2
                    exit 1
                fi
            done
        fi
    done
}

# Find a safe non-system, non-container mountpoint backed strictly by an NVMe disk
# (walking the full lsblk subtree: disk, partitions, and nested md/dm holders).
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

# Check that a disk has no partitions, holders, or active mounts, then probe it ONCE
# and print "blank" or "filesystem". Returns non-zero if occupied or if any probe fails.
classify_unmounted_disk() {
    local disk="$1"
    local dev="/dev/${disk}" tree_lines="" mount_table=""
    local disk_state="" findmnt_rc=0 findmnt_err=""
    command -v findmnt >/dev/null 2>&1 || return 1
    if ! tree_lines="$(lsblk -nr -o KNAME "$dev" 2>/dev/null)"; then
        return 1
    fi
    # Any child device (partition, md/raid, dm/lvm) means the disk is occupied.
    if [[ "$(printf '%s\n' "$tree_lines" | awk 'NF' | wc -l)" -gt 1 ]]; then
        return 1
    fi
    if compgen -G "/sys/block/${disk}/holders/*" >/dev/null; then
        return 1
    fi
    # Confirm findmnt can read the full mount table before trusting an empty device lookup.
    if ! mount_table="$(findmnt --nofsroot -rn -o SOURCE,TARGET 2>/dev/null)" || [[ -z "$mount_table" ]]; then
        return 1
    fi
    if awk -v dev="$dev" '$1 == dev { found=1 } END { exit !found }' <<< "$mount_table"; then
        return 1
    fi
    # Also check canonical device lookup (-S); only exit 1 with empty stderr proves unmounted.
    findmnt_err="$(findmnt --nofsroot -rn -S "$dev" -o TARGET 2>&1 >/dev/null)" || findmnt_rc=$?
    if [[ "$findmnt_rc" -ne 1 || -n "$findmnt_err" ]]; then
        return 1
    fi
    if ! disk_state="$(probe_disk_state "$dev")"; then
        return 1
    fi
    if [[ "$disk_state" != "blank" && "$disk_state" != "filesystem" ]]; then
        return 1
    fi
    echo "$disk_state"
    return 0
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
    try_disassemble_instance_md
    mount_index=0
    declare -A seen_mounts=()

    for disk in "${raw_nvmes[@]}"; do
        dev="/dev/${disk}"
        # Check if this disk (or a partition/md array built on it) has a safe NVMe mount.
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

        # Classify the disk once; refuse any disk with partitions, holders, excluded mounts,
        # non-filesystem signatures, or probe errors.
        if ! disk_state="$(classify_unmounted_disk "$disk")"; then
            echo "setup-metal.sh: skipping ${dev} (occupied or failed safety probe)" >&2
            continue
        fi

        mount_point="/mnt/t4/${mount_index}"
        mount_index=$((mount_index + 1))
        if mountpoint -q "$mount_point"; then
            existing_src="$(findmnt --nofsroot -no SOURCE --target "$mount_point" 2>/dev/null || true)"
            if [[ "$existing_src" != "$dev" ]]; then
                echo "setup-metal.sh: ERROR: ${mount_point} is already mounted from ${existing_src:-unknown}, expected ${dev}" >&2
                exit 1
            fi
        else
            if [[ "$disk_state" == "blank" ]]; then
                if ! command -v mkfs.xfs >/dev/null 2>&1; then
                    apt-get update -qq && apt-get install -y -qq xfsprogs >/dev/null
                fi
                # Deliberately omit -f so mkfs.xfs itself refuses to overwrite any existing signature.
                mkfs.xfs -K "$dev" >/dev/null
            fi
            mkdir -p "$mount_point"
            mount -o noatime "$dev" "$mount_point"
        fi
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
