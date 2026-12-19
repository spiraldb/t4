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
    nvme_backed="true"
    mount_index=0
    declare -A seen_mounts=()

    for disk in "${raw_nvmes[@]}"; do
        dev="/dev/${disk}"
        # Check if this disk (or a partition/md array built on it) is already mounted.
        existing_mount="$(lsblk -nr -o MOUNTPOINT "$dev" 2>/dev/null | awk 'NF && $1 != "/" && $1 !~ /^\/boot/ {print; exit}')"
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

        mount_point="/mnt/t4/${mount_index}"
        mount_index=$((mount_index + 1))
        if ! mountpoint -q "$mount_point"; then
            if ! command -v mkfs.xfs >/dev/null 2>&1; then
                apt-get update -qq && apt-get install -y -qq xfsprogs >/dev/null
            fi
            if ! blkid "$dev" >/dev/null 2>&1; then
                mkfs.xfs -f -K "$dev" >/dev/null
            fi
            mkdir -p "$mount_point"
            mount -o noatime "$dev" "$mount_point"
        fi
        chmod 1777 "$mount_point"
        nvme_dirs+=("$mount_point")
    done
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
