#!/usr/bin/env bash
# Tunes a Linux bare-metal benchmark host (e.g. RunsOn c8gd.metal-24xl or i7i.48xlarge) for
# low-variance measurements and mounts/discovers local NVMe instance-store drives for t4's disk tier.
#
# Requires verified EC2 NVMe instance-store drives and verified CPU/IRQ tuning by default (failing
# closed so CI disk gates never silently benchmark /tmp or run under powersave clocks). Pass
# --allow-tmp-fallback (or set T4_BENCH_ALLOW_TMP_FALLBACK=true) only for local non-NVMe testing.
#
# Writes /tmp/t4-benchmark.env with:
#   HOUSEKEEPING_CPUS, BENCH_CPUS, IRQ_CPUS, T4_BENCH_NVME_DIRS, T4_BENCH_NVME_BACKED,
#   T4_BENCH_NVME_TOPOLOGY, T4_BENCH_RAW_NVME_COUNT, T4_BENCH_CPU_GOVERNOR,
#   T4_BENCH_VERIFIED_IRQS, T4_BENCH_MANAGED_IRQS, T4_BENCH_NVME_FIRMWARE,
#   T4_BENCH_NVME_WRITE_CACHE, T4_BENCH_MD_CHUNK_SIZE, T4_BENCH_EPHEMERAL_FSTYPE
set -Eeuo pipefail

SYSFS_ROOT="${T4_SETUP_SYSFS_ROOT:-/sys}"
PROC_ROOT="${T4_SETUP_PROC_ROOT:-/proc}"
MICRO_BENCH_MIN_CPUS=16
MAX_DEDICATED_IRQ_CPUS=16

sysfs_write() {
    [[ -n "${2:-}" && -w "$1" ]] && echo "$2" > "$1" || true
}

expand_cpulist() {
    local raw="${1:-}"
    raw="${raw//$'\r'/}"
    raw="${raw//$'\n'/}"
    raw="${raw//[[:space:]]/}"
    [[ -n "$raw" ]] || return 0
    local parts part start end
    IFS=, read -ra parts <<< "$raw"
    for part in "${parts[@]}"; do
        if [[ "$part" == *-* ]]; then
            start="${part%-*}"
            end="${part#*-}"
            [[ "$start" =~ ^[0-9]+$ && "$end" =~ ^[0-9]+$ && "$start" -le "$end" ]] || return 1
            seq "$start" "$end"
        else
            [[ "$part" =~ ^[0-9]+$ ]] || return 1
            echo "$part"
        fi
    done
}

# Configure cpufreq policies to `performance` when exposed by the kernel and fail closed if a
# policy refuses or clamps to another governor (unless ALLOW_TMP_FALLBACK=true).
configure_and_verify_cpu_governor() {
    local allow_fallback="${1:-false}"
    local cpufreq_root="${SYSFS_ROOT}/devices/system/cpu"
    sysfs_write "${cpufreq_root}/intel_pstate/no_turbo" 1
    sysfs_write "${cpufreq_root}/cpufreq/boost" 0

    local policies=("${cpufreq_root}"/cpufreq/policy*)
    if [[ ! -d "${policies[0]:-}" ]]; then
        T4_BENCH_CPU_GOVERNOR="firmware-fixed"
    else
        local policy gov_file avail_file avail current
        local checked=0
        for policy in "${policies[@]}"; do
            [[ -d "$policy" ]] || continue
            gov_file="${policy}/scaling_governor"
            [[ -e "$gov_file" ]] || continue
            checked=$((checked + 1))
            avail_file="${policy}/scaling_available_governors"
            if [[ -r "$avail_file" ]]; then
                avail=" $(tr '\r\n' '  ' < "$avail_file") "
                if [[ "$avail" != *" performance "* ]]; then
                    if [[ "$allow_fallback" == "true" || "$allow_fallback" == "1" ]]; then
                        T4_BENCH_CPU_GOVERNOR="fallback-unsupported"
                        continue
                    fi
                    echo "setup-metal.sh: error: ${avail_file} does not offer 'performance' governor (${avail})" >&2
                    return 1
                fi
            fi
            if ! echo performance > "$gov_file" 2>/dev/null; then
                if [[ "$allow_fallback" == "true" || "$allow_fallback" == "1" ]]; then
                    T4_BENCH_CPU_GOVERNOR="fallback-unwritable"
                    continue
                fi
                echo "setup-metal.sh: error: failed to write 'performance' to ${gov_file}" >&2
                return 1
            fi
            current="$(tr -d '\r\n[:space:]' < "$gov_file" 2>/dev/null || true)"
            if [[ "$current" != "performance" ]]; then
                if [[ "$allow_fallback" == "true" || "$allow_fallback" == "1" ]]; then
                    T4_BENCH_CPU_GOVERNOR="fallback-${current:-unknown}"
                    continue
                fi
                echo "setup-metal.sh: error: ${gov_file} read back '${current}' instead of 'performance'" >&2
                return 1
            fi
            sysfs_write "${policy}/energy_performance_preference" performance
            sysfs_write "${policy}/scaling_min_freq" "$(cat "${policy}/scaling_max_freq" 2>/dev/null || true)"
        done
        if [[ "$checked" -eq 0 ]]; then
            T4_BENCH_CPU_GOVERNOR="firmware-fixed"
        else
            T4_BENCH_CPU_GOVERNOR="${T4_BENCH_CPU_GOVERNOR:-performance}"
        fi
    fi

    # Disable deeper cpuidle C-states (state1+) so core wake latency does not pollute QD=1 / tail runs.
    local state_disable
    for state_disable in "${cpufreq_root}"/cpu*/cpuidle/state[1-9]*/disable; do
        [[ -w "$state_disable" ]] || continue
        sysfs_write "$state_disable" 1
    done
}

# Partition CPUs between housekeeping, benchmarks, and NIC/NVMe MSI IRQs.
# Guarantees disjoint, non-empty BENCH_CPUS and IRQ_CPUS (never overlapping on hosts with >2 CPUs,
# and failing closed whenever disjoint sets cannot be formed).
partition_cpus() {
    local sys_cpu="${SYSFS_ROOT}/devices/system/cpu"
    local sys_node="${SYSFS_ROOT}/devices/system/node"
    local online_raw=""
    online_raw="$(cat "${sys_cpu}/online" 2>/dev/null || true)"
    local online_expanded=""
    if ! online_expanded="$(expand_cpulist "$online_raw")" || [[ -z "$online_expanded" ]]; then
        echo "setup-metal.sh: error: unreadable or invalid online CPU list '${online_raw}'" >&2
        return 1
    fi

    local online_cpu_arr=()
    local cpu
    while IFS= read -r cpu; do
        [[ -n "$cpu" ]] && online_cpu_arr+=("$cpu")
    done < <(printf '%s\n' "$online_expanded" | sort -un)

    if [[ ${#online_cpu_arr[@]} -lt 2 ]]; then
        echo "setup-metal.sh: error: need at least 2 online CPUs to form disjoint BENCH_CPUS and IRQ_CPUS (online='${online_raw}')" >&2
        return 1
    fi

    local node_dirs=("${sys_node}"/node[0-9]*)
    HOUSEKEEPING_CPUS=""
    BENCH_CPUS=""
    if [[ ${#node_dirs[@]} -gt 1 && -r "${node_dirs[1]:-}/cpulist" ]]; then
        BENCH_CPUS="$(cat "${sys_node}/node0/cpulist")"
        HOUSEKEEPING_CPUS="$(cat "${sys_node}"/node[1-9]*/cpulist | paste -sd, -)"
    else
        local candidates=()
        local sib01="" sib0="" expanded=""
        sib01="$(cat "${sys_cpu}"/cpu{0,1}/topology/thread_siblings_list 2>/dev/null | paste -sd, - || true)"
        sib0="$(cat "${sys_cpu}/cpu0/topology/thread_siblings_list" 2>/dev/null || true)"
        if [[ -n "$sib01" ]] && expanded="$(expand_cpulist "$sib01" 2>/dev/null)" && [[ -n "$expanded" ]]; then
            candidates+=("$(printf '%s\n' "$expanded" | sort -un | paste -sd, -)")
        fi
        if [[ -n "$sib0" ]] && expanded="$(expand_cpulist "$sib0" 2>/dev/null)" && [[ -n "$expanded" ]]; then
            candidates+=("$(printf '%s\n' "$expanded" | sort -un | paste -sd, -)")
        fi
        if [[ ${#online_cpu_arr[@]} -gt 2 ]]; then
            candidates+=("${online_cpu_arr[0]}")
        fi

        local cand
        local bench=()
        for cand in "${candidates[@]+"${candidates[@]}"}"; do
            [[ -n "$cand" ]] || continue
            bench=()
            for cpu in "${online_cpu_arr[@]}"; do
                [[ ",$cand," == *",$cpu,"* ]] || bench+=("$cpu")
            done
            if [[ ${#bench[@]} -gt 0 ]]; then
                HOUSEKEEPING_CPUS="$cand"
                BENCH_CPUS="$(IFS=,; echo "${bench[*]}")"
                break
            fi
        done
    fi

    local hk_expanded="" bench_expanded=""
    if ! hk_expanded="$(expand_cpulist "$HOUSEKEEPING_CPUS")" || [[ -z "$hk_expanded" ]] \
        || ! bench_expanded="$(expand_cpulist "$BENCH_CPUS")" || [[ -z "$bench_expanded" ]]; then
        echo "setup-metal.sh: error: cannot form disjoint non-empty BENCH_CPUS ('${BENCH_CPUS}') and HOUSEKEEPING_CPUS ('${HOUSEKEEPING_CPUS}') from online='${online_raw}'" >&2
        return 1
    fi

    housekeeping_cpu_arr=()
    while IFS= read -r cpu; do
        [[ -n "$cpu" ]] && housekeeping_cpu_arr+=("$cpu")
    done < <(printf '%s\n' "$hk_expanded" | sort -un)

    bench_cpu_arr=()
    while IFS= read -r cpu; do
        [[ -n "$cpu" ]] && bench_cpu_arr+=("$cpu")
    done < <(printf '%s\n' "$bench_expanded" | sort -un)

    irq_cpu_arr=()
    if [[ ${#housekeeping_cpu_arr[@]} -ge 8 ]]; then
        irq_cpu_arr=("${housekeeping_cpu_arr[@]}")
    elif [[ ${#bench_cpu_arr[@]} -gt $MICRO_BENCH_MIN_CPUS ]]; then
        local spare=$(( ${#bench_cpu_arr[@]} - MICRO_BENCH_MIN_CPUS ))
        local irq_count=$(( spare < MAX_DEDICATED_IRQ_CPUS ? spare : MAX_DEDICATED_IRQ_CPUS ))
        local keep_bench=$(( ${#bench_cpu_arr[@]} - irq_count ))
        irq_cpu_arr=("${bench_cpu_arr[@]:keep_bench:irq_count}")
        bench_cpu_arr=("${bench_cpu_arr[@]:0:keep_bench}")
    else
        irq_cpu_arr=("${housekeeping_cpu_arr[@]}")
    fi

    if [[ ${#bench_cpu_arr[@]} -eq 0 || ${#irq_cpu_arr[@]} -eq 0 ]]; then
        echo "setup-metal.sh: error: cannot form disjoint non-empty BENCH_CPUS and IRQ_CPUS (online='${online_raw}')" >&2
        return 1
    fi

    HOUSEKEEPING_CPUS="$(IFS=,; echo "${housekeeping_cpu_arr[*]}")"
    BENCH_CPUS="$(IFS=,; echo "${bench_cpu_arr[*]}")"
    IRQ_CPUS="$(IFS=,; echo "${irq_cpu_arr[*]}")"

    local bench_csv=",$BENCH_CPUS,"
    for cpu in "${irq_cpu_arr[@]}"; do
        if [[ "$bench_csv" == *",$cpu,"* ]]; then
            echo "setup-metal.sh: error: CPU ${cpu} overlaps BENCH_CPUS ('${BENCH_CPUS}') and IRQ_CPUS ('${IRQ_CPUS}')" >&2
            return 1
        fi
    done
}

# Write a single CPU target to an IRQ's smp_affinity_list without creating missing files.
# Exit codes: 0 = written, 2 = EIO/EPERM (kernel-managed IRQD_AFFINITY_MANAGED vector), 1 = error.
write_irq_affinity() {
    local affinity_file="$1"
    local target_cpu="$2"
    python3 - "$affinity_file" "$target_cpu" <<'PY'
import errno, os, sys

path, cpu = sys.argv[1], sys.argv[2]
payload = f"{cpu}\n".encode()
try:
    fd = os.open(path, os.O_WRONLY | os.O_TRUNC)
    try:
        written = os.write(fd, payload)
        if written != len(payload):
            raise OSError(f"short write ({written}/{len(payload)} bytes)")
    finally:
        os.close(fd)
except OSError as exc:
    if exc.errno in (errno.EIO, errno.EPERM):
        sys.exit(2)
    sys.stderr.write(f"{exc}\n")
    sys.exit(1)
PY
}

# Spread active NIC and NVMe completion IRQs across IRQ_CPUS (off BENCH_CPUS), skipping
# kernel-managed IRQD_AFFINITY_MANAGED vectors (EIO/EPERM on write), fail closed on any other
# affinity write failure or smp_affinity_list readback overlap with BENCH_CPUS, and move
# remaining IRQs to HOUSEKEEPING_CPUS.
assign_and_verify_dedicated_irqs() {
    local proc_irq="${PROC_ROOT}/irq"
    local bench_csv=",$BENCH_CPUS,"
    local dedicated_irqs_csv=","
    local irq_idx=0
    local enumerated_irqs=0
    local verified_irqs=0
    local managed_irqs=0
    local failures=0
    local msi irq target_cpu affinity_file aff_raw aff_cpus cpu irq_failed
    local write_rc write_err

    for msi in "${SYSFS_ROOT}"/class/net/*/device/msi_irqs/* "${SYSFS_ROOT}"/class/nvme/*/device/msi_irqs/*; do
        [[ -e "$msi" ]] || continue
        irq="${msi##*/}"
        [[ "$dedicated_irqs_csv" == *",$irq,"* ]] && continue
        dedicated_irqs_csv+="${irq},"
        enumerated_irqs=$((enumerated_irqs + 1))

        if [[ ! "$irq" =~ ^[0-9]+$ ]]; then
            echo "setup-metal.sh: error: invalid NIC/NVMe MSI IRQ name '${irq}' from ${msi}" >&2
            failures=$((failures + 1))
            continue
        fi

        affinity_file="${proc_irq}/${irq}/smp_affinity_list"
        if [[ ! -e "$affinity_file" || ! -r "$affinity_file" ]]; then
            echo "setup-metal.sh: error: active NIC/NVMe IRQ ${irq} lacks readable ${affinity_file}" >&2
            failures=$((failures + 1))
            continue
        fi

        target_cpu="${irq_cpu_arr[irq_idx % ${#irq_cpu_arr[@]}]}"

        write_rc=0
        write_err="$(write_irq_affinity "$affinity_file" "$target_cpu" 2>&1)" || write_rc=$?
        if [[ "$write_rc" -eq 2 ]]; then
            managed_irqs=$((managed_irqs + 1))
            continue
        elif [[ "$write_rc" -ne 0 ]]; then
            echo "setup-metal.sh: error: failed to write CPU '${target_cpu}' to ${affinity_file}${write_err:+: ${write_err}}" >&2
            failures=$((failures + 1))
            continue
        fi
        irq_idx=$((irq_idx + 1))

        irq_failed=0
        if [[ ! -r "$affinity_file" ]]; then
            echo "setup-metal.sh: error: ${affinity_file} is not readable for verification" >&2
            failures=$((failures + 1))
            irq_failed=1
        else
            aff_raw="$(cat "$affinity_file")"
            if ! aff_cpus="$(expand_cpulist "$aff_raw")" || [[ -z "$aff_cpus" ]]; then
                echo "setup-metal.sh: error: IRQ ${irq} (${affinity_file}) returned invalid affinity list '${aff_raw}'" >&2
                failures=$((failures + 1))
                irq_failed=1
            else
                while IFS= read -r cpu; do
                    [[ -n "$cpu" ]] || continue
                    if [[ "$bench_csv" == *",$cpu,"* ]]; then
                        echo "setup-metal.sh: error: active NIC/NVMe IRQ ${irq} (${affinity_file}='${aff_raw}') overlaps BENCH_CPUS ('${BENCH_CPUS}') on CPU ${cpu}" >&2
                        failures=$((failures + 1))
                        irq_failed=1
                        break
                    fi
                done <<< "$aff_cpus"
            fi
        fi

        if [[ "$irq_failed" -eq 0 ]]; then
            verified_irqs=$((verified_irqs + 1))
        fi
    done

    if [[ "$failures" -gt 0 ]]; then
        echo "setup-metal.sh: error: ${failures} NIC/NVMe IRQ affinity assignment/verification failure(s) (${verified_irqs}/${enumerated_irqs} verified, ${managed_irqs} kernel-managed)" >&2
        return 1
    fi

    T4_BENCH_VERIFIED_IRQS="$verified_irqs"
    T4_BENCH_MANAGED_IRQS="$managed_irqs"

    local f
    for f in "${proc_irq}"/[0-9]*/smp_affinity_list; do
        [[ -e "$f" ]] || continue
        irq="${f#${proc_irq}/}"
        irq="${irq%%/*}"
        [[ "$dedicated_irqs_csv" == *",$irq,"* ]] && continue
        echo "$HOUSEKEEPING_CPUS" > "$f" 2>/dev/null || true
    done
}

# Normalize a sysfs token for env/JSON observability (strip NUL/CR/LF, collapse spaces to '_').
sanitize_sysfs_token() {
    tr -d '\0\r' | tr '\n\t ' '   ' | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e 's/[[:space:]][[:space:]]*/_/g'
}

# Best-effort collection of NVMe firmware, write-cache mode, MD RAID chunk size, and mount fstype
# so storage-profile differences across bare-metal instances are recorded in benchmark artifacts.
collect_storage_profile_metadata() {
    local target_dir="${1:-}"
    shift || true
    local disks=("$@")
    local sys_block="${SYSFS_ROOT}/block"
    local mounts_file="${PROC_ROOT}/mounts"

    T4_BENCH_NVME_FIRMWARE=""
    T4_BENCH_NVME_WRITE_CACHE=""
    T4_BENCH_MD_CHUNK_SIZE=""
    T4_BENCH_EPHEMERAL_FSTYPE=""

    if [[ ${#disks[@]} -eq 0 ]]; then
        local bdir bname model ec2_disks=() any_disks=()
        for bdir in "${sys_block}"/nvme*; do
            [[ -d "$bdir" ]] || continue
            bname="$(basename "$bdir")"
            any_disks+=("$bname")
            if [[ -r "${bdir}/device/model" ]]; then
                model="$(tr -d '\0' < "${bdir}/device/model" 2>/dev/null | sed 's/[[:space:]]*$//' || true)"
                [[ "$model" == "Amazon EC2 NVMe Instance Storage" ]] && ec2_disks+=("$bname")
            fi
        done
        if [[ ${#ec2_disks[@]} -gt 0 ]]; then
            disks=("${ec2_disks[@]}")
        elif [[ ${#any_disks[@]} -gt 0 ]]; then
            disks=("${any_disks[@]}")
        fi
    fi

    local disk val fw_list=() wc_list=() md_list=() chunk_file
    for disk in "${disks[@]+"${disks[@]}"}"; do
        [[ -n "$disk" ]] || continue
        if [[ -r "${sys_block}/${disk}/device/firmware_rev" ]]; then
            val="$(sanitize_sysfs_token < "${sys_block}/${disk}/device/firmware_rev" 2>/dev/null || true)"
            [[ -n "$val" ]] && fw_list+=("$val")
        fi
        if [[ -r "${sys_block}/${disk}/queue/write_cache" ]]; then
            val="$(sanitize_sysfs_token < "${sys_block}/${disk}/queue/write_cache" 2>/dev/null || true)"
            [[ -n "$val" ]] && wc_list+=("$val")
        fi
        for chunk_file in "${sys_block}/${disk}"/holders/md*/md/chunk_size; do
            [[ -r "$chunk_file" ]] || continue
            val="$(sanitize_sysfs_token < "$chunk_file" 2>/dev/null || true)"
            [[ -n "$val" ]] && md_list+=("$val")
        done
    done

    if [[ ${#md_list[@]} -eq 0 ]]; then
        for chunk_file in "${sys_block}"/md*/md/chunk_size; do
            [[ -r "$chunk_file" ]] || continue
            val="$(sanitize_sysfs_token < "$chunk_file" 2>/dev/null || true)"
            [[ -n "$val" ]] && md_list+=("$val")
        done
    fi

    if [[ ${#fw_list[@]} -gt 0 ]]; then
        T4_BENCH_NVME_FIRMWARE="$(printf '%s\n' "${fw_list[@]}" | sort -u | paste -sd, -)"
    fi
    if [[ ${#wc_list[@]} -gt 0 ]]; then
        T4_BENCH_NVME_WRITE_CACHE="$(printf '%s\n' "${wc_list[@]}" | sort -u | paste -sd, -)"
    fi
    if [[ ${#md_list[@]} -gt 0 ]]; then
        T4_BENCH_MD_CHUNK_SIZE="$(printf '%s\n' "${md_list[@]}" | sort -u | paste -sd, -)"
    fi

    if [[ -n "$target_dir" ]]; then
        if [[ -r "$mounts_file" ]] && command -v python3 >/dev/null 2>&1; then
            T4_BENCH_EPHEMERAL_FSTYPE="$(python3 - "$mounts_file" "$target_dir" <<'PY' 2>/dev/null || true
import os, sys

mounts_path, raw_target = sys.argv[1], sys.argv[2]
target = os.path.realpath(raw_target) if os.path.exists(raw_target) else os.path.normpath(raw_target)
best_mnt, best_fs = "", ""
with open(mounts_path, "r", encoding="utf-8", errors="replace") as f:
    for line in f:
        parts = line.split()
        if len(parts) < 3:
            continue
        mnt = parts[1].replace("\\040", " ").replace("\\011", "\t")
        if mnt == "/" or target == mnt or target.startswith(mnt.rstrip("/") + "/"):
            if len(mnt) >= len(best_mnt):
                best_mnt, best_fs = mnt, parts[2]
if best_fs:
    print(best_fs)
PY
)"
            T4_BENCH_EPHEMERAL_FSTYPE="$(printf '%s' "$T4_BENCH_EPHEMERAL_FSTYPE" | sanitize_sysfs_token)"
        fi
        if [[ -z "$T4_BENCH_EPHEMERAL_FSTYPE" ]] && command -v findmnt >/dev/null 2>&1; then
            val="$(findmnt --nofsroot -no FSTYPE --target "$target_dir" 2>/dev/null | head -n1 | sanitize_sysfs_token || true)"
            [[ -n "$val" ]] && T4_BENCH_EPHEMERAL_FSTYPE="$val"
        fi
    fi
    return 0
}

main() {
ALLOW_TMP_FALLBACK="${T4_BENCH_ALLOW_TMP_FALLBACK:-false}"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --allow-tmp-fallback)
            ALLOW_TMP_FALLBACK="true"
            shift
            ;;
        -h|--help)
            echo "Usage: setup-metal.sh [--allow-tmp-fallback]" >&2
            exit 0
            ;;
        *)
            echo "setup-metal.sh: unknown option: $1" >&2
            exit 2
            ;;
    esac
done

if [ "$EUID" -ne 0 ]; then
    echo "setup-metal.sh must run as root" >&2
    exit 1
fi

# 1. Stabilize CPU clocks (failing closed if performance governor cannot be applied),
# disable deep C-states, and tune kernel VM/scheduler behavior.
T4_BENCH_CPU_GOVERNOR=""
configure_and_verify_cpu_governor "$ALLOW_TMP_FALLBACK"

sysctl -w vm.swappiness=0 >/dev/null || true
swapoff -a 2>/dev/null || true
sysctl -w kernel.numa_balancing=0 >/dev/null || true
sysctl -w kernel.randomize_va_space=0 >/dev/null || true
sysctl -w kernel.sched_autogroup_enabled=0 >/dev/null || true
sysctl -w kernel.timer_migration=0 >/dev/null || true
dmesg -n 1 || true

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

cat > /etc/security/limits.d/99-t4-benchmark.conf <<'EOF'
* soft memlock unlimited
* hard memlock unlimited
root soft memlock unlimited
root hard memlock unlimited
EOF

# 2. Split CPUs between housekeeping, benchmarks, and NIC/NVMe MSI IRQs, then assign and
# verify smp_affinity_list for every active NIC/NVMe IRQ.
T4_BENCH_VERIFIED_IRQS=0
T4_BENCH_MANAGED_IRQS=0
partition_cpus
assign_and_verify_dedicated_irqs

if command -v python3 >/dev/null 2>&1; then
    wq_mask="$(expand_cpulist "$HOUSEKEEPING_CPUS" \
        | python3 -c 'import sys; print(f"{sum(1 << int(l) for l in sys.stdin if l.strip()):x}")' || true)"
    sysfs_write /sys/devices/virtual/workqueue/cpumask "$wq_mask"
fi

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
# (or reuse an existing verified NVMe mount such as RunsOn's /mnt/ephemeral RAID0 without
# disrupting live runner scratch storage).
is_instance_nvme() {
    local disk="$1" model=""
    [[ -r "/sys/block/${disk}/device/model" ]] || return 1
    model="$(tr -d '\0' < "/sys/block/${disk}/device/model" | sed 's/[[:space:]]*$//')"
    [[ "$model" == "Amazon EC2 NVMe Instance Storage" ]]
}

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

nvme_dirs=()
nvme_backed="false"
nvme_topology="tmp_fallback"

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

    for disk in "${raw_nvmes[@]}"; do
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
        if [[ ${#nvme_dirs[@]} -ge 2 ]]; then
            nvme_topology="independent"
        elif [[ ${#raw_nvmes[@]} -ge 2 ]]; then
            nvme_topology="raid0"
        else
            nvme_topology="single"
        fi
    fi
fi

if [[ ${#nvme_dirs[@]} -eq 0 ]]; then
    if [[ "$ALLOW_TMP_FALLBACK" == "true" || "$ALLOW_TMP_FALLBACK" == "1" ]]; then
        echo "setup-metal.sh: no EC2 NVMe instance-store drives found; falling back to /tmp/t4-bench-disk/0 (--allow-tmp-fallback)" >&2
        mkdir -p /tmp/t4-bench-disk/0
        chmod 1777 /tmp/t4-bench-disk/0
        nvme_dirs=(/tmp/t4-bench-disk/0)
        nvme_backed="false"
        nvme_topology="tmp_fallback"
    else
        echo "setup-metal.sh: error: no verified Amazon EC2 NVMe instance-store drives found (pass --allow-tmp-fallback or set T4_BENCH_ALLOW_TMP_FALLBACK=true for local non-NVMe testing)" >&2
        exit 1
    fi
fi

collect_storage_profile_metadata "${nvme_dirs[0]:-}" "${raw_nvmes[@]+"${raw_nvmes[@]}"}"

T4_BENCH_NVME_DIRS="$(IFS=:; echo "${nvme_dirs[*]}")"
cat > /tmp/t4-benchmark.env <<EOF
HOUSEKEEPING_CPUS=$HOUSEKEEPING_CPUS
BENCH_CPUS=$BENCH_CPUS
IRQ_CPUS=$IRQ_CPUS
T4_BENCH_NVME_DIRS=$T4_BENCH_NVME_DIRS
T4_BENCH_NVME_BACKED=$nvme_backed
T4_BENCH_NVME_TOPOLOGY=$nvme_topology
T4_BENCH_RAW_NVME_COUNT=${#raw_nvmes[@]}
T4_BENCH_CPU_GOVERNOR=$T4_BENCH_CPU_GOVERNOR
T4_BENCH_VERIFIED_IRQS=$T4_BENCH_VERIFIED_IRQS
T4_BENCH_MANAGED_IRQS=$T4_BENCH_MANAGED_IRQS
T4_BENCH_NVME_FIRMWARE=$T4_BENCH_NVME_FIRMWARE
T4_BENCH_NVME_WRITE_CACHE=$T4_BENCH_NVME_WRITE_CACHE
T4_BENCH_MD_CHUNK_SIZE=$T4_BENCH_MD_CHUNK_SIZE
T4_BENCH_EPHEMERAL_FSTYPE=$T4_BENCH_EPHEMERAL_FSTYPE
EOF
chmod 0644 /tmp/t4-benchmark.env

echo "Benchmark machine configured:"
cat /tmp/t4-benchmark.env
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    main "$@"
fi
