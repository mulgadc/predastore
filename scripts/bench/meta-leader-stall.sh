#!/usr/bin/env bash
#
# meta-leader-stall.sh - hold the meta leader's drive and watch S3 writes
#
# Starts the 4host profile with each meta replica's data directory on its own
# device-mapper device, finds the raft leader, and sends PUTs through the gates
# of the other three hosts. It then suspends the leader's device, which holds
# every I/O the way a stalled NVMe drive does, and resumes it after
# STALL_SECONDS. Only meta directories are on the devices, so the result is the
# meta plane's alone.
#
# It reports each PUT and exits 0 when PUTs answer 200 again within
# RESUME_BOUND seconds of the stall's start, while the device is still held.
#
# Usage:  scripts/bench/meta-leader-stall.sh
# Needs:  passwordless sudo (dmsetup, losetup, mkfs.ext4, mount), curl 7.75+
#
# Environment:
#   STALL_WORK_ROOT  work directory, on a real disk (default ~/.cache/predastore-leader-stall)
#   STALL_SECONDS    how long the leader's device is held (default 20)
#   RESUME_BOUND     seconds within which writes must resume (default 6)
#   STALL_KEEP_WORK  1 keeps the work directory
#   STALL_PORT_OFFSET  added to every port in the profile (default 20000), so
#                      the run does not meet a cluster already on the defaults
set -euo pipefail

REPO_DIR="$(cd "$(dirname "$(readlink -f "$0")")/../.." && pwd)"
WORK="${STALL_WORK_ROOT:-$HOME/.cache/predastore-leader-stall}"
STALL_SECONDS="${STALL_SECONDS:-20}"
RESUME_BOUND="${RESUME_BOUND:-6}"
CLUSTER=4host
export PREDA_CONFIG_DIR="$WORK/config"
CONFIG="$PREDA_CONFIG_DIR/$CLUSTER.toml"
export PREDA_DIR="$WORK/preda"
BASE="$PREDA_DIR/$CLUSTER"
OUT="$WORK/result"
KEY=AKIAIOSFODNN7EXAMPLE
SECRET=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
REGION=ap-southeast-2
BUCKET=leader-stall

# host id -> its meta replica's node id, as the 4host profile places them
declare -A META=([1]=2 [2]=5 [3]=8 [4]=11)

now_ms() { date +%s%3N; }
dev_name() { echo "pstall-host-$1"; }

cleanup() {
    set +e
    for h in "${!META[@]}"; do
        sudo dmsetup resume "$(dev_name "$h")" 2> /dev/null
    done
    [ "${#WORKERS[@]}" -gt 0 ] && kill "${WORKERS[@]}" 2> /dev/null
    "$REPO_DIR/scripts/stop.sh" "$CLUSTER" > /dev/null 2>&1
    for h in "${!META[@]}"; do
        local mp="$BASE/host-$h/node-${META[$h]}" name loop
        name=$(dev_name "$h")
        mountpoint -q "$mp" && sudo umount "$mp"
        loop=$(sudo dmsetup deps -o devname "$name" 2> /dev/null | sed -n 's/.*(\(loop[0-9]*\)).*/\1/p')
        sudo dmsetup remove "$name" 2> /dev/null
        [ -n "$loop" ] && sudo losetup -d "/dev/$loop"
        rm -f "$WORK/host-$h.img"
    done
    [ "${STALL_KEEP_WORK:-0}" = 1 ] || rm -rf "$PREDA_DIR"
}
WORKERS=()
trap cleanup EXIT

mkdir -p "$WORK" "$OUT" "$PREDA_CONFIG_DIR"
rm -f "$OUT"/*
awk -v off="${STALL_PORT_OFFSET:-20000}" '/^[[:space:]]*port[[:space:]]*=/ { sub(/[0-9]+/, $3 + off) } { print }' \
    "$REPO_DIR/config/$CLUSTER.toml" > "$CONFIG"
(cd "$REPO_DIR" && go build -o "$WORK/metastatus" ./scripts/bench/metastatus)
GATE_PORT=$(awk '/role = "gate"/ { g = 1 } g && /port =/ { print $3; exit }' "$CONFIG")

# One device per meta replica: a sparse file, a loop device, dm-linear, ext4.
for h in "${!META[@]}"; do
    name=$(dev_name "$h")
    mp="$BASE/host-$h/node-${META[$h]}"
    img="$WORK/host-$h.img"
    truncate -s 512M "$img"
    loop=$(sudo losetup --direct-io=on --show -f "$img")
    sudo dmsetup create "$name" --table "0 $(sudo blockdev --getsz "$loop") linear $loop 0"
    sudo mkfs.ext4 -q -F "/dev/mapper/$name"
    mkdir -p "$mp"
    sudo mount "/dev/mapper/$name" "$mp"
    sudo chown "$(id -u):$(id -g)" "$mp"
done

"$REPO_DIR/scripts/start.sh" -w "$CLUSTER"

leader_host() {
    local line node
    line=$("$WORK/metastatus" -config "$CONFIG" -ca "$PREDA_DIR/server.pem" \
        "${META[@]}" 2> /dev/null | grep "is_leader=true" | head -1 || true)
    node=$(sed -n 's/^node=\([0-9]*\) .*/\1/p' <<< "$line")
    for h in "${!META[@]}"; do
        if [ "${META[$h]}" = "$node" ]; then echo "$h"; fi
    done
}

s3() { # s3 <host> <method> <path> [body file]
    local args=(-s -o /dev/null -w '%{http_code}' --max-time 30 --cacert "$PREDA_DIR/server.pem"
        --aws-sigv4 "aws:amz:$REGION:s3" --user "$KEY:$SECRET" -X "$2")
    [ -n "${4:-}" ] && args+=(--data-binary "@$4" -H "x-amz-content-sha256: UNSIGNED-PAYLOAD")
    curl "${args[@]}" "https://10.11.12.$1:$GATE_PORT$3"
}

LEADER=""
for _ in $(seq 1 30); do
    LEADER=$(leader_host)
    [ -n "$LEADER" ] && break
    sleep 1
done
[ -n "$LEADER" ] || { echo "no meta leader found" >&2; exit 2; }
echo "meta leader: replica ${META[$LEADER]} on host $LEADER"

code=$(s3 1 PUT "/$BUCKET")
[ "$code" = 200 ] || { echo "create bucket answered $code" >&2; exit 2; }
head -c 4096 /dev/urandom > "$WORK/body"

# One writer per gate on the hosts that keep their drive.
WORKERS=()
for h in "${!META[@]}"; do
    [ "$h" = "$LEADER" ] && continue
    (
        i=0
        while :; do
            start=$(now_ms)
            code=$(s3 "$h" PUT "/$BUCKET/h$h-$i" "$WORK/body" || true)
            echo "$start $(($(now_ms) - start)) $h $code" >> "$OUT/puts.txt"
            i=$((i + 1))
            sleep 0.2
        done
    ) &
    WORKERS+=("$!")
done

sleep 5
STALL_START=$(now_ms)
sudo dmsetup suspend --nolockfs "$(dev_name "$LEADER")"
echo "held host $LEADER's meta device at $STALL_START for ${STALL_SECONDS}s"
sleep "$STALL_SECONDS"
sudo dmsetup resume "$(dev_name "$LEADER")"
STALL_END=$(now_ms)
sleep 10
kill "${WORKERS[@]}" 2> /dev/null || true
wait 2> /dev/null || true
WORKERS=()

echo "new leader: host $(leader_host)"
sort -n "$OUT/puts.txt" > "$OUT/puts.sorted"
awk -v s="$STALL_START" -v e="$STALL_END" -v bound="$RESUME_BOUND" '
    { t = ($1 - s) / 1000 }
    $1 < s { before++; if ($4 == 200) before_ok++; next }
    $1 < e { during++; if ($4 == 200) { during_ok++; done = ($1 + $2 - s) / 1000; if (first == "" || done < first) first = done } else failed++; next }
    { after++; if ($4 == 200) after_ok++ }
    END {
        printf "before the stall: %d of %d PUTs answered 200\n", before_ok, before
        printf "during the stall: %d of %d answered 200, %d failed\n", during_ok, during, failed
        printf "after the stall:  %d of %d answered 200\n", after_ok, after
        if (first == "") { print "no PUT started during the stall answered 200"; exit 1 }
        printf "first 200 during the stall completed %.1f s after it began\n", first
        if (first > bound) { printf "FAIL: writes resumed after %.1f s, bound %d s\n", first, bound; exit 1 }
        printf "PASS: writes resumed within %d s while the leader was held\n", bound
    }' "$OUT/puts.sorted"
