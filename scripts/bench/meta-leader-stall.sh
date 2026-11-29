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
# Fresh PUTs start through each healthy gate every 250 ms, and one writer
# overwrites one key. It exits 0 when a PUT started during the stall answers 200
# before the resume and within RESUME_BOUND seconds of the suspend, every
# acknowledged key reads back byte-identical, and the overwritten key holds the
# last acknowledged body or a later attempt.
#
# Usage:  scripts/bench/meta-leader-stall.sh
# Needs:  passwordless sudo (dmsetup, losetup, mkfs.ext4, mount), curl 7.75+
#
# Environment:
#   STALL_WORK_ROOT    where each run makes its own directory, on a real disk
#                      (default ~/.cache/predastore-leader-stall)
#   STALL_SECONDS      how long the leader's device is held (default 20)
#   RESUME_BOUND       seconds within which writes must resume (default 6)
#   STALL_KEEP_WORK    1 keeps the run's cluster data; its results are always kept
#   STALL_PORT_OFFSET  added to every port in the profile (default 20000), so
#                      the run does not meet a cluster already on the defaults
set -euo pipefail

REPO_DIR="$(cd "$(dirname "$(readlink -f "$0")")/../.." && pwd)"
ROOT="${STALL_WORK_ROOT:-$HOME/.cache/predastore-leader-stall}"
mkdir -p "$ROOT"
WORK=$(mktemp -d "$ROOT/run.XXXXXX")
RUN_ID=$(basename "$WORK" | tr -c 'a-zA-Z0-9\n' '-' | tr '[:upper:]' '[:lower:]')
STALL_SECONDS="${STALL_SECONDS:-20}"
RESUME_BOUND="${RESUME_BOUND:-6}"
CLUSTER="leaderstall-$RUN_ID"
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
dev_name() { echo "pstall-$RUN_ID-host-$1"; }

# Everything below is torn down only if this run created it.
STARTED=0
LOOPS=()
DEVICES=()
MOUNTS=()
WORKERS=()
# shellcheck disable=SC2317 # reached through the EXIT trap
cleanup() {
    set +e
    for name in "${DEVICES[@]}"; do
        sudo dmsetup resume "$name" 2> /dev/null
    done
    touch "$WORK/stop"
    [ "${#WORKERS[@]}" -gt 0 ] && kill "${WORKERS[@]}" 2> /dev/null
    [ "$STARTED" = 1 ] && "$REPO_DIR/scripts/stop.sh" "$CLUSTER" > /dev/null 2>&1
    for mp in "${MOUNTS[@]}"; do
        sudo umount "$mp"
    done
    for name in "${DEVICES[@]}"; do
        sudo dmsetup remove "$name"
    done
    for loop in "${LOOPS[@]}"; do
        sudo losetup -d "$loop"
    done
    rm -f "$WORK"/host-*.img
    [ "${STALL_KEEP_WORK:-0}" = 1 ] || rm -rf "$PREDA_DIR"
    echo "results: $OUT"
}
trap cleanup EXIT

mkdir -p "$OUT" "$PREDA_CONFIG_DIR"
awk -v off="${STALL_PORT_OFFSET:-20000}" '/^[[:space:]]*port[[:space:]]*=/ { sub(/[0-9]+/, $3 + off) } { print }' \
    "$REPO_DIR/config/4host.toml" > "$CONFIG"
(cd "$REPO_DIR" && go build -o "$WORK/metastatus" ./scripts/bench/metastatus)
GATE_PORT=$(awk '/role = "gate"/ { g = 1 } g && /port =/ { print $3; exit }' "$CONFIG")

# One device per meta replica: a sparse file, a loop device, dm-linear, ext4.
for h in "${!META[@]}"; do
    name=$(dev_name "$h")
    mp="$BASE/host-$h/node-${META[$h]}"
    img="$WORK/host-$h.img"
    truncate -s 512M "$img"
    loop=$(sudo losetup --direct-io=on --show -f "$img")
    LOOPS+=("$loop")
    sudo dmsetup create "$name" --table "0 $(sudo blockdev --getsz "$loop") linear $loop 0"
    DEVICES+=("$name")
    sudo mkfs.ext4 -q -F "/dev/mapper/$name"
    mkdir -p "$mp"
    sudo mount "/dev/mapper/$name" "$mp"
    MOUNTS+=("$mp")
    sudo chown "$(id -u):$(id -g)" "$mp"
done

STARTED=1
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

s3() { # s3 <host> <method> <path> [body file] [output file]; MAX_TIME bounds it
    local args=(-s -o "${5:-/dev/null}" -w '%{http_code}' --max-time "${MAX_TIME:-30}" --cacert "$PREDA_DIR/server.pem"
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
mkdir -p "$WORK/over" "$WORK/get"

# Probes: a fresh PUT through each healthy gate every 250 ms, each limited to
# 4 s, so a blocked request never hides a recovery. One line per probe:
# "<start ms> <duration ms> <host> <status> <key>".
WORKERS=()
GATES=()
for h in "${!META[@]}"; do
    [ "$h" = "$LEADER" ] || GATES+=("$h")
done
for h in "${GATES[@]}"; do
    (
        i=0
        while [ ! -e "$WORK/stop" ]; do
            (
                key="p-h$h-$i"
                start=$(now_ms)
                code=$(MAX_TIME=4 s3 "$h" PUT "/$BUCKET/$key" "$WORK/body" || true)
                echo "$start $(($(now_ms) - start)) $h $code $key" >> "$OUT/probes.txt"
            ) &
            i=$((i + 1))
            sleep 0.25
        done
        wait
    ) &
    WORKERS+=("$!")
done

# One writer overwrites one key with numbered bodies: "<start> <dur> <status> <n>".
(
    n=0
    while [ ! -e "$WORK/stop" ]; do
        echo "same-$n" > "$WORK/over/$n"
        start=$(now_ms)
        code=$(s3 "${GATES[0]}" PUT "/$BUCKET/same" "$WORK/over/$n" || true)
        echo "$start $(($(now_ms) - start)) $code $n" >> "$OUT/overwrites.txt"
        n=$((n + 1))
        sleep 0.25
    done
) &
WORKERS+=("$!")

sleep 5
sudo dmsetup suspend --nolockfs "$(dev_name "$LEADER")"
STALL_START=$(now_ms)
echo "held host $LEADER's meta device from $STALL_START for ${STALL_SECONDS}s"
sleep "$STALL_SECONDS"
RESUME_AT=$(now_ms)
sudo dmsetup resume "$(dev_name "$LEADER")"
sleep 10
# Stop scheduling, then wait for every PUT in flight to record its answer.
touch "$WORK/stop"
wait "${WORKERS[@]}"
WORKERS=()

echo "leader afterwards: host $(leader_host)"
sort -n "$OUT/probes.txt" > "$OUT/probes.sorted"
verdict=0
awk -v s="$STALL_START" -v e="$RESUME_AT" -v bound="$RESUME_BOUND" '
    $1 < s { before++; if ($4 == 200) before_ok++; next }
    $1 < e { during++
             if ($4 == 200) { during_ok++; done = $1 + $2; if (done <= e && (first == "" || done < first)) first = done }
             else failed++
             next }
    { after++; if ($4 == 200) after_ok++ }
    END {
        printf "probes before the stall: %d of %d answered 200\n", before_ok, before
        printf "probes started during:   %d of %d answered 200, %d did not\n", during_ok, during, failed
        printf "probes after the resume: %d of %d answered 200\n", after_ok, after
        if (first == "") { print "FAIL: no probe started during the stall answered 200 before the resume"; exit 1 }
        t = (first - s) / 1000
        printf "first 200 completed %.1f s into the stall\n", t
        if (t > bound) { printf "FAIL: writes resumed after %.1f s, bound %d s\n", t, bound; exit 1 }
        printf "PASS: writes resumed within %d s while the leader was held\n", bound
    }' "$OUT/probes.sorted" || verdict=1

# Every acknowledged key reads back byte-identical.
bad=0
checked=0
while read -r _ _ h code key; do
    [ "$code" = 200 ] || continue
    checked=$((checked + 1))
    got=$(s3 "$h" GET "/$BUCKET/$key" "" "$WORK/get/out" || true)
    if [ "$got" != 200 ] || ! cmp -s "$WORK/body" "$WORK/get/out"; then
        echo "readback of $key: status $got, body differs or missing"
        bad=$((bad + 1))
    fi
done < "$OUT/probes.sorted"
echo "readback: $((checked - bad)) of $checked acknowledged probes read back byte-identical"
[ "$bad" = 0 ] || verdict=1

# The overwritten key holds exactly the body of the last acknowledged
# overwrite or of a later attempt, and overwrites were acknowledged across the
# fault: one started and answered during the stall, and one after the resume.
last_ok=$(awk '$3 == 200 { n = $4 } END { print (n == "" ? -1 : n) }' "$OUT/overwrites.txt")
last_try=$(awk '{ n = $4 } END { print n }' "$OUT/overwrites.txt")
during_ok=$(awk -v s="$STALL_START" -v e="$RESUME_AT" '$3 == 200 && $1 >= s && $1 + $2 < e' "$OUT/overwrites.txt" | wc -l)
after_ok=$(awk -v e="$RESUME_AT" '$3 == 200 && $1 >= e' "$OUT/overwrites.txt" | wc -l)
got=$(s3 "${GATES[0]}" GET "/$BUCKET/same" "" "$WORK/get/same" || true)
held=""
for n in $(seq "$((last_ok < 0 ? 0 : last_ok))" "$last_try"); do
    if cmp -s "$WORK/over/$n" "$WORK/get/same"; then held=$n; fi
done
echo "overwrites: $during_ok acknowledged within the stall, $after_ok after the resume; last acknowledged $last_ok, last tried $last_try; key holds ${held:-no matching body} (status $got)"
if [ "$last_ok" -lt 0 ] || [ "$during_ok" = 0 ] || [ "$after_ok" = 0 ]; then
    echo "FAIL: no overwrite was acknowledged across the fault"
    verdict=1
fi
if [ "$got" != 200 ] || [ -z "$held" ]; then
    echo "FAIL: the overwritten key does not hold the last acknowledged body or a later attempt"
    verdict=1
fi
exit "$verdict"
