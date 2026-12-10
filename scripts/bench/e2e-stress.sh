#!/usr/bin/env bash
#
# e2e-stress.sh - Fault-inject a four-host cluster and assert what survives.
#
# A default run is two tests, in order. The first overwrites an object with the
# one host holding a named shard of it stopped, and asserts the failed write
# left the object exactly as it was. The second puts the cluster under Warp GET
# load, stops a host with SIGSTOP, and asserts the survivors keep serving
# throughout and that the frozen host rejoins raft and takes writes again once
# it is continued.
#
# SIGSTOP is the fault worth injecting because it is the one a healthy
# transport cannot distinguish from a slow peer: the process stays dialable and
# its sockets stay open while it answers nothing, which is exactly the state a
# connection pool can sit on indefinitely.
#
# Usage:
#   ./scripts/bench/e2e-stress.sh          # or: make e2e-stress
#
# Environment:
#   STRESS_SCENARIO    Narrows the run to one test: "repair", "handoff",
#                      "node-rejoin", "node-resync", "node-rebuild",
#                      "multipart-upload", "last-modified", "large-object",
#                      "concurrent-put", "torn-overwrite", "stale-shard",
#                      "object-sizes", "acked-readback", "freeze", or
#                      "partial-put" — a client that stops sending mid-body.
#                      Unset runs them all except "upgrade" and
#                      "conditional", which run only when named.
#   STRESS_CONFIG      Profile to run (default: 4host)
#   STRESS_HOST        "follower" (default), "leader", or an explicit host id.
#                      The role is resolved against the running cluster, since
#                      which host raft elects varies per run.
#   STRESS_FREEZE      How long the host stays frozen (default: 90)
#   STRESS_REJOIN      Seconds allowed for the thawed replica to catch up
#                      (default: 120)
#   STRESS_OBJECTS     Objects in the GET corpus (default: 32)
#   STRESS_OBJ_SIZE    Size of each (default: 8MiB)
#   STRESS_CONCURRENT  Warp concurrency (default: 8)
#   STRESS_RESULTS_ROOT Where runs are written
#   STRESS_KEEP_WORK   1 to keep the cluster work directory after the run
#   STRESS_PORT_OFFSET Added to every node port, so a run does not collide
#                      with a cluster already on the defaults (default: 10000)
#   STRESS_TORN_LINES  Records in the torn-overwrite state document, which sets
#                      its size (default: 16384, about 1MiB)
#   STRESS_ACK_CYCLES  Freezes acked-readback runs (default: 3)
#   STRESS_ACK_FREEZE  Seconds each acked-readback freeze lasts (default: 50)
#   STRESS_ACK_WRITERS Concurrent writers acked-readback runs (default: 8)
#   STRESS_STALE_KEYS  Objects the stale-shard scenario overwrites with a host
#                      frozen (default: 12)
#   STRESS_REPAIR_KEYS Objects the repair scenario writes with a host down
#                      (default: 12)
#   STRESS_REPAIR_DEADLINE
#                      Seconds allowed for the sweep to restore them
#                      (default: 180)
#   STRESS_HANDOFF_KEYS Objects the handoff scenario writes at full width with
#                      a host down (default: 12)
#   STRESS_HANDOFF_DEADLINE
#                      Seconds allowed for the sweep to bring the handed-off
#                      shards home (default: 180)
#   STRESS_LARGE_SIZES Object sizes the large-object scenario writes and reads
#                      (default: "2GiB 4GiB"). A size with no room on disk is
#                      skipped loudly, never silently.
#   STRESS_SIZES       The object-sizes ladder, in bytes (default: 4 through
#                      131072). Every size is below one stream block, so the
#                      scenario is about small objects and stays that way.
#   STRESS_SIZE_KEYS   Keys written per size (default: 16). Placement follows
#                      the object hash, so this is how many placements each
#                      size is exercised over rather than repetition.
#   STRESS_UPGRADE_FROM
#                      Tag the upgrade scenario starts the cluster on
#                      (default: v1.26.0). It must be in the local clone.
#   STRESS_UPGRADE_DEADLINE
#                      Seconds allowed for the reaper to reclaim the legacy
#                      tombstone after the upgrade (default: 120)
#   STRESS_UPGRADE_KEYS, STRESS_UPGRADE_VERSIONS
#                      Objects on the unversioned bucket and versions of one
#                      key on the versioned bucket (defaults: 4 and 3)
#   STRESS_COND_PACE   Seconds each paced body of a conditional crash round
#                      takes, under half the 20s intent age (default: 6)
#   STRESS_COND_SETTLE Seconds allowed for the intent table to empty
#                      (default: 180)
#   STRESS_COND_CAS_KEYS, STRESS_COND_CAS_ATTEMPTS
#                      Compare-and-swap keys on each bucket, and attempts each
#                      of their four writers makes (defaults: 2 and 6)
#   STRESS_WORK_ROOT   Where the cluster work directory is created. Defaults to
#                      TMPDIR, except when large-object is in the run: TMPDIR is
#                      often tmpfs, which is RAM-backed, so it would both cap
#                      the sizes and make the memory measurement meaningless.
#   STRESS_LOCK_WAIT   Seconds to wait for the host benchmark lock, which is
#                      shared with e2e-performance.sh (default: 3600)
#   PREDA_BENCH_LOCK   Path of that lock (default: /var/lock/predastore-bench.lock)
#   WARP               Path to the warp binary (default: bin/tools/warp)
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$(readlink -f "$0")")" && pwd -P)"
REPO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd -P)"
SCRIPTS_DIR="$REPO_DIR/scripts"
CONFIG_DIR="$REPO_DIR/config"
RESULTS_ROOT="${STRESS_RESULTS_ROOT:-$SCRIPT_DIR/results/e2e-stress}"
WARP="${WARP:-$REPO_DIR/bin/tools/warp}"

# shellcheck source=scripts/lib.sh
source "$SCRIPTS_DIR/lib.sh"

CONFIG_NAME="${STRESS_CONFIG:-4host}"
FREEZE_SECONDS="${STRESS_FREEZE:-90}"
REJOIN_SECONDS="${STRESS_REJOIN:-120}"
OBJECTS="${STRESS_OBJECTS:-32}"
OBJ_SIZE="${STRESS_OBJ_SIZE:-8MiB}"
CONCURRENT="${STRESS_CONCURRENT:-8}"
PORT_OFFSET="${STRESS_PORT_OFFSET:-10000}"
STALE_KEYS="${STRESS_STALE_KEYS:-12}"

# Validated rather than defaulted, so a typo runs nothing instead of quietly
# running everything and reporting a pass for a test that was never named.
SCENARIO="${STRESS_SCENARIO:-all}"
case "$SCENARIO" in
    all|freeze|partial-put|torn-overwrite|stale-shard|repair|handoff|large-object|multipart-upload) ;;
    last-modified|concurrent-put|object-sizes|retained-reclaim|acked-readback) ;;
    node-rejoin|node-resync|node-rebuild|upgrade|conditional) ;;
    *) echo "unknown STRESS_SCENARIO: $SCENARIO" >&2; exit 1 ;;
esac

# Shards land under the work directory, and TMPDIR on a developer workstation
# is commonly tmpfs. For the large-object scenario that is doubly wrong: it
# caps the sizes at the size of RAM, and it charges the object's own bytes to
# the memory figure the scenario exists to measure.
WORK_ROOT="${TMPDIR:-/tmp}"
case "$SCENARIO" in
    all|large-object|multipart-upload|acked-readback) WORK_ROOT="$HOME/.cache/predastore-e2e" ;;
esac
WORK_ROOT="${STRESS_WORK_ROOT:-$WORK_ROOT}"
mkdir -p "$WORK_ROOT"

ACCESS_KEY="AKIAIOSFODNN7EXAMPLE"
SECRET_KEY="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
REGION="ap-southeast-2"

for command in aws awk curl diff git go openssl; do
    command -v "$command" >/dev/null || { echo "$command is required" >&2; exit 1; }
done
[ -x "$WARP" ] || { echo "Warp not executable: $WARP (run make warp-install)" >&2; exit 1; }
[ -f "$CONFIG_DIR/$CONFIG_NAME.toml" ] || { echo "missing config: $CONFIG_NAME" >&2; exit 1; }

# Held for the whole run, and shared with e2e-performance.sh. The scenarios here
# freeze and kill nodes by design, so a benchmark running beside one would read
# the injected fault as its own result.
take_host_lock "${STRESS_LOCK_WAIT:-3600}"
echo "Holding host benchmark lock: $HOST_LOCK_PATH"

mkdir -p "$RESULTS_ROOT"
STAMP="$(date -u +%Y-%m-%dT%H%M%SZ)"
RUN_ID="$(printf '%s' "$STAMP" | tr '[:upper:]' '[:lower:]')"
SHA="$(git -C "$REPO_DIR" rev-parse --short HEAD)"
RUN_DIR="$RESULTS_ROOT/${STAMP}-${SHA}"
WORK_DIR="$(mktemp -d "$WORK_ROOT/predastore-e2e-stress.XXXXXX")"

case "$WORK_DIR" in
    ""|/|"$WORK_ROOT"|"${TMPDIR:-/tmp}") echo "refusing unsafe work directory: $WORK_DIR" >&2; exit 1 ;;
esac

mkdir -p "$RUN_DIR/logs"
export PREDA_DIR="$WORK_DIR/predastore"
export PREDA_CONFIG_DIR="$WORK_DIR/config"
export TMPDIR="$WORK_DIR/tmp"
mkdir -p "$PREDA_DIR" "$PREDA_CONFIG_DIR" "$TMPDIR"

# pin_availability states the two [rs] availability settings a profile runs
# under instead of inheriting them, so a scenario measures the behaviour it
# names even when the build's defaults change underneath it.
pin_availability() {
    local file="$1" degraded="$2" handoff="$3"
    awk -v d="$degraded" -v h="$handoff" \
        '/^\[rs\]$/ { print; print "degraded_writes = " d; print "hinted_handoff = " h; next } { print }' \
        "$file" > "$file.tmp"
    mv "$file.tmp" "$file"
}

# pin_repair_off is the same for the sweep: a profile testing what a damaged
# cluster does must not have the damage repaired underneath it.
pin_repair_off() {
    printf '\n[repair]\nenabled = false\n' >> "$1"
}

CONFIG_FILE="$PREDA_CONFIG_DIR/$CONFIG_NAME.toml"
render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$CONFIG_FILE" "$PORT_OFFSET"
pin_availability "$CONFIG_FILE" false false
pin_repair_off "$CONFIG_FILE"
cp "$CONFIG_FILE" "$RUN_DIR/$CONFIG_NAME.toml"

CA_FILE="$PREDA_DIR/server.pem"
PID_DIR="$PREDA_DIR/$CONFIG_NAME/pids"
EVENTS="$RUN_DIR/events.txt"
WARP_LOG="$RUN_DIR/get.log"

# Which host to freeze is resolved once the cluster is up, because neither
# "leader" nor "follower" is knowable before then.
FROZEN_HOST=""
FROZEN_PID=""
WARP_PID=""

log() {
    local line
    line="$(date -u +%H:%M:%S) $*"
    echo "$line"
    echo "$line" >> "$EVENTS"
}

fail() { log "FAIL: $*"; exit 1; }

# stop_clusters takes down every cluster under PREDA_DIR, which is this run's own
# private directory, so the unnamed sweep is already scoped to it. stop.sh now
# confirms each node is gone and escalates on its own; the pids are still
# collected first so a pidfile it could not attribute is still followed up here.
stop_clusters() {
    local pidfile pid waited
    local pids=()
    for pidfile in "$PREDA_DIR"/*/pids/*.pid; do
        [ -e "$pidfile" ] || continue
        pid="$(cat "$pidfile" 2>/dev/null)" || continue
        [ -n "$pid" ] && pids+=("$pid")
    done

    "$SCRIPTS_DIR/stop.sh" >/dev/null 2>&1 || true

    for pid in ${pids[@]+"${pids[@]}"}; do
        waited=0
        while kill -0 "$pid" 2>/dev/null && [ "$waited" -lt 15 ]; do
            sleep 1
            waited=$(( waited + 1 ))
        done
        if kill -0 "$pid" 2>/dev/null; then
            echo "node $pid ignored SIGTERM for ${waited}s; killing" >&2
            kill -KILL "$pid" 2>/dev/null || true
        fi
    done
}

# A stopped process never handles SIGTERM, so stop.sh would leave it behind.
# Continuing it first is what makes the teardown reliable rather than a race
# against a signal that cannot be delivered. A node is then confirmed gone
# rather than assumed: one that outlives the run holds its ports and fails
# the next one somewhere unrelated.
cleanup() {
    if [ -n "${LARGE_RSS_SAMPLER:-}" ] && kill -0 "$LARGE_RSS_SAMPLER" 2>/dev/null; then
        kill "$LARGE_RSS_SAMPLER" 2>/dev/null || true
    fi
    if [ -n "$WARP_PID" ] && kill -0 "$WARP_PID" 2>/dev/null; then
        kill "$WARP_PID" 2>/dev/null || true
        wait "$WARP_PID" 2>/dev/null || true
    fi
    if [ -n "$FROZEN_PID" ] && kill -0 "$FROZEN_PID" 2>/dev/null; then
        kill -CONT "$FROZEN_PID" 2>/dev/null || true
    fi
    stop_clusters
    if [ -d "$PREDA_DIR/$CONFIG_NAME/logs" ]; then
        cp -R "$PREDA_DIR/$CONFIG_NAME/logs/." "$RUN_DIR/logs/" 2>/dev/null || true
    fi
    if [ "${STRESS_KEEP_WORK:-0}" = "1" ]; then
        echo "Work directory retained: $WORK_DIR"
    else
        rm -rf "$WORK_DIR"
    fi
}
trap cleanup EXIT INT TERM

aws_s3() {
    AWS_ACCESS_KEY_ID="$ACCESS_KEY" \
    AWS_SECRET_ACCESS_KEY="$SECRET_KEY" \
    AWS_DEFAULT_REGION="$REGION" \
    AWS_REQUEST_CHECKSUM_CALCULATION=when_required \
    AWS_RESPONSE_CHECKSUM_VALIDATION=when_required \
    PYTHONWARNINGS=ignore \
        aws --no-cli-pager --no-verify-ssl --endpoint-url "$1" "${@:2}"
}

# meta_status reports every meta replica's own view of raft. It is the only
# probe that distinguishes a replica that rejoined from a gate that is merely
# following a redirect to a leader elsewhere. A node that does not answer is
# reported, not fatal: that is the condition the rejoin loop polls for.
META_PROBE="$WORK_DIR/metastatus"
go build -o "$META_PROBE" "$REPO_DIR/scripts/bench/metastatus"

meta_status() {
    "$META_PROBE" -config "$CONFIG_FILE" -ca "$CA_FILE" "$@" || true
}

# applied_index reads one replica's applied log position, empty when it did
# not answer.
applied_index() {
    meta_status "$1" | awk -v n="$1" '$1 == "node=" n { for (i = 1; i <= NF; i++) if ($i ~ /^applied=/) { sub(/^applied=/, "", $i); print $i } }'
}

# round_trip proves the whole data path through one gate: a PUT, a GET and a
# byte comparison. Writes need every shard node, so it is only asked of a
# healthy cluster.
round_trip() {
    local endpoint="$1" label="$2"
    local bucket="stress-${label}-${RUN_ID}"
    local src="$WORK_DIR/$label.bin" dst="$WORK_DIR/$label.out"
    local failed=""

    # set -e does not apply inside a function called on the left of ||, so
    # every step is checked here and the first one to fail is what the trip
    # reports.
    if ! openssl rand -out "$src" 1048576; then
        failed="source generation"
    elif ! aws_s3 "$endpoint" s3 mb "s3://$bucket" >/dev/null; then
        failed="bucket create"
    elif ! aws_s3 "$endpoint" s3api put-object --bucket "$bucket" --key rt.bin --body "$src" >/dev/null; then
        failed="PUT"
    elif ! aws_s3 "$endpoint" s3 cp "s3://$bucket/rt.bin" "$dst" --only-show-errors; then
        failed="GET"
    elif ! diff -q "$src" "$dst" >/dev/null; then
        failed="byte comparison"
    fi

    # Removal is best effort and never the result. It succeeds on the empty
    # bucket a failed PUT leaves behind, which is what let a wholly failed
    # trip report the removal's success as its own.
    aws_s3 "$endpoint" s3 rb "s3://$bucket" --force >/dev/null || true

    if [ -n "$failed" ]; then
        log "round-trip $label: $failed failed"
        return 1
    fi
    return 0
}

# Placement follows the object hash, which is derived from bucket and key
# alone, so the exact host holding a named shard of a named key is resolvable
# before the object is written. Both fault scenarios below aim their SIGSTOP
# with it rather than guessing.
SHARD_PROBE="$WORK_DIR/shardplace"
go build -o "$SHARD_PROBE" "$REPO_DIR/scripts/bench/shardplace"

# shard_host names the host holding a given shard role of a given key, and
# survivor_gate a gate that is not on it. A PUT has to be issued through a gate
# that is still running, or what stalls is the frontend rather than the shard
# write.
# Both take the profile as their first argument: the repair scenario below runs
# its own cluster from its own file, and a helper that closed over the shared
# one would silently answer for the wrong cluster.
#
# The awk programs flag the first match instead of exiting on it. Exiting closes
# the pipe under a writer that has not finished, and pipefail then turns that
# SIGPIPE into a silent 141 that set -e reads as a failed scenario.
shard_host() {
    "$SHARD_PROBE" -config "$1" -bucket "$2" -key "$3" \
        | awk -v r="role=$4" '!f && $2 == r { sub(/^host=/, "", $4); print $4; f = 1 }'
}
survivor_gate() {
    parse_hosts "$1" | awk -v h="$2" '!f && $1 != h && $3 != "" { print "https://" $2 ":" $3; f = 1 }'
}
gate_of() {
    parse_hosts "$1" | awk -v h="$2" '!f && $1 == h && $3 != "" { print "https://" $2 ":" $3; f = 1 }'
}

# A host that was SIGSTOPped keeps the connections that died under it, and the
# pool only evicts one after three stalls of five seconds each — long enough
# that a client's whole retry budget can land inside the window. Reading
# through such a gate measures that recovery rather than the shard generations
# either scenario is asking about, so the gate is driven with the cluster whole
# until it serves, and how long that took is recorded rather than hidden.
warm_gate() {
    local gate="$1" bucket="$2" key="$3" label="$4"
    local scratch="$WORK_DIR/warm.bin" started attempt
    started="$(date +%s)"
    for attempt in $(seq 1 12); do
        if aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 30 \
            s3 cp "s3://$bucket/$key" "$scratch" --only-show-errors >/dev/null 2>&1; then
            if [ "$attempt" -gt 1 ]; then
                log "$label: thawed gate served on attempt $attempt after $(( $(date +%s) - started ))s"
            fi
            return 0
        fi
        sleep 3
    done
    log "$label: thawed gate never served in $(( $(date +%s) - started ))s"

    return 1
}

# --- Scenario: repair ---
#
# The user-visible claim: a host is down, writes land anyway, it comes back,
# and what it missed is restored — after which reading an object whose data
# shard it holds costs no reconstruction, and the parity it holds rebuilds a
# lost data shard correctly.
#
# It runs its own cluster because it is the one scenario needing different
# settings. Degraded writes accept a PUT at k shards, which is what lets a write
# land with a host down; torn-overwrite asserts the exact opposite, that such a
# write is refused. Both are right under their own configuration and neither can
# be run against the other's, so this one is started and stopped before the
# shared cluster that carries the rest of the run.

REPAIR_CLUSTER="${CONFIG_NAME}-repair"
REPAIR_CONFIG="$PREDA_CONFIG_DIR/$REPAIR_CLUSTER.toml"
REPAIR_PID_DIR="$PREDA_DIR/$REPAIR_CLUSTER/pids"
# Fixed rather than run-scoped: the bucket is declared in the profile, which is
# what makes it public, and the cluster is built fresh for each run anyway.
REPAIR_BUCKET="stress-repair"
REPAIR_KEYS="${STRESS_REPAIR_KEYS:-12}"
REPAIR_DEADLINE="${STRESS_REPAIR_DEADLINE:-180}"
REPAIR_FAILURES=0
REPAIR_CASES=0

# render_repair_profile is the shared profile with three additions: degraded
# writes, the sweep on a short interval, and a public bucket so an unsigned GET
# can read the header that says what a read cost. Ports are shifted further so
# nothing here can collide with the cluster the rest of the run uses.
render_repair_profile() {
    render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$REPAIR_CONFIG" "$(( PORT_OFFSET + 100 ))"
    pin_availability "$REPAIR_CONFIG" true false
    cat >> "$REPAIR_CONFIG" <<EOF

[repair]
enabled = true
interval_seconds = 5
page_size = 64

[[bucket]]
name = "$REPAIR_BUCKET"
region = "$REGION"
public = true
account_id = "123456789012"
EOF
    grep -q '^degraded_writes = true$' "$REPAIR_CONFIG" \
        || fail "repair: degraded_writes was not written into $REPAIR_CONFIG"
    cp "$REPAIR_CONFIG" "$RUN_DIR/$REPAIR_CLUSTER.toml"
}

# degraded_read fetches an object unsigned — the bucket is public — and prints
# how many shards the gate had to reconstruct to answer. The header is absent
# from a read that cost nothing, which is the state this scenario waits for.
degraded_read() {
    local gate="$1" bucket="$2" key="$3" out="$4"
    local headers="$WORK_DIR/degraded-headers.txt" status
    curl -sk --max-time 120 -o "$out" -D "$headers" "$gate/$bucket/$key" || return 1
    status="$(awk 'NR == 1 { print $2; exit }' "$headers")"
    if [ "$status" != 200 ]; then
        echo "http-$status"
        return 1
    fi
    awk 'tolower($1) == "x-spx-degraded:" { gsub(/\r/, "", $2); print $2; found = 1 }
         END { if (!found) print 0 }' "$headers"
}

# repair_check records one assertion, so the verdict counts what ran rather
# than what was expected to run.
repair_check() {
    local ok="$1" message="$2"
    REPAIR_CASES=$(( REPAIR_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "repair: pass, $message"
    else
        log "repair: FAIL $message"
        REPAIR_FAILURES=$(( REPAIR_FAILURES + 1 ))
    fi
}

run_repair() {
    local src="$WORK_DIR/repair-src.bin" got="$WORK_DIR/repair-got.bin"
    local keys=() data_keys=() parity_keys=()
    local key i role frozen gate fpid frozen_gate

    render_repair_profile
    log "repair: starting $REPAIR_CLUSTER with degraded writes and the sweep on a 5s interval"
    "$SCRIPTS_DIR/start.sh" -w "$REPAIR_CLUSTER"

    openssl rand -out "$src" 2097152
    for i in $(seq 1 "$REPAIR_KEYS"); do
        keys+=("$(printf 'repair-%03d.bin' "$i")")
    done

    frozen="$(parse_hosts "$REPAIR_CONFIG" | awk 'NR == 1 { print $1 }')"
    gate="$(survivor_gate "$REPAIR_CONFIG" "$frozen")"
    [ -n "$gate" ] || fail "repair: no gate survives stopping host $frozen"
    frozen_gate="$(parse_hosts "$REPAIR_CONFIG" \
        | awk -v h="$frozen" '!f && $1 == h && $3 != "" { print "https://" $2 ":" $3; f = 1 }')"
    [ -n "$frozen_gate" ] || fail "repair: host $frozen runs no gate, so nothing repairs its blob node"

    # Which role each key places on the host about to go down. Both are needed
    # and neither is guaranteed by a hash, so they are counted rather than
    # assumed: a corpus that put no data shard there would prove nothing and
    # still pass.
    for key in "${keys[@]}"; do
        role="$("$SHARD_PROBE" -config "$REPAIR_CONFIG" -bucket "$REPAIR_BUCKET" -key "$key" \
            | awk -v h="host=$frozen" '!f && $4 == h { sub(/^role=/, "", $2); print $2; f = 1 }')"
        case "$role" in
            data) data_keys+=("$key") ;;
            parity) parity_keys+=("$key") ;;
        esac
    done
    [ "${#data_keys[@]}" -gt 0 ] \
        || fail "repair: no key places a data shard on host $frozen, so the no-reconstruction check proves nothing"
    [ "${#parity_keys[@]}" -gt 0 ] \
        || fail "repair: no key places a parity shard on host $frozen, so the parity check proves nothing"
    log "repair: host $frozen holds a data shard of ${#data_keys[@]} keys and a parity shard of ${#parity_keys[@]}"

    fpid="$(cat "$REPAIR_PID_DIR/host-${frozen}.pid")"
    kill -0 "$fpid" 2>/dev/null || fail "repair: host $frozen is not running"

    local accepted=0
    kill -STOP "$fpid"
    log "repair: SIGSTOP host $frozen, writing $REPAIR_KEYS objects through $gate"
    for key in "${keys[@]}"; do
        if aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
            s3api put-object --bucket "$REPAIR_BUCKET" --key "$key" --body "$src" \
            >/dev/null 2>>"$RUN_DIR/repair-puts.txt"; then
            accepted=$(( accepted + 1 ))
        fi
    done
    kill -CONT "$fpid"
    log "repair: SIGCONT host $frozen; $accepted of $REPAIR_KEYS writes were accepted with it down"

    # The premise of everything below. Without it there is no redundancy gap,
    # and a sweep that found nothing to do would pass every check that follows.
    repair_check "$([ "$accepted" -eq "$REPAIR_KEYS" ] && echo true || echo false)" \
        "all $REPAIR_KEYS writes landed at k shards with host $frozen down"
    [ "$accepted" -eq "$REPAIR_KEYS" ] \
        || fail "repair: degraded writes are not in force, so the rest of the scenario is not attributable"

    # The gate that repairs the thawed host's blob node is the one in its own
    # process, so it has to be serving before the wait below means anything.
    warm_gate "$frozen_gate" "$REPAIR_BUCKET" "${keys[0]}" repair \
        || fail "repair: the thawed host's gate never served, so its sweep cannot be observed"

    # Only the keys whose data shard is on the thawed host can answer this: an
    # ordinary GET reads the data shards and never touches parity, so a parity
    # key reports no reconstruction whether or not it was ever repaired.
    local started deadline settled=false pending=0 seen first=""
    started="$(date +%s)"
    deadline=$(( started + REPAIR_DEADLINE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        pending=0
        for key in "${data_keys[@]}"; do
            seen="$(degraded_read "$gate" "$REPAIR_BUCKET" "$key" "$got" 2>/dev/null || true)"
            [ "$seen" = 0 ] || pending=$(( pending + 1 ))
        done
        # Recorded, not asserted: the sweep runs every five seconds and may
        # already have finished while the thawed gate was being warmed. What a
        # stopped host could not have taken is settled by the write count above.
        if [ -z "$first" ]; then
            first="$pending"
            log "repair: at the first read after the thaw, $pending of ${#data_keys[@]} objects still reconstructed"
        fi
        if [ "$pending" -eq 0 ]; then
            settled=true
            break
        fi
        sleep 5
    done
    if [ "$settled" = true ]; then
        repair_check true \
            "all ${#data_keys[@]} data shards were restored in $(( $(date +%s) - started ))s, and reading them costs no reconstruction"
    else
        repair_check false \
            "$pending of ${#data_keys[@]} objects still reconstruct after ${REPAIR_DEADLINE}s, so the sweep did not restore them"
    fi

    # Restored is not the same as restored correctly, and a rebuilt shard that
    # reads back as the wrong bytes would satisfy every count above.
    local bad=0
    for key in "${keys[@]}"; do
        if ! aws_s3 "$gate" s3 cp "s3://$REPAIR_BUCKET/$key" "$got" --only-show-errors 2>>"$EVENTS"; then
            log "repair: GET errored for $key"
            bad=$(( bad + 1 ))
            continue
        fi
        cmp -s "$src" "$got" || { log "repair: $key does not match what was written"; bad=$(( bad + 1 )); }
    done
    repair_check "$([ "$bad" -eq 0 ] && echo true || echo false)" \
        "all $REPAIR_KEYS objects read back byte for byte"

    # What the restored parity is worth, which no healthy read asks. One data
    # shard's host is stopped, so the read has to rebuild from the parity the
    # sweep wrote — bytes that were never on that node until it repaired them.
    local pkey phost ppid pgate
    pkey="${parity_keys[0]}"
    phost="$(shard_host "$REPAIR_CONFIG" "$REPAIR_BUCKET" "$pkey" data)"
    if [ -z "$phost" ] || [ "$phost" = "$frozen" ]; then
        fail "repair: no data shard of $pkey sits off host $frozen, so nothing forces its parity to be read"
    fi
    pgate="$(survivor_gate "$REPAIR_CONFIG" "$phost")"
    ppid="$(cat "$REPAIR_PID_DIR/host-${phost}.pid")"

    warm_gate "$pgate" "$REPAIR_BUCKET" "$pkey" repair-parity \
        || fail "repair: the read gate did not serve before host $phost was stopped"
    log "repair: stopping host $phost so $pkey rebuilds from the parity restored on host $frozen"
    kill -STOP "$ppid"
    seen="$(degraded_read "$pgate" "$REPAIR_BUCKET" "$pkey" "$got" 2>/dev/null || true)"
    kill -CONT "$ppid"

    if [ "$seen" = 0 ] || [ -z "$seen" ]; then
        repair_check false \
            "the read of $pkey reported '$seen' shards reconstructed, so it did not go through parity and proves nothing"
    else
        repair_check "$(cmp -s "$src" "$got" && echo true || echo false)" \
            "$pkey rebuilt correctly from $seen reconstructed shard(s), so the restored parity is sound"
    fi

    log "repair: stopping $REPAIR_CLUSTER"
    stop_clusters
    if [ "$REPAIR_FAILURES" -eq 0 ]; then
        log "repair: passed $REPAIR_CASES assertions"
    else
        log "repair: FAILED $REPAIR_FAILURES of $REPAIR_CASES assertions"
    fi
}

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = repair ]; then
    run_repair

    if [ "$SCENARIO" = repair ]; then
        echo "Stress results: $RUN_DIR"
        [ "$REPAIR_FAILURES" -eq 0 ] \
            || fail "repair failed $REPAIR_FAILURES of $REPAIR_CASES assertions"
        exit 0
    fi
fi

# --- Scenario: handoff ---
#
# The user-visible claim: with a host down, writes still land at full width —
# every shard on a node, none given up on — and the object stays exactly as
# redundant as one written with the cluster whole. When the host returns, the
# shards it never received come home.
#
# Degraded writes are deliberately left off here. A write acknowledged with a
# host down is then attributable to handoff and to nothing else: without it the
# floor is the whole stripe and the write is refused, which is what the
# torn-overwrite scenario asserts on the shared cluster.
#
# Like repair it runs its own cluster, for the same reason and on ports of its
# own.

HANDOFF_CLUSTER="${CONFIG_NAME}-handoff"
HANDOFF_CONFIG="$PREDA_CONFIG_DIR/$HANDOFF_CLUSTER.toml"
HANDOFF_PID_DIR="$PREDA_DIR/$HANDOFF_CLUSTER/pids"
HANDOFF_BUCKET="stress-handoff"
HANDOFF_KEYS="${STRESS_HANDOFF_KEYS:-12}"
HANDOFF_DEADLINE="${STRESS_HANDOFF_DEADLINE:-180}"
HANDOFF_FAILURES=0
HANDOFF_CASES=0

# render_handoff_profile turns handoff on and degraded writes explicitly off,
# so the write floor stays the full stripe. Repair is on so the shards can be
# watched coming home, and the bucket is public so an unsigned GET can read the
# header saying what a read cost.
render_handoff_profile() {
    render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$HANDOFF_CONFIG" "$(( PORT_OFFSET + 200 ))"
    pin_availability "$HANDOFF_CONFIG" false true
    cat >> "$HANDOFF_CONFIG" <<EOF

[repair]
enabled = true
interval_seconds = 5
page_size = 64

[[bucket]]
name = "$HANDOFF_BUCKET"
region = "$REGION"
public = true
account_id = "123456789012"
EOF
    grep -q '^hinted_handoff = true$' "$HANDOFF_CONFIG" \
        || fail "handoff: hinted_handoff was not written into $HANDOFF_CONFIG"
    if grep -q '^degraded_writes = true$' "$HANDOFF_CONFIG"; then
        fail "handoff: degraded writes are on, so an accepted write proves nothing about handoff"
    fi
    cp "$HANDOFF_CONFIG" "$RUN_DIR/$HANDOFF_CLUSTER.toml"
}

handoff_check() {
    local ok="$1" message="$2"
    HANDOFF_CASES=$(( HANDOFF_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "handoff: pass, $message"
    else
        log "handoff: FAIL $message"
        HANDOFF_FAILURES=$(( HANDOFF_FAILURES + 1 ))
    fi
}

run_handoff() {
    local src="$WORK_DIR/handoff-src.bin" got="$WORK_DIR/handoff-got.bin"
    local keys=() data_keys=()
    local key i role frozen gate fpid frozen_gate

    render_handoff_profile
    log "handoff: starting $HANDOFF_CLUSTER with hinted handoff on and the full stripe as the write floor"
    "$SCRIPTS_DIR/start.sh" -w "$HANDOFF_CLUSTER"

    openssl rand -out "$src" 2097152
    for i in $(seq 1 "$HANDOFF_KEYS"); do
        keys+=("$(printf 'handoff-%03d.bin' "$i")")
    done

    frozen="$(parse_hosts "$HANDOFF_CONFIG" | awk 'NR == 1 { print $1 }')"
    gate="$(survivor_gate "$HANDOFF_CONFIG" "$frozen")"
    [ -n "$gate" ] || fail "handoff: no gate survives stopping host $frozen"
    frozen_gate="$(parse_hosts "$HANDOFF_CONFIG" \
        | awk -v h="$frozen" '!f && $1 == h && $3 != "" { print "https://" $2 ":" $3; f = 1 }')"
    [ -n "$frozen_gate" ] || fail "handoff: host $frozen runs no gate, so nothing repairs its blob node"

    # Only a key whose data shard sits on the stopped host can say anything
    # about the read path: an ordinary GET reads the data shards and never
    # touches parity.
    for key in "${keys[@]}"; do
        role="$("$SHARD_PROBE" -config "$HANDOFF_CONFIG" -bucket "$HANDOFF_BUCKET" -key "$key" \
            | awk -v h="host=$frozen" '!f && $4 == h { sub(/^role=/, "", $2); print $2; f = 1 }')"
        if [ "$role" = data ]; then
            data_keys+=("$key")
        fi
    done
    [ "${#data_keys[@]}" -gt 0 ] \
        || fail "handoff: no key places a data shard on host $frozen, so the read check proves nothing"
    log "handoff: host $frozen holds a data shard of ${#data_keys[@]} of the $HANDOFF_KEYS keys"

    fpid="$(cat "$HANDOFF_PID_DIR/host-${frozen}.pid")"
    kill -0 "$fpid" 2>/dev/null || fail "handoff: host $frozen is not running"

    local accepted=0
    kill -STOP "$fpid"
    log "handoff: SIGSTOP host $frozen, writing $HANDOFF_KEYS objects through $gate"
    for key in "${keys[@]}"; do
        if aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
            s3api put-object --bucket "$HANDOFF_BUCKET" --key "$key" --body "$src" \
            >/dev/null 2>>"$RUN_DIR/handoff-puts.txt"; then
            accepted=$(( accepted + 1 ))
        fi
    done
    kill -CONT "$fpid"
    log "handoff: SIGCONT host $frozen; $accepted of $HANDOFF_KEYS writes were accepted with it down"

    # The whole claim in one number. The floor is the full stripe, so a write
    # acknowledged with a host down placed every shard somewhere, and the only
    # somewhere available was the node off the end of the ring.
    handoff_check "$([ "$accepted" -eq "$HANDOFF_KEYS" ] && echo true || echo false)" \
        "all $HANDOFF_KEYS writes landed at full width with host $frozen down"
    [ "$accepted" -eq "$HANDOFF_KEYS" ] \
        || fail "handoff: writes were refused with a host down, so nothing below is attributable"

    warm_gate "$frozen_gate" "$HANDOFF_BUCKET" "${keys[0]}" handoff \
        || fail "handoff: the thawed host's gate never served, so its sweep cannot be observed"

    # What the shards are worth. A handed-off object has to read back with no
    # reconstruction: the bytes are on a node the record does not name, and a
    # gate that could not find them there would be serving a stripe that is
    # complete only on paper.
    local bad=0 seen
    for key in "${data_keys[@]}"; do
        seen="$(degraded_read "$gate" "$HANDOFF_BUCKET" "$key" "$got" 2>/dev/null || true)"
        [ "$seen" = 0 ] || bad=$(( bad + 1 ))
    done
    handoff_check "$([ "$bad" -eq 0 ] && echo true || echo false)" \
        "reading the ${#data_keys[@]} objects whose data shard was handed off costs no reconstruction ($bad did)"

    # Home is where the record says. Stopping the holder is what tells the two
    # apart: until repair returns the shard, the only copy is on the node about
    # to be stopped and the read has to rebuild it from parity.
    local hkey holder hgate hpid started deadline settled=false
    hkey="${data_keys[0]}"
    holder="$(shard_host "$HANDOFF_CONFIG" "$HANDOFF_BUCKET" "$hkey" handoff)"
    [ -n "$holder" ] || fail "handoff: $hkey has no handoff holder, so the cluster has no node to spare"
    if [ "$holder" = "$frozen" ]; then
        fail "handoff: the holder of $hkey is the host that was down, which cannot have taken its shard"
    fi
    hgate="$(survivor_gate "$HANDOFF_CONFIG" "$holder")"
    hpid="$(cat "$HANDOFF_PID_DIR/host-${holder}.pid")"
    warm_gate "$hgate" "$HANDOFF_BUCKET" "$hkey" handoff-home \
        || fail "handoff: the read gate did not serve before host $holder was stopped"

    log "handoff: waiting for the sweep to return $hkey's shard from host $holder to host $frozen"
    started="$(date +%s)"
    deadline=$(( started + HANDOFF_DEADLINE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        kill -STOP "$hpid"
        seen="$(degraded_read "$hgate" "$HANDOFF_BUCKET" "$hkey" "$got" 2>/dev/null || true)"
        kill -CONT "$hpid"
        if [ "$seen" = 0 ] && cmp -s "$src" "$got"; then
            settled=true
            break
        fi
        sleep 5
    done
    handoff_check "$settled" \
        "$hkey reads without reconstruction while its holder is stopped, so the shard is back on host $frozen"

    # Restored is not the same as restored correctly, and every count above
    # would be satisfied by a shard that reads back as the wrong bytes.
    bad=0
    for key in "${keys[@]}"; do
        if ! aws_s3 "$gate" s3 cp "s3://$HANDOFF_BUCKET/$key" "$got" --only-show-errors 2>>"$EVENTS"; then
            log "handoff: GET errored for $key"
            bad=$(( bad + 1 ))
            continue
        fi
        cmp -s "$src" "$got" || { log "handoff: $key does not match what was written"; bad=$(( bad + 1 )); }
    done
    handoff_check "$([ "$bad" -eq 0 ] && echo true || echo false)" \
        "all $HANDOFF_KEYS objects read back byte for byte"

    log "handoff: stopping $HANDOFF_CLUSTER"
    stop_clusters
    if [ "$HANDOFF_FAILURES" -eq 0 ]; then
        log "handoff: passed $HANDOFF_CASES assertions"
    else
        log "handoff: FAILED $HANDOFF_FAILURES of $HANDOFF_CASES assertions"
    fi
}

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = handoff ]; then
    run_handoff

    if [ "$SCENARIO" = handoff ]; then
        echo "Stress results: $RUN_DIR"
        [ "$HANDOFF_FAILURES" -eq 0 ] \
            || fail "handoff failed $HANDOFF_FAILURES of $HANDOFF_CASES assertions"
        exit 0
    fi
fi

# --- Scenarios: node-rejoin, node-resync, node-rebuild ---
#
# Every other fault in this file is a SIGSTOP: the host is stalled, and what
# it holds is still on its disk when it thaws. These three take a host away
# properly and bring it back, which is the outage an operator actually has,
# and they differ only in how much state it comes back with.
#
#   node-rejoin   the disk survives, and the node is within the retained log,
#                 so metadata arrives by log replay
#   node-resync   the disk survives, but the profile pins the retention
#                 boundary so low that a dozen writes put the node past it,
#                 so metadata can only arrive by snapshot install
#   node-rebuild  the data directory is deleted, so there is no log, no
#                 metadata and no shard to come back to
#
# The middle one is the reason the raft knobs are configurable. TrailingLogs
# defaults to 10240, which is about 5,100 object writes, so reaching the
# snapshot path by writing to it costs minutes of upload to exercise one
# branch. Pinned at 8 it happens immediately, over the identical code path.

NODE_KEYS="${STRESS_NODE_KEYS:-12}"
NODE_PREKEYS="${STRESS_NODE_PREKEYS:-4}"
NODE_DEADLINE="${STRESS_NODE_DEADLINE:-240}"
NODE_FAILURES=0
NODE_CASES=0

node_check() {
    local ok="$1" message="$2"
    NODE_CASES=$(( NODE_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "$NODE_MODE: pass, $message"
    else
        log "$NODE_MODE: FAIL $message"
        NODE_FAILURES=$(( NODE_FAILURES + 1 ))
    fi
}

# stop_host takes one host down the way a machine goes down, and waits for the
# process to be gone rather than for the signal to be sent. A pid that is still
# alive still holds the ports, and the restart below would fail somewhere
# unrelated to what is being tested.
stop_host() {
    local cluster="$1" host="$2" pidfile pid waited=0
    pidfile="$PREDA_DIR/$cluster/pids/host-${host}.pid"
    [ -f "$pidfile" ] || fail "$NODE_MODE: no pidfile for host $host"
    pid="$(cat "$pidfile")"

    kill -TERM "$pid" 2>/dev/null || true
    while kill -0 "$pid" 2>/dev/null && [ "$waited" -lt 30 ]; do
        sleep 1
        waited=$(( waited + 1 ))
    done
    if kill -0 "$pid" 2>/dev/null; then
        kill -KILL "$pid" 2>/dev/null || true
        sleep 1
        log "$NODE_MODE: host $host ignored SIGTERM for ${waited}s and was killed"
    else
        log "$NODE_MODE: host $host stopped after ${waited}s"
    fi
    rm -f "$pidfile"
}

# start_host relaunches one host with the arguments start.sh gave it. The certs
# and the master key are cluster-wide and already on disk, so this is the same
# process the cluster started with rather than a new kind of node.
start_host() {
    local cluster="$1" host="$2"
    local base="$PREDA_DIR/$cluster"
    local config="$PREDA_CONFIG_DIR/$cluster.toml"

    mkdir -p "$base/host-${host}" "$base/logs" "$base/pids"
    nohup "$REPO_DIR/bin/s3d" \
        -config "$config" \
        -host "$host" \
        -data-dir "$base/host-${host}" \
        -tls-cert "$PREDA_DIR/server.pem" \
        -tls-key "$PREDA_DIR/server.key" \
        -encryption-key "$PREDA_DIR/master.key" \
        >> "$base/logs/host-${host}.log" 2>&1 9>&- &
    echo $! > "$base/pids/host-${host}.pid"
    log "$NODE_MODE: host $host restarted as pid $(cat "$base/pids/host-${host}.pid")"
}

# render_node_profile is the shared profile with the availability settings the
# scenario needs, plus — for the two snapshot cases — a retention boundary
# small enough to cross. snapshot_threshold and snapshot_interval_seconds are
# pinned with it: a boundary the leader never compacts past is not a boundary.
render_node_profile() {
    local target="$1" offset="$2" pin="$3"

    render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$target" "$offset"
    pin_availability "$target" true true
    cat >> "$target" <<EOF

[repair]
enabled = true
interval_seconds = 5
page_size = 64

[[bucket]]
name = "$NODE_BUCKET"
region = "$REGION"
public = true
account_id = "123456789012"
EOF
    if [ "$pin" = true ]; then
        cat >> "$target" <<'EOF'

[meta]
snapshot_interval_seconds = 1
snapshot_threshold = 4
trailing_logs = 8
EOF
    fi
    grep -q '^degraded_writes = true$' "$target" \
        || fail "$NODE_MODE: degraded_writes was not written into $target"
    cp "$target" "$RUN_DIR/$(basename "$target")"
}

# installs_seen counts snapshot installs in one host's journal. It reads the
# warning the FSM emits when a restore arrives after the replica is already
# serving, which is the only thing that distinguishes a leader sending a
# snapshot from raft replaying a local one at boot.
installs_seen() {
    local cluster="$1" host="$2" logfile
    logfile="$PREDA_DIR/$cluster/logs/host-${host}.log"
    [ -f "$logfile" ] || { echo 0; return; }
    # grep -c prints its zero and then exits 1, so the status is swallowed
    # rather than answered: an || branch here would print a second count.
    grep -c 'catching up by snapshot install' "$logfile" 2>/dev/null || true
}

# node_meta_status probes this scenario's own cluster. meta_status closes over
# the shared profile, so asking it about a replica of a scenario cluster gets an
# answer about a different cluster's node of that number, or no answer at all —
# the same trap shard_host takes its profile as an argument to avoid.
node_meta_status() {
    "$META_PROBE" -config "$NODE_CONFIG" -ca "$CA_FILE" "$@" 2>/dev/null || true
}

# leader_applied reads the meta leader's applied index, empty when no leader
# answered.
leader_applied() {
    node_meta_status "${NODE_META_ALL[@]}" \
        | awk '!f && /is_leader=true/ { for (i = 1; i <= NF; i++) if ($i ~ /^applied=/) { sub(/^applied=/, "", $i); print $i; f = 1; break } }'
}

# snapshot_index reads the log index of the newest snapshot one host
# persisted, 0 when it persisted none.
snapshot_index() {
    local index
    index="$(grep -h 'meta: snapshot persisted' "$PREDA_DIR/$1/logs/host-$2.log" 2>/dev/null \
        | tail -1 | grep -oP '"index":\K[0-9]+' || true)"
    echo "${index:-0}"
}

# snapshot_past waits up to 30s for one host to persist a snapshot past a log
# index.
snapshot_past() {
    local waited=0
    while [ "$waited" -lt 30 ]; do
        [ "$(snapshot_index "$1" "$2")" -gt "$3" ] && return 0
        sleep 2
        waited=$(( waited + 2 ))
    done
    return 1
}

# rejoined waits for one replica's applied index to reach the leader's. That is
# the property, and it is the reason nothing here asserts on a duration: a node
# that caught up in 40s on a loaded machine is not a failure, and a node that
# never caught up is not a slow pass.
rejoined() {
    local victim_meta="$1" deadline applied leader
    deadline=$(( $(date +%s) + NODE_DEADLINE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        leader="$(leader_applied)"
        applied="$(node_meta_status "$victim_meta" \
            | awk -v n="$victim_meta" '$1 == "node=" n { for (i = 1; i <= NF; i++) if ($i ~ /^applied=/) { sub(/^applied=/, "", $i); print $i } }')"
        if [ -n "$leader" ] && [ -n "$applied" ] && [ "$applied" -ge "$leader" ]; then
            echo "$applied"
            return 0
        fi
        sleep 3
    done
    echo "${applied:-none}"

    return 1
}

run_node_recovery() {
    NODE_MODE="$1"
    local pin="$2" offset="$3" wipe="$4"
    local cluster="${CONFIG_NAME}-$NODE_MODE"
    local config="$PREDA_CONFIG_DIR/$cluster.toml"
    local src="$WORK_DIR/$NODE_MODE-src.bin" got="$WORK_DIR/$NODE_MODE-got.bin"
    local keys=() data_keys=() key i victim gate victim_gate victim_meta
    local before after settled applied

    NODE_BUCKET="stress-$NODE_MODE"
    NODE_CONFIG="$config"
    render_node_profile "$config" "$offset" "$pin"
    log "$NODE_MODE: starting $cluster"
    "$SCRIPTS_DIR/start.sh" -w "$cluster"

    mapfile -t NODE_META_ALL < <(meta_nodes "$config" | awk '{print $2}')

    # The last host in the profile, so the scenario names one host rather than
    # whichever the hash happened to favour. It has to be one the cluster can
    # lose: a majority of meta replicas must survive it, or what is measured is
    # loss of quorum rather than a replica catching up.
    victim="$(parse_hosts "$config" | awk 'END { print $1 }')"
    victim_meta="$(meta_nodes "$config" | awk -v h="$victim" '!f && $1 == h { print $2; f = 1 }')"
    [ -n "$victim_meta" ] || fail "$NODE_MODE: host $victim runs no meta replica"
    [ "$(( ${#NODE_META_ALL[@]} - 1 ))" -gt $(( ${#NODE_META_ALL[@]} / 2 )) ] \
        || fail "$NODE_MODE: losing host $victim leaves no quorum"

    gate="$(survivor_gate "$config" "$victim")"
    [ -n "$gate" ] || fail "$NODE_MODE: no gate survives losing host $victim"
    victim_gate="$(parse_hosts "$config" \
        | awk -v h="$victim" '!f && $1 == h && $3 != "" { print "https://" $2 ":" $3; f = 1 }')"
    [ -n "$victim_gate" ] || fail "$NODE_MODE: host $victim runs no gate"

    openssl rand -out "$src" 1048576
    for i in $(seq 1 "$NODE_KEYS"); do
        keys+=("$(printf '%s-%03d.bin' "$NODE_MODE" "$i")")
    done

    # Only a key whose data shard the victim owns can answer the
    # no-reconstruction check: an ordinary GET reads the data shards and never
    # touches parity, so a parity key reports nothing either way.
    for key in "${keys[@]}"; do
        if [ "$("$SHARD_PROBE" -config "$config" -bucket "$NODE_BUCKET" -key "$key" \
            | awk -v h="host=$victim" '!f && $4 == h { sub(/^role=/, "", $2); print $2; f = 1 }')" = data ]; then
            data_keys+=("$key")
        fi
    done
    [ "${#data_keys[@]}" -gt 0 ] \
        || fail "$NODE_MODE: no key places a data shard on host $victim"

    # Objects written while the victim is still up, so its metadata store holds
    # rows the snapshot will also hold. Without them every row is new on the way
    # back and the restore cannot show it kept anything.
    local pre_keys=() pre_accepted=0 pre_from stop_at host
    pre_from="$(leader_applied)"
    for i in $(seq 1 "$NODE_PREKEYS"); do
        pre_keys+=("$(printf '%s-pre-%03d.bin' "$NODE_MODE" "$i")")
    done
    for key in "${pre_keys[@]}"; do
        if aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
            s3api put-object --bucket "$NODE_BUCKET" --key "$key" --body "$src" \
            >/dev/null 2>>"$RUN_DIR/$NODE_MODE-puts.txt"; then
            pre_accepted=$(( pre_accepted + 1 ))
        fi
    done
    node_check "$([ "$pre_accepted" -eq "$NODE_PREKEYS" ] && echo true || echo false)" \
        "all $NODE_PREKEYS objects predating the outage landed while host $victim was up"

    # Boot restores the victim's newest local snapshot before any install, so
    # the install can report kept rows only if that snapshot holds a row
    # written above.
    if [ "$pin" = true ] && [ "$wipe" = false ]; then
        snapshot_past "$cluster" "$victim" "${pre_from:-0}" \
            || fail "$NODE_MODE: host $victim persisted no snapshot past index ${pre_from:-0}; its newest is at $(snapshot_index "$cluster" "$victim")"
    fi

    stop_at="$(leader_applied)"
    before="$(installs_seen "$cluster" "$victim")"
    stop_host "$cluster" "$victim"

    local accepted=0
    log "$NODE_MODE: writing $NODE_KEYS objects through $gate with host $victim gone"
    for key in "${keys[@]}"; do
        if aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
            s3api put-object --bucket "$NODE_BUCKET" --key "$key" --body "$src" \
            >/dev/null 2>>"$RUN_DIR/$NODE_MODE-puts.txt"; then
            accepted=$(( accepted + 1 ))
        fi
    done
    node_check "$([ "$accepted" -eq "$NODE_KEYS" ] && echo true || echo false)" \
        "all $NODE_KEYS writes landed with host $victim gone"
    [ "$accepted" -eq "$NODE_KEYS" ] \
        || fail "$NODE_MODE: writes did not land, so nothing below is attributable"

    # The snapshot cases need the leader to compact past the victim's position.
    # Every surviving replica must snapshot past it, so the leader does too.
    if [ "$pin" = true ]; then
        for host in $(meta_nodes "$config" | awk -v v="$victim" '$1 != v { print $1 }'); do
            snapshot_past "$cluster" "$host" "${stop_at:-0}" \
                || fail "$NODE_MODE: host $host persisted no snapshot past index ${stop_at:-0}; its newest is at $(snapshot_index "$cluster" "$host")"
        done
        log "$NODE_MODE: every surviving replica persisted a snapshot past index ${stop_at:-0}"
    fi

    if [ "$wipe" = true ]; then
        rm -rf "${PREDA_DIR:?}/$cluster/host-${victim:?}"
        log "$NODE_MODE: deleted host $victim data directory — no raft log, no metadata, no shards"
    fi

    start_host "$cluster" "$victim"

    if applied="$(rejoined "$victim_meta")"; then
        node_check true "host $victim rejoined and applied index reached the leader at $applied"
    else
        node_check false "host $victim never caught up; applied index stuck at $applied"
    fi

    after="$(installs_seen "$cluster" "$victim")"
    if [ "$pin" = true ]; then
        node_check "$([ "$after" -gt "$before" ] && echo true || echo false)" \
            "host $victim caught up by snapshot install, which is the path the pinned retention forces"
    else
        node_check "$([ "$after" -eq "$before" ] && echo true || echo false)" \
            "host $victim caught up by log replay, with no snapshot install"
    fi

    # The gate in the returned host's own process has to be serving before its
    # sweep can be observed, and a gate that never serves would make every
    # check below pass by reading somewhere else.
    warm_gate "$victim_gate" "$NODE_BUCKET" "${keys[0]}" "$NODE_MODE" \
        || fail "$NODE_MODE: the returned host's gate never served"

    local intact=0
    for key in "${keys[@]}"; do
        if aws_s3 "$victim_gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
            s3 cp "s3://$NODE_BUCKET/$key" "$got" --only-show-errors >/dev/null 2>&1 \
            && diff -q "$src" "$got" >/dev/null 2>&1; then
            intact=$(( intact + 1 ))
        fi
    done
    node_check "$([ "$intact" -eq "$NODE_KEYS" ] && echo true || echo false)" \
        "all $NODE_KEYS objects read back byte for byte through the returned host"

    local pre_intact=0
    for key in "${pre_keys[@]}"; do
        if aws_s3 "$victim_gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
            s3 cp "s3://$NODE_BUCKET/$key" "$got" --only-show-errors >/dev/null 2>&1 \
            && diff -q "$src" "$got" >/dev/null 2>&1; then
            pre_intact=$(( pre_intact + 1 ))
        fi
    done
    node_check "$([ "$pre_intact" -eq "$NODE_PREKEYS" ] && echo true || echo false)" \
        "all $NODE_PREKEYS objects predating the outage survived the catch-up"

    # A restore onto a store that kept its disk must merge rather than rewrite:
    # the rows it already held are reported unchanged. Reading zero here would
    # mean the store was cleared and rebuilt, which is the window this replaced.
    if [ "$pin" = true ] && [ "$wipe" = false ]; then
        local unchanged
        unchanged="$(grep -h 'meta: snapshot restored' \
            "$PREDA_DIR/$cluster/logs/host-${victim}.log" 2>/dev/null \
            | tail -1 | grep -oP '"unchanged":\K[0-9]+' || true)"
        node_check "$([ "${unchanged:-0}" -gt 0 ] && echo true || echo false)" \
            "the restore kept ${unchanged:-0} rows it already held instead of rewriting the store"
    fi

    # Shards are the other half of catching up, and they come back by repair
    # rather than by raft. A read that costs no reconstruction is the evidence:
    # the gate would have hedged to parity and said so if the shard were missing
    # or at the wrong generation.
    local deadline pending=0 seen first=""
    settled=false
    deadline=$(( $(date +%s) + NODE_DEADLINE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        pending=0
        for key in "${data_keys[@]}"; do
            seen="$(degraded_read "$gate" "$NODE_BUCKET" "$key" "$got" 2>/dev/null || true)"
            [ "$seen" = 0 ] || pending=$(( pending + 1 ))
        done
        if [ -z "$first" ]; then
            first="$pending"
            log "$NODE_MODE: at the first read after the restart, $pending of ${#data_keys[@]} objects still reconstructed"
        fi
        if [ "$pending" -eq 0 ]; then
            settled=true
            break
        fi
        sleep 5
    done
    node_check "$settled" \
        "every object whose data shard host $victim owns reads with no reconstruction, so repair restored them"

    # For the node that lost everything, one more: take away the parity as
    # well. A read then has no way to answer except from the rebuilt shard
    # itself, so it distinguishes a shard that is really back from a header
    # that merely says no reconstruction was needed.
    if [ "$wipe" = true ] && [ "$settled" = true ]; then
        local proof="${data_keys[0]}" parity_host parity_gate
        parity_host="$(shard_host "$config" "$NODE_BUCKET" "$proof" parity)"
        if [ -z "$parity_host" ] || [ "$parity_host" = "$victim" ]; then
            log "$NODE_MODE: $proof keeps its parity on host $victim, so the parity-down check is not available"
        else
            parity_gate="$(parse_hosts "$config" \
                | awk -v a="$victim" -v b="$parity_host" '!f && $1 != a && $1 != b && $3 != "" { print "https://" $2 ":" $3; f = 1 }')"
            stop_host "$cluster" "$parity_host"
            seen="$(degraded_read "$parity_gate" "$NODE_BUCKET" "$proof" "$got" 2>/dev/null || echo failed)"
            node_check "$([ "$seen" = 0 ] && diff -q "$src" "$got" >/dev/null 2>&1 && echo true || echo false)" \
                "$proof reads correctly with its parity host $parity_host also down, so host $victim rebuilt the shard itself"
            start_host "$cluster" "$parity_host"
        fi
    fi

    log "$NODE_MODE: stopping $cluster"
    stop_clusters

    # The snapshot lifecycle is only reported in the returning host's log, and
    # the work directory does not survive the run, so a failure investigated
    # afterwards has nothing to read unless the logs are copied out here.
    mkdir -p "$RUN_DIR/logs-$NODE_MODE"
    cp -R "$PREDA_DIR/$cluster/logs/." "$RUN_DIR/logs-$NODE_MODE/" 2>/dev/null || true
    if [ "$NODE_FAILURES" -eq 0 ]; then
        log "$NODE_MODE: passed $NODE_CASES assertions"
    else
        log "$NODE_MODE: FAILED $NODE_FAILURES of $NODE_CASES assertions"
    fi
}

for node_scenario in node-rejoin node-resync node-rebuild; do
    if [ "$SCENARIO" = all ] || [ "$SCENARIO" = "$node_scenario" ]; then
        case "$node_scenario" in
            node-rejoin)  run_node_recovery node-rejoin  false "$(( PORT_OFFSET + 400 ))" false ;;
            node-resync)  run_node_recovery node-resync  true  "$(( PORT_OFFSET + 500 ))" false ;;
            node-rebuild) run_node_recovery node-rebuild true  "$(( PORT_OFFSET + 600 ))" true  ;;
        esac

        if [ "$SCENARIO" = "$node_scenario" ]; then
            echo "Stress results: $RUN_DIR"
            [ "$NODE_FAILURES" -eq 0 ] \
                || fail "$node_scenario failed $NODE_FAILURES of $NODE_CASES assertions"
            exit 0
        fi
    fi
done

# --- Scenario: upgrade ---
#
# Stop every node on an earlier release, start them all on this build, and
# check the old data and a legacy delete tombstone survive it. Not in "all":
# it builds the earlier release from its tag, which a shallow clone lacks.

UPGRADE_FROM="${STRESS_UPGRADE_FROM:-v1.26.0}"
UPGRADE_DEADLINE="${STRESS_UPGRADE_DEADLINE:-120}"
UPGRADE_VERSIONS="${STRESS_UPGRADE_VERSIONS:-3}"
UPGRADE_KEYS="${STRESS_UPGRADE_KEYS:-4}"
UPGRADE_CLUSTER="${CONFIG_NAME}-upgrade"
UPGRADE_CONFIG="$PREDA_CONFIG_DIR/$UPGRADE_CLUSTER.toml"
UPGRADE_PLAIN="stress-upgrade-plain"
UPGRADE_VERSIONED="stress-upgrade-versioned"
UPGRADE_ACKED="$WORK_DIR/upgrade-acked.txt"
UPGRADE_FAILURES=0
UPGRADE_CASES=0
COND_FAILURES=0
COND_CASES=0

upgrade_check() {
    local ok="$1" message="$2"
    UPGRADE_CASES=$(( UPGRADE_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "upgrade: pass, $message"
    else
        log "upgrade: FAIL $message"
        UPGRADE_FAILURES=$(( UPGRADE_FAILURES + 1 ))
    fi
}

# cond_check counts the conditional-write phase apart from the rest, so the
# verdict says which half failed.
cond_check() {
    local ok="$1" message="$2"
    COND_CASES=$(( COND_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "upgrade[conditional-write]: pass, $message"
    else
        log "upgrade[conditional-write]: FAIL $message"
        COND_FAILURES=$(( COND_FAILURES + 1 ))
    fi
}

# upgrade_build_from builds the earlier release from its tag into the work
# directory, with that release's own Makefile and go.mod.
upgrade_build_from() {
    local src="$WORK_DIR/upgrade-from"
    git -C "$REPO_DIR" rev-parse --verify --quiet "refs/tags/$UPGRADE_FROM^{commit}" >/dev/null \
        || fail "upgrade: tag $UPGRADE_FROM is not in this clone (git fetch origin tag $UPGRADE_FROM)"
    mkdir -p "$src"
    git -C "$REPO_DIR" archive "$UPGRADE_FROM" | tar -x -C "$src"

    # A release that already writes scoped tombstones would leave no legacy
    # row, and the reclaim check below would test nothing.
    if grep -q 'deleted-epoch:' "$src/internal/gate/handlers/delete_object.go"; then
        fail "upgrade: $UPGRADE_FROM already writes scoped tombstones, so it cannot leave a legacy one"
    fi

    log "upgrade: building $UPGRADE_FROM from its tag"
    GOWORK=off make -C "$src" go_build >"$RUN_DIR/upgrade-build.log" 2>&1 \
        || fail "upgrade: building $UPGRADE_FROM failed; see $RUN_DIR/upgrade-build.log"
    UPGRADE_FROM_BIN="$src/bin/s3d"
}

render_upgrade_profile() {
    render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$UPGRADE_CONFIG" "$(( PORT_OFFSET + 1000 ))"
    cat >> "$UPGRADE_CONFIG" <<'PROFILE'

[reaper]
interval_seconds = 2
PROFILE
    cp "$UPGRADE_CONFIG" "$RUN_DIR/$UPGRADE_CLUSTER.toml"
}

# upgrade_wait_ready polls every host's readiness gate, which answers only once
# the host sees a meta leader and its blob nodes are open.
upgrade_wait_ready() {
    local label="$1" admin addr deadline
    admin="$(awk -F= '/^[[:space:]]*admin_port[[:space:]]*=/ { gsub(/[[:space:]]/, "", $2); print $2; exit }' "$UPGRADE_CONFIG")"
    [ -n "$admin" ] || fail "upgrade: $UPGRADE_CONFIG names no admin_port"
    deadline=$(( $(date +%s) + 90 ))
    for addr in $(parse_hosts "$UPGRADE_CONFIG" | awk '{ print $2 }'); do
        until curl -fsS --max-time 5 "http://$addr:$admin/readyz" >/dev/null 2>&1; do
            [ "$(date +%s)" -lt "$deadline" ] \
                || fail "upgrade: $addr did not report ready within 90s $label"
            sleep 2
        done
    done
    log "upgrade: every host reports ready $label"
}

# upgrade_running_binary reports whether every host process runs the named
# binary, which is the version check: one build, so one version.
upgrade_running_binary() {
    local want pidfile pid got
    want="$(readlink -f "$1")"
    for pidfile in "$PREDA_DIR/$UPGRADE_CLUSTER"/pids/*.pid; do
        [ -e "$pidfile" ] || return 1
        pid="$(cat "$pidfile")"
        got="$(readlink -f "/proc/$pid/exe" 2>/dev/null)" || return 1
        [ "$got" = "$want" ] || { log "upgrade: pid $pid runs $got, not $want"; return 1; }
    done
}

# upgrade_save_logs copies the node logs before a restart, because start.sh
# truncates each log when it launches the host again.
upgrade_save_logs() {
    mkdir -p "$RUN_DIR/logs-upgrade/$1"
    cp -R "$PREDA_DIR/$UPGRADE_CLUSTER/logs/." "$RUN_DIR/logs-upgrade/$1/" 2>/dev/null || true
}

# upgrade_put writes one object and records "bucket key version etag body". It
# prints nothing and fails when the write is not acknowledged.
upgrade_put() {
    local gate="$1" bucket="$2" key="$3" body="$4" out etag version
    out="$(aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
        s3api put-object --bucket "$bucket" --key "$key" --body "$body" \
        --query '[ETag, VersionId]' --output text 2>>"$RUN_DIR/upgrade-errors.txt")" || return 1
    read -r etag version <<< "$out"
    [ -n "$etag" ] || return 1
    case "$version" in ""|None|null) version=- ;; esac
    echo "$bucket $key $version $etag $body" >> "$UPGRADE_ACKED"
}

# upgrade_get reads one object, or one version of it, and prints its ETag.
upgrade_get() {
    local gate="$1" bucket="$2" key="$3" version="$4" out="$5"
    local args=(--bucket "$bucket" --key "$key")
    [ "$version" = - ] || args+=(--version-id "$version")
    aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
        s3api get-object "${args[@]}" "$out" --query ETag --output text 2>>"$RUN_DIR/upgrade-errors.txt"
}

# upgrade_readback reads every acknowledged record through one gate and checks
# its body and ETag, logging each one that differs.
upgrade_readback() {
    local gate="$1" label="$2" got="$WORK_DIR/upgrade-got.bin"
    local bucket key version etag body seen ok=0 total=0
    while read -r bucket key version etag body <&3; do
        total=$(( total + 1 ))
        seen="$(upgrade_get "$gate" "$bucket" "$key" "$version" "$got" || true)"
        if [ "$seen" = "$etag" ] && cmp -s "$body" "$got"; then
            ok=$(( ok + 1 ))
        else
            log "upgrade: $bucket/$key version $version read ETag '${seen:-none}' want $etag through $gate"
        fi
    done 3< "$UPGRADE_ACKED"
    upgrade_check "$([ "$total" -gt 0 ] && [ "$ok" -eq "$total" ] && echo true || echo false)" \
        "$ok of $total acknowledged objects and versions read back with body and ETag through $gate $label"
}

# upgrade_dump writes the dump of one stopped node's Badger store to a file,
# and returns 1 when the store is missing or cannot be read. The callers below
# run in a command substitution, so each failure is returned, not exited.
upgrade_dump() {
    local mode="$1" dir="$2" out="$3"
    if [ ! -d "$dir" ]; then
        echo "upgrade: the $mode store $dir is missing" >&2
        return 1
    fi
    if ! "$BADGER_PROBE" -mode "$mode" "$dir" > "$out" 2>>"$RUN_DIR/upgrade-errors.txt"; then
        echo "upgrade: the $mode store $dir could not be dumped" >&2
        return 1
    fi
}

# upgrade_tombstone_epochs prints the epoch of the legacy tombstone of
# bucket/key once per meta store that holds it, and returns 1 when a store
# cannot be read or holds a tombstone of the key that does not decode.
upgrade_tombstone_epochs() {
    local bucket="$1" key="$2" host node dump="$WORK_DIR/upgrade-meta.dump" rows
    while read -r host node <&3; do
        upgrade_dump meta "$PREDA_DIR/$UPGRADE_CLUSTER/host-$host/node-$node/badger" "$dump" || return 1
        rows="$(grep -F 'objects/deleted:' "$dump" | grep -F "/$bucket/$key  " || true)"
        [ -n "$rows" ] || continue
        if grep -qF 'tombstone undecodable' <<< "$rows"; then
            echo "upgrade: meta node $node holds a tombstone of $bucket/$key that does not decode" >&2
            return 1
        fi
        grep -F "tombstone bucket=$bucket key=$key epoch=" <<< "$rows" | sed 's/.* epoch=//' || true
    done 3< <(meta_nodes "$UPGRADE_CONFIG")
}

# upgrade_intents_on_disk counts the meta stores that still hold a write intent
# for bucket/key. The cluster must be stopped: Badger locks its store.
upgrade_intents_on_disk() {
    local bucket="$1" key="$2" hash host node held=0 dump="$WORK_DIR/upgrade-meta.dump"
    hash="$(printf '%s' "$bucket/$key" | sha256sum | awk '{ print $1 }')"
    while read -r host node <&3; do
        upgrade_dump meta "$PREDA_DIR/$UPGRADE_CLUSTER/host-$host/node-$node/badger" "$dump" || return 1
        if grep -qF "intents/<$hash" "$dump"; then
            held=$(( held + 1 ))
        fi
    done 3< <(meta_nodes "$UPGRADE_CONFIG")
    echo "$held"
}

# upgrade_shards_on_host prints "<node> <index>" for every shard of bucket/key
# that the placement puts on host, handoff excluded.
upgrade_shards_on_host() {
    local bucket="$1" key="$2" host="$3" placed
    placed="$("$SHARD_PROBE" -config "$UPGRADE_CONFIG" -bucket "$bucket" -key "$key")" || return 1
    awk -v h="host=$host" '$2 != "role=handoff" && $4 == h {
        sub(/^node=/, "", $3); sub(/^shard=/, "", $1); print $3, $1 }' <<< "$placed"
}

# upgrade_shard_rows prints each row that a stopped blob node on host holds for
# a shard of bucket/key at epoch: live, prepared or retained.
upgrade_shard_rows() {
    local bucket="$1" key="$2" host="$3" epoch="$4" hash node index placed dump="$WORK_DIR/upgrade-blob.dump"
    hash="$(printf '%s' "$bucket/$key" | sha256sum | awk '{ print substr($1, 1, 16) }')"
    placed="$(upgrade_shards_on_host "$bucket" "$key" "$host")" || return 1
    if [ -z "$placed" ]; then
        echo "upgrade: the placement of $bucket/$key puts no shard on host $host" >&2
        return 1
    fi
    while read -r node index <&3; do
        upgrade_dump blob "$PREDA_DIR/$UPGRADE_CLUSTER/host-$host/node-$node/db" "$dump" || return 1
        grep -E "^(shard|prep|retain) +key=$hash\.\. index=$index  epoch=$epoch " "$dump" \
            | sed "s/^/node=$node /" || true
    done 3<<< "$placed"
}

# cond_put sends PutObject with If-None-Match: * and prints "200 <etag>",
# "412", or the error code the gate answered instead.
cond_put() {
    local gate="$1" bucket="$2" key="$3" body="$4" err="$WORK_DIR/upgrade-cond.err" out
    if out="$(aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
        s3api put-object --bucket "$bucket" --key "$key" --body "$body" --if-none-match '*' \
        --query ETag --output text 2>"$err")"; then
        echo "200 $out"
        return
    fi
    cat "$err" >> "$RUN_DIR/upgrade-errors.txt"
    if grep -q '(PreconditionFailed)' "$err"; then
        echo 412
    else
        echo "error $(grep -o '([A-Za-z]*)' "$err" | head -1)"
    fi
}

run_upgrade() {
    local src_dir="$WORK_DIR/upgrade-bodies" got="$WORK_DIR/upgrade-got.bin"
    local victim gate gates=() i key body doomed="" held new_bin

    BADGER_PROBE="$WORK_DIR/badgerdump"
    go build -o "$BADGER_PROBE" "$REPO_DIR/scripts/bench/badgerdump"
    TOMB_PROBE="$WORK_DIR/tombstones"
    go build -o "$TOMB_PROBE" "$REPO_DIR/scripts/bench/tombstones"
    new_bin="$REPO_DIR/bin/s3d"
    [ -x "$new_bin" ] || fail "upgrade: $new_bin is missing (run make build)"

    upgrade_build_from
    render_upgrade_profile
    mkdir -p "$src_dir"
    : > "$UPGRADE_ACKED"

    # --- Phase: the earlier release writes the data ---
    log "upgrade: starting $UPGRADE_CLUSTER on $UPGRADE_FROM"
    PREDA_S3D_BINARY="$UPGRADE_FROM_BIN" "$SCRIPTS_DIR/start.sh" -w "$UPGRADE_CLUSTER"
    upgrade_wait_ready "on $UPGRADE_FROM"
    upgrade_running_binary "$UPGRADE_FROM_BIN" \
        || fail "upgrade: not every host runs the $UPGRADE_FROM build"

    # The host that is down for the delete is the last, and the meta group
    # keeps quorum without it, so the delete measures a failed shard fan-out
    # rather than a lost quorum.
    victim="$(parse_hosts "$UPGRADE_CONFIG" | awk 'END { print $1 }')"
    gate="$(survivor_gate "$UPGRADE_CONFIG" "$victim")"
    [ -n "$gate" ] || fail "upgrade: no gate survives losing host $victim"
    mapfile -t gates < <(gate_endpoints "$UPGRADE_CONFIG" | sed 's#^#https://#')

    aws_s3 "$gate" s3 mb "s3://$UPGRADE_PLAIN" >/dev/null
    aws_s3 "$gate" s3 mb "s3://$UPGRADE_VERSIONED" >/dev/null
    aws_s3 "$gate" s3api put-bucket-versioning --bucket "$UPGRADE_VERSIONED" \
        --versioning-configuration Status=Enabled

    local written=0 want=0
    for i in $(seq 1 "$UPGRADE_KEYS"); do
        key="$(printf 'plain-%03d.bin' "$i")"
        body="$src_dir/$key"
        openssl rand -out "$body" $(( 65536 * i ))
        want=$(( want + 1 ))
        upgrade_put "$gate" "$UPGRADE_PLAIN" "$key" "$body" && written=$(( written + 1 ))
    done
    for i in $(seq 1 "$UPGRADE_VERSIONS"); do
        body="$src_dir/doc-v$i.bin"
        openssl rand -out "$body" $(( 131072 + i ))
        want=$(( want + 1 ))
        upgrade_put "$gate" "$UPGRADE_VERSIONED" doc.bin "$body" && written=$(( written + 1 ))
    done
    body="$src_dir/single.bin"
    openssl rand -out "$body" 1048576
    want=$(( want + 1 ))
    upgrade_put "$gate" "$UPGRADE_VERSIONED" single.bin "$body" && written=$(( written + 1 ))
    [ "$written" -eq "$want" ] \
        || fail "upgrade: $written of $want writes on $UPGRADE_FROM were acknowledged, so nothing below is attributable"
    log "upgrade: $written objects and versions acknowledged on $UPGRADE_FROM"

    # The delete target must keep a shard on the host that goes down, or its
    # fan-out succeeds and no tombstone is written.
    for i in $(seq 1 64); do
        key="$(printf 'doomed-%03d.bin' "$i")"
        if "$SHARD_PROBE" -config "$UPGRADE_CONFIG" -bucket "$UPGRADE_PLAIN" -key "$key" \
            | awk -v h="host=$victim" '$2 != "role=handoff" && $4 == h { f = 1 } END { exit !f }'; then
            doomed="$key"
            break
        fi
    done
    [ -n "$doomed" ] || fail "upgrade: no candidate key places a shard on host $victim"
    openssl rand -out "$src_dir/$doomed" 262144
    aws_s3 "$gate" s3api put-object --bucket "$UPGRADE_PLAIN" --key "$doomed" \
        --body "$src_dir/$doomed" >/dev/null \
        || fail "upgrade: writing $doomed on $UPGRADE_FROM failed"

    upgrade_readback "$gate" "on $UPGRADE_FROM, before the outage"

    NODE_MODE=upgrade
    stop_host "$UPGRADE_CLUSTER" "$victim"
    log "upgrade: deleting $doomed with shard host $victim down"
    aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
        s3api delete-object --bucket "$UPGRADE_PLAIN" --key "$doomed" >/dev/null \
        2>>"$RUN_DIR/upgrade-errors.txt" \
        || fail "upgrade: the delete of $doomed with host $victim down was not acknowledged"

    # --- Phase: stop every node and install the new release on all of them ---
    upgrade_save_logs "1-$UPGRADE_FROM"
    log "upgrade: stopping every node, with host $victim still down"
    stop_clusters

    local epochs tomb_epoch legacy_rows
    epochs="$(upgrade_tombstone_epochs "$UPGRADE_PLAIN" "$doomed")" \
        || fail "upgrade: the meta stores could not be inspected for the tombstone of $doomed"
    held="$(grep -c . <<< "$epochs" || true)"
    upgrade_check "$([ "$held" -gt 0 ] && echo true || echo false)" \
        "the stopped cluster holds the legacy tombstone of $doomed in $held meta store(s)"
    [ "$held" -gt 0 ] \
        || fail "upgrade: no legacy tombstone survived to the upgrade, so the reclaim check would test nothing"
    [ "$(sort -u <<< "$epochs" | grep -c .)" -eq 1 ] \
        || fail "upgrade: the meta stores disagree on the epoch of the tombstone of $doomed: $(sort -u <<< "$epochs" | tr '\n' ' ')"
    tomb_epoch="$(head -1 <<< "$epochs")"
    grep -qxE '[0-9a-f]{16}' <<< "$tomb_epoch" \
        || fail "upgrade: the tombstone of $doomed names no epoch: '$tomb_epoch'"

    # The host that was down for the delete still holds its shard, at the epoch
    # the tombstone owes. That shard is what the reaper must reclaim.
    legacy_rows="$(upgrade_shard_rows "$UPGRADE_PLAIN" "$doomed" "$victim" "$tomb_epoch")" \
        || fail "upgrade: the blob stores of host $victim could not be inspected before the upgrade"
    printf '%s\n' "$legacy_rows" > "$RUN_DIR/upgrade-legacy-shards.txt"
    upgrade_check "$(grep -q 'shard  key=' <<< "$legacy_rows" && echo true || echo false)" \
        "host $victim holds the legacy shard of $doomed at the tombstone's epoch $tomb_epoch before the upgrade"

    log "upgrade: starting every node on $(git -C "$REPO_DIR" rev-parse --short HEAD)"
    "$SCRIPTS_DIR/start.sh" -w "$UPGRADE_CLUSTER"
    upgrade_wait_ready "after the upgrade"
    if upgrade_running_binary "$new_bin"; then
        upgrade_check true "every host runs the new build"
    else
        upgrade_check false "not every host runs the new build"
    fi

    # --- Phase: the new release reads the old data ---
    warm_gate "${gates[0]}" "$UPGRADE_PLAIN" plain-001.bin upgrade \
        || fail "upgrade: no gate served after the upgrade"
    for gate in "${gates[@]}"; do
        upgrade_readback "$gate" "after the upgrade"
    done

    local versions
    versions="$(aws_s3 "${gates[0]}" s3api list-object-versions --bucket "$UPGRADE_VERSIONED" \
        --prefix doc.bin --query 'length(Versions)' --output text 2>>"$RUN_DIR/upgrade-errors.txt" || true)"
    upgrade_check "$([ "$versions" = "$UPGRADE_VERSIONS" ] && echo true || echo false)" \
        "doc.bin lists $versions of $UPGRADE_VERSIONS versions after the upgrade"

    local head_err="$WORK_DIR/upgrade-head.err"
    if aws_s3 "${gates[0]}" s3api head-object --bucket "$UPGRADE_PLAIN" --key "$doomed" >/dev/null 2>"$head_err"; then
        upgrade_check false "$doomed, deleted on $UPGRADE_FROM, is readable again after the upgrade"
    else
        upgrade_check "$(grep -q '(404)' "$head_err" && echo true || echo false)" \
            "$doomed, deleted on $UPGRADE_FROM, answers 404 after the upgrade"
    fi

    local deadline reclaimed=false listing started
    started="$(date +%s)"
    deadline=$(( started + UPGRADE_DEADLINE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        if listing="$("$TOMB_PROBE" -config "$UPGRADE_CONFIG" -ca "$CA_FILE" 2>>"$RUN_DIR/upgrade-errors.txt")" \
            && ! grep -qF "bucket=$UPGRADE_PLAIN key=$doomed epoch=" <<< "$listing"; then
            reclaimed=true
            break
        fi
        sleep 2
    done
    printf '%s\n' "${listing:-}" > "$RUN_DIR/upgrade-tombstones.txt"
    upgrade_check "$reclaimed" \
        "the reaper reclaimed the legacy tombstone of $doomed $(( $(date +%s) - started ))s after the first probe"

    # --- Phase: conditional-write ---
    # Counted on its own, so it does not hide the result of the upgrade itself.
    local cond_key="conditional.bin" first second answer cond_etag=""
    first="$src_dir/conditional-1.bin"
    second="$src_dir/conditional-2.bin"
    openssl rand -out "$first" 65536
    openssl rand -out "$second" 65536

    answer="$(cond_put "${gates[0]}" "$UPGRADE_PLAIN" "$cond_key" "$first")"
    cond_check "$([ "${answer%% *}" = 200 ] && echo true || echo false)" \
        "If-None-Match: * on new key $cond_key answered ${answer}, want 200"
    [ "${answer%% *}" = 200 ] && cond_etag="${answer#* }"

    answer="$(cond_put "${gates[1]}" "$UPGRADE_PLAIN" "$cond_key" "$second")"
    cond_check "$([ "$answer" = 412 ] && echo true || echo false)" \
        "a second If-None-Match: * on $cond_key answered ${answer}, want 412"

    # --- Phase: restart every node and read the conditional object back ---
    upgrade_save_logs 2-upgraded
    log "upgrade: restarting every node"
    stop_clusters
    legacy_rows="$(upgrade_shard_rows "$UPGRADE_PLAIN" "$doomed" "$victim" "$tomb_epoch")" \
        || fail "upgrade: the blob stores of host $victim could not be inspected after the reclaim"
    printf '%s\n' "$legacy_rows" > "$RUN_DIR/upgrade-reclaimed-shards.txt"
    upgrade_check "$([ -z "$legacy_rows" ] && echo true || echo false)" \
        "host $victim holds no shard of $doomed at epoch $tomb_epoch after the reclaim"
    held="$(upgrade_intents_on_disk "$UPGRADE_PLAIN" "$cond_key")" \
        || fail "upgrade: the meta stores could not be inspected for write intents of $cond_key"
    cond_check "$([ "$held" -eq 0 ] && echo true || echo false)" \
        "$held meta store(s) hold a write intent for $cond_key before the restart, want 0"
    "$SCRIPTS_DIR/start.sh" -w "$UPGRADE_CLUSTER"
    upgrade_wait_ready "after the restart"
    warm_gate "${gates[0]}" "$UPGRADE_PLAIN" plain-001.bin upgrade \
        || fail "upgrade: no gate served after the restart"

    local seen
    for gate in "${gates[@]}"; do
        upgrade_readback "$gate" "after the restart"
        seen="$(upgrade_get "$gate" "$UPGRADE_PLAIN" "$cond_key" - "$got" || true)"
        cond_check "$([ -n "$cond_etag" ] && [ "$seen" = "$cond_etag" ] && cmp -s "$first" "$got" && echo true || echo false)" \
            "$cond_key reads back the first body with ETag ${cond_etag:-none} through $gate after the restart"
    done

    upgrade_save_logs 3-restarted
    log "upgrade: stopping $UPGRADE_CLUSTER"
    stop_clusters
    held="$(upgrade_intents_on_disk "$UPGRADE_PLAIN" "$cond_key")" \
        || fail "upgrade: the meta stores could not be inspected for write intents of $cond_key"
    cond_check "$([ "$held" -eq 0 ] && echo true || echo false)" \
        "$held meta store(s) hold a write intent for $cond_key after the restart, want 0"

    if [ "$UPGRADE_FAILURES" -eq 0 ]; then
        log "upgrade: passed $UPGRADE_CASES assertions"
    else
        log "upgrade: FAILED $UPGRADE_FAILURES of $UPGRADE_CASES assertions"
    fi
    if [ "$COND_FAILURES" -eq 0 ]; then
        log "upgrade[conditional-write]: passed $COND_CASES assertions"
    else
        log "upgrade[conditional-write]: FAILED $COND_FAILURES of $COND_CASES assertions"
    fi
}

if [ "$SCENARIO" = upgrade ]; then
    run_upgrade
    echo "Stress results: $RUN_DIR"
    [ $(( UPGRADE_FAILURES + COND_FAILURES )) -eq 0 ] \
        || fail "upgrade failed $UPGRADE_FAILURES of $UPGRADE_CASES upgrade assertions and $COND_FAILURES of $COND_CASES conditional-write assertions"
    exit 0
fi

# --- Scenario: conditional ---
#
# Conditional PutObject through every gate of a cluster that takes only
# conditional writes: a create race, compare-and-swap writers, and two SIGKILL
# rounds, one of a follower host and one of the meta leader's host.

CS_CLUSTER="${CONFIG_NAME}-conditional"
CS_CONFIG="$PREDA_CONFIG_DIR/$CS_CLUSTER.toml"
CS_PLAIN="stress-cond-plain"
CS_ENABLED="stress-cond-enabled"
CS_SUSPENDED="stress-cond-suspended"
CS_PACE="${STRESS_COND_PACE:-6}"
CS_SETTLE="${STRESS_COND_SETTLE:-180}"
CS_CAS_KEYS="${STRESS_COND_CAS_KEYS:-2}"
CS_CAS_ATTEMPTS="${STRESS_COND_CAS_ATTEMPTS:-6}"
CS_DIR="$WORK_DIR/conditional"
CS_OUT="$RUN_DIR/conditional"
CS_EXPECT="$CS_DIR/expect.txt"
CS_FAILURES=0
CS_CASES=0

cs_check() {
    local ok="$1" message="$2"
    CS_CASES=$(( CS_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "conditional: pass, $message"
    else
        log "conditional: FAIL $message"
        CS_FAILURES=$(( CS_FAILURES + 1 ))
    fi
}

render_conditional_profile() {
    render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$CS_CONFIG" "$(( PORT_OFFSET + 1100 ))"
    pin_availability "$CS_CONFIG" true true
    pin_repair_off "$CS_CONFIG"
    cat >> "$CS_CONFIG" <<'PROFILE'

[reaper]
interval_seconds = 2
intent_max_age_seconds = 20
PROFILE
    cp "$CS_CONFIG" "$RUN_DIR/$CS_CLUSTER.toml"
}

# kill_host is stop_host with SIGKILL, so the host gets no chance to finish
# anything; it waits until the process is gone.
kill_host() {
    local cluster="$1" host="$2" pidfile pid waited=0
    pidfile="$PREDA_DIR/$cluster/pids/host-${host}.pid"
    [ -f "$pidfile" ] || fail "$NODE_MODE: no pidfile for host $host"
    pid="$(cat "$pidfile")"
    kill -KILL "$pid" 2>/dev/null || true
    while kill -0 "$pid" 2>/dev/null && [ "$waited" -lt 30 ]; do
        sleep 1
        waited=$(( waited + 1 ))
    done
    kill -0 "$pid" 2>/dev/null && fail "$NODE_MODE: host $host survived SIGKILL"
    rm -f "$pidfile"
    log "$NODE_MODE: host $host killed with SIGKILL"
}

# cs_wait_ready polls the readiness gate of every host except the one named in
# $2, which may be empty.
cs_wait_ready() {
    local label="$1" skip="${2:-}" admin host addr deadline
    admin="$(awk -F= '/^[[:space:]]*admin_port[[:space:]]*=/ { gsub(/[[:space:]]/, "", $2); print $2; exit }' "$CS_CONFIG")"
    deadline=$(( $(date +%s) + 90 ))
    while read -r host addr _; do
        [ "$host" = "$skip" ] && continue
        until curl -fsS --max-time 5 "http://$addr:$admin/readyz" >/dev/null 2>&1; do
            [ "$(date +%s)" -lt "$deadline" ] \
                || fail "conditional: $addr did not report ready within 90s $label"
            sleep 2
        done
    done < <(parse_hosts "$CS_CONFIG")
    log "conditional: every running host reports ready $label"
}

cs_start_hosts() {
    local skip="${1:-}" host
    for host in $(parse_hosts "$CS_CONFIG" | awk '{ print $1 }'); do
        [ "$host" = "$skip" ] || start_host "$CS_CLUSTER" "$host"
    done
}

# cs_stop_hosts stops each host with SIGTERM. Unlike stop.sh it leaves the
# loopback aliases in place, so start_host can bring the hosts back.
cs_stop_hosts() {
    local host
    for host in $(parse_hosts "$CS_CONFIG" | awk '{ print $1 }'); do
        [ -f "$PREDA_DIR/$CS_CLUSTER/pids/host-${host}.pid" ] && stop_host "$CS_CLUSTER" "$host"
    done
    return 0
}

cs_save_logs() {
    mkdir -p "$CS_OUT/logs/$1"
    cp -R "$PREDA_DIR/$CS_CLUSTER/logs/." "$CS_OUT/logs/$1/" 2>/dev/null || true
}

# cs_listing prints the tombstone and intent listing, and fails when the
# cluster did not answer it.
cs_listing() {
    "$TOMB_PROBE" -config "$CS_CONFIG" -ca "$CA_FILE" -timeout 15s 2>>"$CS_DIR/probe-errors.txt"
}

# cs_settle polls the intent table until it is empty, against a deadline.
cs_settle() {
    local label="$1" started deadline listing="" empty=false
    started="$(date +%s)"
    deadline=$(( started + CS_SETTLE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        if listing="$(cs_listing)" && grep -qx 'intents=0' <<< "$listing"; then
            empty=true
            break
        fi
        sleep 2
    done
    printf '%s\n' "$listing" > "$CS_OUT/intents-$label.txt"
    cs_check "$empty" "the intent table is empty $(( $(date +%s) - started ))s after $label"
    [ "$empty" = true ] || fail "conditional: the intents never settled after $label, so nothing below is attributable"
}

cs_etag_of() {
    md5sum "$1" | awk '{ print $1 }'
}

# cs_race runs racedput for one key, with the headers after the sixth argument.
cs_race() {
    local out="$1" bucket="$2" key="$3" endpoints="$4" bodies="$5" pace="$6" h args=()
    shift 6
    for h in "$@"; do args+=(-header "$h"); done
    "$RACE_PROBE" -endpoints "$endpoints" -bucket "$bucket" -key "$key" -bodies "$bodies" \
        -pace "${pace}s" -region "$REGION" -access-key "$ACCESS_KEY" -secret-key "$SECRET_KEY" \
        "${args[@]}" > "$out" 2>>"$CS_DIR/probe-errors.txt" || true
}

# cs_answer prints "status etag start_ms end_ms" for a one-writer race, with
# status "none" when the writer got no answer.
cs_answer() {
    awk '/^writer=/ {
        s = "none"; e = "-"; st = "-"; en = "-"
        for (i = 1; i <= NF; i++) {
            n = index($i, "="); k = substr($i, 1, n - 1); v = substr($i, n + 1)
            if (k == "status") s = v; else if (k == "etag") e = v
            else if (k == "start_ms") st = v; else if (k == "end_ms") en = v
        }
        print s, e, st, en; exit
    }' "$1"
}

# cs_read reads bucket/key through gate into out and prints its unquoted ETag,
# or "absent" for a 404 and "error" for any other failure.
cs_read() {
    local gate="$1" bucket="$2" key="$3" out="$4" err="$CS_DIR/read.err" etag
    if etag="$(aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
        s3api get-object --bucket "$bucket" --key "$key" "$out" --query ETag --output text 2>"$err")"; then
        echo "${etag//\"/}"
    elif grep -qE '\((NoSuchKey|404)\)' "$err"; then
        echo absent
    else
        cat "$err" >> "$CS_DIR/read-errors.txt"
        echo error
    fi
}

# cs_state names what bucket/key holds against an expectation line: "a" or
# "b" for one of its bodies with its ETag, "absent", or "other".
cs_state() {
    local gate="$1" bucket="$2" key="$3" body_a="$4" etag_a="$5" body_b="$6" etag_b="$7"
    local got="$CS_DIR/state.bin" etag
    etag="$(cs_read "$gate" "$bucket" "$key" "$got")"
    if [ "$etag" = absent ]; then
        echo absent
    elif [ "$body_a" != - ] && [ "$etag" = "$etag_a" ] && cmp -s "$body_a" "$got"; then
        echo a
    elif [ "$body_b" != - ] && [ "$etag" = "$etag_b" ] && cmp -s "$body_b" "$got"; then
        echo b
    else
        echo "other(etag=$etag)"
    fi
}

# cs_expect records what a write left: rule exact (a), either (a or b), maybe
# (a or absent) or absent.
cs_expect() {
    echo "$*" >> "$CS_EXPECT"
}

cs_allowed() {
    case "$1:$2" in
        exact:a|either:a|either:b|maybe:a|maybe:absent|absent:absent) return 0 ;;
    esac
    return 1
}

# cs_readback holds every recorded write to its rule through each gate named,
# and requires every gate to report the same state.
cs_readback() {
    local label="$1" gate rule bucket key body_a etag_a body_b etag_b state first ok total
    shift
    ok=0
    total=0
    while read -r rule bucket key body_a etag_a body_b etag_b <&3; do
        total=$(( total + 1 ))
        first=""
        for gate in "$@"; do
            state="$(cs_state "$gate" "$bucket" "$key" "$body_a" "$etag_a" "$body_b" "$etag_b")"
            if ! cs_allowed "$rule" "$state"; then
                log "conditional: $bucket/$key reads $state through $gate, which rule $rule does not allow"
                first=bad
                break
            fi
            if [ -n "$first" ] && [ "$first" != "$state" ]; then
                log "conditional: $bucket/$key reads $state through $gate and $first through another gate"
                first=bad
                break
            fi
            first="$state"
        done
        [ "$first" = bad ] || ok=$(( ok + 1 ))
    done 3< "$CS_EXPECT"
    cs_check "$([ "$total" -gt 0 ] && [ "$ok" -eq "$total" ] && echo true || echo false)" \
        "$ok of $total writes read back as their answers allow through ${#@} gate(s) $label"
}

# --- Phase: create race ---
cs_create_race() {
    local writers=6 nkeys=8 rounds=3 endpoints w round k key bodies="" pids=() p
    local dir="$CS_DIR/race" lines n200 n412 other winner wgate wetag read_gate got etag
    mkdir -p "$dir"
    endpoints="$(printf '%s\n' "${CS_GATES[@]}" | paste -sd,)"
    for w in $(seq 1 "$writers"); do
        openssl rand -out "$dir/c$w.bin" 65536
        bodies="${bodies:+$bodies,}$dir/c$w.bin"
    done
    for round in $(seq 1 "$rounds"); do
        pids=()
        for k in $(seq 1 "$nkeys"); do
            key="$(printf 'race-r%02d-k%02d.bin' "$round" "$k")"
            cs_race "$dir/$key.race" "$CS_PLAIN" "$key" "$endpoints" "$bodies" 0 'If-None-Match: *' &
            pids+=("$!")
        done
        for p in "${pids[@]}"; do wait "$p" || true; done
        log "conditional: race round $round sent $writers If-None-Match: * writers at each of $nkeys keys"
    done

    got="$dir/got.bin"
    for round in $(seq 1 "$rounds"); do
        for k in $(seq 1 "$nkeys"); do
            key="$(printf 'race-r%02d-k%02d.bin' "$round" "$k")"
            lines="$(grep '^writer=' "$dir/$key.race" || true)"
            n200="$(grep -c ' status=200 ' <<< "$lines" || true)"
            n412="$(grep -c ' status=412 ' <<< "$lines" || true)"
            other="$(grep -v -e ' status=200 ' -e ' status=412 ' <<< "$lines" \
                | grep -oE 'status=[0-9]+|outcome=client_error' | sort | uniq -c | paste -sd' ' || true)"
            cs_check "$([ "$n200" -eq 1 ] && [ "$n412" -eq $(( writers - 1 )) ] && echo true || echo false)" \
                "$key took $n200 answer 200 and $n412 answer 412 of $writers writers${other:+, and also $other}"
            [ "$n200" -eq 1 ] || continue
            winner="$(awk '/ status=200 / { sub(/^writer=/, "", $1); print $1 }' <<< "$lines")"
            wgate="$(awk '/ status=200 / { sub(/^endpoint=/, "", $2); print $2 }' <<< "$lines")"
            wetag="$(awk '/ status=200 / { for (i = 1; i <= NF; i++) if ($i ~ /^etag=/) { sub(/^etag=/, "", $i); print $i } }' <<< "$lines")"
            read_gate="$(printf '%s\n' "${CS_GATES[@]}" | grep -vxF "$wgate" | head -1 || true)"
            etag="$(cs_read "$read_gate" "$CS_PLAIN" "$key" "$got")"
            cs_check "$([ "$etag" = "$wetag" ] && cmp -s "$dir/$winner.bin" "$got" && echo true || echo false)" \
                "$key reads back the body of winner $winner with ETag $wetag through $read_gate, which did not write it"
            cs_expect exact "$CS_PLAIN" "$key" "$dir/$winner.bin" "$wetag" - -
        done
    done
    cp "$dir"/*.race "$CS_OUT/" 2>/dev/null || true
}

# --- Phase: compare-and-swap ---
# cs_cas_check holds one key's casloop record to the counter, the 409 rule and,
# on the Enabled bucket, the version chain.
cs_cas_check() {
    local bucket="$1" key="$2" rec="$3" status="$4"
    local n200 dup bad n409 stopped seen final_etag final_head final_counter final_id want_id want_etag
    local got="$CS_DIR/cas/$bucket-$key.final"

    cs_check "$([ "$status" -eq 0 ] && grep -q '^seed status=200 ' "$rec" && echo true || echo false)" \
        "$bucket/$key was seeded with If-None-Match: * (casloop exit $status)"
    bad="$(grep -E '^(put|read) ' "$rec" | grep -vE '^put .* status=(200|409|412) |^read .* status=200 etag=[^ ]+ counter=' || true)"
    cs_check "$([ -z "$bad" ] && echo true || echo false)" \
        "$bucket/$key: every write answered 200, 409 or 412 and every read 200 with no fault injected"
    [ -z "$bad" ] || printf '%s\n' "$bad" | head -5 | while read -r line; do log "conditional: $bucket/$key unexpected: $line"; done

    n200="$(grep -cE '^put .* status=200 ' "$rec" || true)"
    n409="$(grep -cE '^put .* status=409 ' "$rec" || true)"
    grep -E '^put .* status=409 ' "$rec" | while read -r line; do log "conditional: $bucket/$key 409: $line"; done || true
    log "conditional: $bucket/$key counted $n409 answer(s) 409 and $n200 answer(s) 200"
    dup="$(grep -E '^put .* status=200 ' "$rec" | grep -oE ' counter=[0-9]+' | sort | uniq -d | paste -sd' ' || true)"
    cs_check "$([ -z "$dup" ] && echo true || echo false)" \
        "$bucket/$key: no two 200 answers claim one counter${dup:+ (claimed twice:$dup)}"

    final_etag="$(cs_read "${CS_GATES[0]}" "$bucket" "$key" "$got")"
    final_head="$(head -1 "$got" 2>/dev/null || true)"
    final_counter="$(grep -oE '^counter=[0-9]+' <<< "$final_head" | cut -d= -f2 || true)"
    final_id="$(grep -oE ' body=[^ ]+' <<< "$final_head" | cut -d= -f2 || true)"
    if [ "$n200" -eq 0 ]; then
        want_id=seed
        want_etag="$(awk '/^seed / { for (i = 1; i <= NF; i++) if ($i ~ /^etag=/) { sub(/^etag=/, "", $i); print $i } }' "$rec")"
    else
        want_id="$(grep -E "^put .* status=200 .* counter=$n200 " "$rec" | grep -oE ' body=[^ ]+' | cut -d= -f2 | head -1 || true)"
        want_etag="$(grep -E "^put .* status=200 .* counter=$n200 " "$rec" | grep -oE ' etag=[^ ]+' | cut -d= -f2 | head -1 || true)"
    fi
    cs_check "$([ "$final_counter" = "$n200" ] && [ "$final_id" = "$want_id" ] && [ "$final_etag" = "$want_etag" ] && echo true || echo false)" \
        "$bucket/$key ends at counter ${final_counter:-none} from ${final_id:-none}, want $n200 from $want_id with ETag $want_etag"
    cs_expect exact "$bucket" "$key" "$got" "$want_etag" - -

    # Every try of an attempt that stopped on 409 must never have been read.
    stopped="$(awk '/^attempt / && / result=conflict / { w = ""; a = ""
        for (i = 1; i <= NF; i++) { if ($i ~ /^writer=/) w = substr($i, 8); if ($i ~ /^attempt=/) a = substr($i, 9) }
        print w "/" a "/" }' "$rec")"
    seen=""
    if [ -n "$stopped" ]; then
        seen="$( { grep -E '^read .* status=200 ' "$rec" | grep -oE ' body=[^ ]+' | cut -d= -f2; echo "$final_id"; } \
            | grep -F "$stopped" || true)"
    fi
    cs_check "$([ -z "$seen" ] && echo true || echo false)" \
        "$bucket/$key: $(grep -c . <<< "$stopped" || true) attempt(s) that stopped on 409 changed nothing${seen:+, but read back: $seen}"

    [ "$bucket" = "$CS_ENABLED" ] || return 0
    cs_version_chain "$bucket" "$key" "$rec" "$n200"
}

# cs_version_chain requires the versions of an Enabled key to be the seed and
# each acknowledged write, each one based on the version before it.
cs_version_chain() {
    local bucket="$1" key="$2" rec="$3" n200="$4" listing vid vetag
    local dir="$CS_DIR/cas/versions-$key"
    local chain="$dir/chain.txt" based counter id prev want broken=""
    mkdir -p "$dir"
    : > "$chain"
    listing="$(aws_s3 "${CS_GATES[0]}" s3api list-object-versions --bucket "$bucket" --prefix "$key" \
        --query 'Versions[].[VersionId, ETag]' --output text 2>>"$CS_DIR/read-errors.txt" || true)"
    while read -r vid vetag; do
        [ -n "$vid" ] || continue
        aws_s3 "${CS_GATES[0]}" s3api get-object --bucket "$bucket" --key "$key" --version-id "$vid" \
            "$dir/v.bin" >/dev/null 2>>"$CS_DIR/read-errors.txt" || { broken="unreadable version $vid"; break; }
        based="$(head -1 "$dir/v.bin")"
        echo "$(grep -oE '^counter=[0-9]+' <<< "$based" | cut -d= -f2) ${vetag//\"/} $(grep -oE ' body=[^ ]+' <<< "$based" | cut -d= -f2) $(grep -oE ' prev=[^ ]+' <<< "$based" | cut -d= -f2)" >> "$chain"
    done <<< "$listing"
    sort -n -o "$chain" "$chain"
    cp "$chain" "$CS_OUT/versions-$bucket-$key.txt"

    if [ -z "$broken" ]; then
        prev=""
        want=0
        while read -r counter vetag id based; do
            if [ "$counter" != "$want" ]; then
                broken="counter $counter where $want was due"
            elif [ "$want" -eq 0 ] && [ "$id" != seed ]; then
                broken="the first version is $id, not the seed"
            elif [ "$want" -gt 0 ] && [ "$based" != "$prev" ]; then
                broken="version $counter is based on $based, not on version $(( want - 1 )) with ETag $prev"
            elif [ "$want" -gt 0 ] && ! grep -qE "^put .* status=200 .* counter=$counter body=$id etag=$vetag\$" "$rec"; then
                broken="version $counter ($id) is no acknowledged write"
            fi
            [ -z "$broken" ] || break
            prev="$vetag"
            want=$(( want + 1 ))
        done < "$chain"
        [ -n "$broken" ] || [ "$want" -eq $(( n200 + 1 )) ] || broken="$want versions for $n200 acknowledged writes"
    fi
    cs_check "$([ -z "$broken" ] && echo true || echo false)" \
        "$bucket/$key versions form one chain of $(( n200 + 1 )) from the seed${broken:+: $broken}"
}

cs_cas() {
    local endpoints bucket k key pids=() names=() i status
    mkdir -p "$CS_DIR/cas"
    endpoints="$(printf '%s\n' "${CS_GATES[@]}" | paste -sd,)"
    for bucket in "$CS_PLAIN" "$CS_ENABLED" "$CS_SUSPENDED"; do
        for k in $(seq 1 "$CS_CAS_KEYS"); do
            key="$(printf 'cas-k%02d.txt' "$k")"
            "$CAS_PROBE" -endpoints "$endpoints" -bucket "$bucket" -key "$key" -writers 4 \
                -attempts "$CS_CAS_ATTEMPTS" -retries 3 -region "$REGION" \
                -access-key "$ACCESS_KEY" -secret-key "$SECRET_KEY" \
                > "$CS_DIR/cas/$bucket-$key.cas" 2>>"$CS_DIR/probe-errors.txt" &
            pids+=("$!")
            names+=("$bucket $key")
        done
    done
    for i in "${!pids[@]}"; do
        status=0
        wait "${pids[$i]}" || status=$?
        read -r bucket key <<< "${names[$i]}"
        cp "$CS_DIR/cas/$bucket-$key.cas" "$CS_OUT/"
        cs_cas_check "$bucket" "$key" "$CS_DIR/cas/$bucket-$key.cas" "$status"
    done
}

# --- Phase: crash rounds ---
# cs_role_host names the host whose meta replica leads, or one that follows.
cs_role_host() {
    local role="$1" ids leader
    mapfile -t ids < <(meta_nodes "$CS_CONFIG" | awk '{ print $2 }')
    leader="$("$META_PROBE" -config "$CS_CONFIG" -ca "$CA_FILE" "${ids[@]}" 2>/dev/null \
        | awk '!f && /is_leader=true/ { sub(/^node=/, "", $1); print $1; f = 1 }' || true)"
    [ -n "$leader" ] || return 1
    if [ "$role" = leader ]; then
        meta_nodes "$CS_CONFIG" | awk -v n="$leader" '$2 == n { print $1 }'
    else
        meta_nodes "$CS_CONFIG" | awk -v n="$leader" '$2 != n { h = $1 } END { print h }'
    fi
}

# cs_keys_on_host prints count keys under prefix whose placement puts an owner
# shard on host.
cs_keys_on_host() {
    local prefix="$1" host="$2" count="$3" i=0 found=0 key
    while [ "$found" -lt "$count" ] && [ "$i" -lt 256 ]; do
        i=$(( i + 1 ))
        key="$(printf '%s-%03d.bin' "$prefix" "$i")"
        if "$SHARD_PROBE" -config "$CS_CONFIG" -bucket "$CS_PLAIN" -key "$key" \
            | awk -v h="host=$host" '$2 != "role=handoff" && $4 == h { f = 1 } END { exit !f }'; then
            echo "$key"
            found=$(( found + 1 ))
        fi
    done
}

cs_crash_round() {
    local role="$1" victim victim_gate others=()
    local writes="$CS_DIR/$role-writes.txt"
    local key gate kind body seed seed_etag out i n pids=() p answer status etag start end
    local dir="$CS_DIR/$role" listing pending_seen=false kill_ms deadline round_keys in_flight n=0

    victim="$(cs_role_host "$role")" || fail "conditional: no meta leader to resolve a $role host"
    [ -n "$victim" ] || fail "conditional: no $role host"
    victim_gate="$(gate_of "$CS_CONFIG" "$victim")"
    mapfile -t others < <(parse_hosts "$CS_CONFIG" | awk -v h="$victim" '$1 != h && $3 != "" { print "https://" $2 ":" $3 }')
    log "conditional: $role round kills host $victim, gate $victim_gate"
    mkdir -p "$dir"
    : > "$writes"

    # Fresh creates through the victim's gate, and creates and overwrites with
    # a shard on its blob node through every gate.
    for i in 1 2 3; do echo "create $role-create-v-$i.bin $victim_gate" >> "$writes"; done
    i=0
    while read -r key; do
        echo "create $key ${others[$(( i % ${#others[@]} ))]}" >> "$writes"
        i=$(( i + 1 ))
    done < <(cs_keys_on_host "$role-create-o" "$victim" 6)
    i=0
    while read -r key; do
        if [ "$i" -lt 3 ]; then
            echo "overwrite $key $victim_gate" >> "$writes"
        else
            echo "overwrite $key ${others[$(( i % ${#others[@]} ))]}" >> "$writes"
        fi
        i=$(( i + 1 ))
    done < <(cs_keys_on_host "$role-over" "$victim" 9)
    [ "$(grep -c . "$writes")" -eq 18 ] || fail "conditional: too few keys place a shard on host $victim"

    # Seeds go in before the fault, so a 503 here fails the run.
    while read -r kind key gate <&3; do
        [ "$kind" = overwrite ] || continue
        openssl rand -out "$dir/seed-$key" 131072
        cs_race "$dir/seed-$key.race" "$CS_PLAIN" "$key" "${others[0]}" "$dir/seed-$key" 0 'If-None-Match: *'
        read -r status etag _ <<< "$(cs_answer "$dir/seed-$key.race")"
        cs_check "$([ "$status" = 200 ] && [ "$etag" = "$(cs_etag_of "$dir/seed-$key")" ] && echo true || echo false)" \
            "$role round: seed of $key answered ${status:-nothing} before the fault, want 200"
    done 3< "$writes"

    while read -r kind key gate <&3; do
        openssl rand -out "$dir/$key" 262144
        if [ "$kind" = create ]; then
            cs_race "$dir/$key.race" "$CS_PLAIN" "$key" "$gate" "$dir/$key" "$CS_PACE" 'If-None-Match: *' &
        else
            seed_etag="$(cs_etag_of "$dir/seed-$key")"
            cs_race "$dir/$key.race" "$CS_PLAIN" "$key" "$gate" "$dir/$key" "$CS_PACE" "If-Match: \"$seed_etag\"" &
        fi
        pids+=("$!")
    done 3< "$writes"
    round_keys="$(awk '{ print $2 }' "$writes")"

    # The kill waits for the intents, so it lands while bodies are still sending.
    deadline=$(( $(date +%s) + CS_PACE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        listing="$(cs_listing || true)"
        n="$(grep '^intent state=pending ' <<< "$listing" | grep -oE ' key=[^ ]+' | cut -d= -f2 | grep -cxF "$round_keys" || true)"
        [ "$n" -ge 9 ] && break
        sleep 0.2
    done
    NODE_MODE=conditional
    kill_ms="$(date +%s%3N)"
    kill_host "$CS_CLUSTER" "$victim"
    log "conditional: $role round saw $n pending intents of its writes before the kill"

    deadline=$(( $(date +%s) + 30 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        if listing="$(cs_listing)" && grep '^intent state=pending ' <<< "$listing" \
            | grep -oE ' key=[^ ]+' | cut -d= -f2 | grep -qxF "$round_keys"; then
            pending_seen=true
            printf '%s\n' "$listing" > "$CS_OUT/intents-$role-after-kill.txt"
            break
        fi
        sleep 1
    done

    for p in "${pids[@]}"; do wait "$p" || true; done
    log "conditional: every $role round writer has its answer"
    start_host "$CS_CLUSTER" "$victim"
    cs_wait_ready "after the $role round restart"
    cs_settle "the $role round"

    in_flight=0
    while read -r kind key gate <&3; do
        read -r status etag start end <<< "$(cs_answer "$dir/$key.race")"
        cp "$dir/$key.race" "$CS_OUT/$role-$key.race"
        log "conditional: $role round $kind $key through $gate answered ${status:-nothing}"
        if [ "${start:--}" != - ] && [ "${end:--}" != - ] && [ "$start" -le "$kill_ms" ] && [ "$end" -gt "$kill_ms" ]; then
            in_flight=$(( in_flight + 1 ))
        fi
        body="$dir/$key"
        seed="$dir/seed-$key"
        case "$kind:$status" in
            create:200|overwrite:200)
                cs_check "$([ "$etag" = "$(cs_etag_of "$body")" ] && echo true || echo false)" \
                    "$role round: the 200 of $key carries the ETag of its body"
                cs_expect exact "$CS_PLAIN" "$key" "$body" "$etag" - - ;;
            create:500|create:none)
                cs_expect maybe "$CS_PLAIN" "$key" "$body" "$(cs_etag_of "$body")" - - ;;
            create:412|create:404|create:503)
                cs_expect absent "$CS_PLAIN" "$key" - - - - ;;
            overwrite:500|overwrite:none)
                cs_expect either "$CS_PLAIN" "$key" "$body" "$(cs_etag_of "$body")" "$seed" "$(cs_etag_of "$seed")" ;;
            overwrite:412|overwrite:404|overwrite:503)
                cs_expect exact "$CS_PLAIN" "$key" "$seed" "$(cs_etag_of "$seed")" - - ;;
            *)
                cs_check false "$role round: $kind $key answered ${status:-nothing}, which no rule accepts" ;;
        esac
    done 3< "$writes"
    cs_check "$([ "$in_flight" -gt 0 ] && echo true || echo false)" \
        "$role round: $in_flight write(s) were in flight at the kill (inconclusive when none)"
    cs_check "$pending_seen" "$role round: a pending intent of its writes was seen after the kill (inconclusive when none)"

    [ "$role" = leader ] || return 0
    cs_fence_evidence "$writes" "$victim_gate"
}

# cs_fence_evidence requires one write through a surviving gate to log an
# unknown outcome and a settlement of that same epoch.
cs_fence_evidence() {
    local writes="$1" victim_gate="$2" kind key gate epoch found="" logs
    logs="$PREDA_DIR/$CS_CLUSTER/logs"
    while read -r kind key gate <&3; do
        [ "$gate" = "$victim_gate" ] && continue
        for epoch in $(cat "$logs"/host-*.log | jq -Rr --arg k "$key" \
            'fromjson? | select(.msg == "Conditional write outcome unknown; fencing its intent" and .key == $k) | .epoch'); do
            if cat "$logs"/host-*.log | jq -Rr --arg e "$epoch" \
                'fromjson? | select((.msg == "Conditional write outcome decided by its fence" or .msg == "Reaper settled intent") and .epoch == $e) | .msg' \
                | grep -q .; then
                found="$key epoch $epoch"
                break 2
            fi
        done
    done 3< "$writes"
    cs_check "$([ -n "$found" ] && echo true || echo false)" \
        "leader round: ${found:-no write} through a surviving gate logged an unknown outcome and its settlement (inconclusive when none)"
}

# --- Phase: held abort ---
# cs_keys_off_host prints count keys under prefix whose placement puts no owner
# shard on host.
cs_keys_off_host() {
    local prefix="$1" host="$2" count="$3" i=0 found=0 key
    while [ "$found" -lt "$count" ] && [ "$i" -lt 256 ]; do
        i=$(( i + 1 ))
        key="$(printf '%s-%03d.bin' "$prefix" "$i")"
        if "$SHARD_PROBE" -config "$CS_CONFIG" -bucket "$CS_PLAIN" -key "$key" \
            | awk -v h="host=$host" '$2 != "role=handoff" { n++; if ($4 == h) f = 1 } END { exit !(n > 0 && !f) }'; then
            echo "$key"
            found=$(( found + 1 ))
        fi
    done
}

# cs_held_pending prints the epoch of each pending intent of the given keys
# in a listing.
cs_held_pending() {
    grep '^intent state=pending ' <<< "$1" | grep -F -f <(sed 's/^/ key=/; s/$/ /' <<< "$2") \
        | grep -oE ' epoch=[0-9a-f]{16}' | cut -d= -f2 | sort || true
}

# The lines a gate logs on its way to settling a conditional write itself.
CS_WRITER_SETTLES='["Conditional write refused by meta",
 "Conditional write: shard distribution failed",
 "Conditional write outcome unknown; fencing its intent",
 "Conditional write outcome decided by its fence",
 "Conditional write left undecided for the reaper",
 "Conditional write commit unanswered; the intent stays for the reaper",
 "Conditional write abort unconfirmed; the intent stays for the reaper",
 "Displaced generation release failed; the intent stays for the reaper",
 "Settled intent not deleted; the reaper will",
 "A newer write overtook this one"]'

# cs_held_abort leaves held shards behind intents that only the reaper can
# settle. The leader's host holds no shard of these keys and is frozen once
# their intents are written; the writing gate's host is killed after both
# bodies are sent, while a read from the leader alone still shows them pending.
cs_held_abort() {
    local leader gate_host gate dir="$CS_DIR/held" writes="$CS_DIR/held-writes.txt"
    local kind key seed_etag pids=() p n deadline listing round_keys leader_pid
    local others=() replicas new_leader="" sent last_sent node dump epoch held_seen=0 status etag
    local settled_aborted=0 log_lines gate_log settles answered=0 epochs confirmed

    leader="$(cs_role_host leader)" || fail "conditional: no meta leader for the held abort phase"
    gate_host="$(parse_hosts "$CS_CONFIG" | awk -v h="$leader" '$1 != h && $3 != "" { print $1; exit }')"
    gate="$(gate_of "$CS_CONFIG" "$gate_host")"
    gate_log="$PREDA_DIR/$CS_CLUSTER/logs/host-$gate_host.log"
    leader_pid="$(cat "$PREDA_DIR/$CS_CLUSTER/pids/host-$leader.pid")"
    mapfile -t others < <(meta_nodes "$CS_CONFIG" | awk -v h="$leader" '$1 != h { print $2 }')
    replicas="$(IFS=,; echo "${others[*]}")"
    log "conditional: held abort phase freezes leader host $leader and kills host $gate_host, gate $gate"
    mkdir -p "$dir" "$CS_OUT/stores"
    : > "$writes"
    while read -r key; do echo "create $key" >> "$writes"; done < <(cs_keys_off_host held-create "$leader" 1)
    while read -r key; do echo "overwrite $key" >> "$writes"; done < <(cs_keys_off_host held-over "$leader" 1)
    [ "$(grep -c . "$writes")" -eq 2 ] || fail "conditional: too few keys place no shard on host $leader"
    round_keys="$(awk '{ print $2 }' "$writes")"

    while read -r kind key <&3; do
        [ "$kind" = overwrite ] || continue
        openssl rand -out "$dir/seed-$key" 131072
        cs_race "$dir/seed-$key.race" "$CS_PLAIN" "$key" "$gate" "$dir/seed-$key" 0 'If-None-Match: *'
        read -r status etag _ <<< "$(cs_answer "$dir/seed-$key.race")"
        cs_check "$([ "$status" = 200 ] && [ "$etag" = "$(cs_etag_of "$dir/seed-$key")" ] && echo true || echo false)" \
            "held abort phase: seed of $key answered ${status:-nothing} before the fault, want 200"
        echo "$key" > "$CS_DIR/held-seed.txt"
    done 3< "$writes"

    log_lines="$(wc -l < "$gate_log")"
    while read -r kind key <&3; do
        openssl rand -out "$dir/$key" 262144
        if [ "$kind" = create ]; then
            cs_race "$dir/$key.race" "$CS_PLAIN" "$key" "$gate" "$dir/$key" "$CS_PACE" 'If-None-Match: *' &
        else
            seed_etag="$(cs_etag_of "$dir/seed-$key")"
            cs_race "$dir/$key.race" "$CS_PLAIN" "$key" "$gate" "$dir/$key" "$CS_PACE" "If-Match: \"$seed_etag\"" &
        fi
        pids+=("$!")
    done 3< "$writes"

    # Every intent is written before its body moves, so the freeze waits for
    # both and still lands while the bodies are sending.
    n=0
    listing=""
    deadline=$(( $(date +%s) + CS_PACE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        listing="$(cs_listing || true)"
        n="$(cs_held_pending "$listing" "$round_keys" | grep -c . || true)"
        [ "$n" -ge 2 ] && break
        sleep 0.2
    done
    printf '%s\n' "$listing" > "$CS_OUT/intents-held-before-freeze.txt"
    [ "$n" -ge 2 ] || fail "conditional: held abort phase saw $n of 2 pending intents before the bodies ended"
    epochs="$(cs_held_pending "$listing" "$round_keys")"
    kill -STOP "$leader_pid"
    log "conditional: leader host $leader frozen with 2 pending intents"

    # A new leader at a higher term means the frozen one cannot commit a
    # publication it holds once it thaws.
    deadline=$(( $(date +%s) + 30 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        new_leader="$("$META_PROBE" -config "$CS_CONFIG" -ca "$CA_FILE" "${others[@]}" 2>/dev/null \
            | awk '/is_leader=true/ { sub(/^node=/, "", $1); print $1; exit }' || true)"
        [ -n "$new_leader" ] && break
        sleep 0.5
    done
    [ -n "$new_leader" ] || fail "conditional: no replica took over from frozen host $leader"
    log "conditional: meta node $new_leader leads while host $leader is frozen"

    deadline=$(( $(date +%s) + CS_PACE + 10 ))
    sent=0
    while [ "$(date +%s)" -lt "$deadline" ]; do
        sent="$(cat "$dir"/held-*.bin.race 2>/dev/null | grep -c '^sent ' || true)"
        [ "$sent" -ge 2 ] && break
        sleep 0.2
    done
    [ "$sent" -ge 2 ] || fail "conditional: held abort phase sent $sent of 2 bodies"
    last_sent="$(cat "$dir"/held-*.bin.race | awk '/^sent / { sub(/^sent_ms=/, "", $3); if ($3 > m) m = $3 } END { print m }')"
    while [ "$(date +%s%3N)" -lt $(( last_sent + 2000 )) ]; do sleep 0.1; done

    # Pending at the leader at the crash means no gate or reaper has settled
    # either write yet.
    listing="$("$TOMB_PROBE" -config "$CS_CONFIG" -ca "$CA_FILE" -timeout 5s -leader -replicas "$replicas" \
        2>>"$CS_DIR/probe-errors.txt" || true)"
    printf '%s\n' "$listing" > "$CS_OUT/intents-held-at-crash.txt"
    confirmed="$(cs_held_pending "$listing" "$round_keys")"
    NODE_MODE=conditional
    kill_host "$CS_CLUSTER" "$gate_host"
    for p in "${pids[@]}"; do wait "$p" || true; done
    cs_check "$([ -n "$confirmed" ] && [ "$confirmed" = "$epochs" ] && echo true || echo false)" \
        "held abort phase: the leader confirms $(grep -c . <<< "$confirmed" || true) of 2 intents pending at the crash"
    echo "$epochs" > "$CS_DIR/held-epochs.txt"

    while read -r kind key <&3; do
        read -r status _ <<< "$(cs_answer "$dir/$key.race")"
        [ "$status" = none ] || answered=$(( answered + 1 ))
    done 3< "$writes"
    settles="$(tail -n +"$(( log_lines + 1 ))" "$gate_log" \
        | jq -Rr --argjson m "$CS_WRITER_SETTLES" 'fromjson? | select(.msg as $x | $m | index($x)) | .msg' | grep -c . || true)"
    cs_check "$([ "$answered" -eq 0 ] && [ "$settles" -eq 0 ] && echo true || echo false)" \
        "held abort phase: the writing gate answered $answered write(s) and logged $settles settling line(s) before the kill, want 0 and 0"

    # The killed host owns a shard of each write, so a copy of its store shows
    # whether each one left a held shard before any reaper could run.
    node="$(cs_blob_nodes "$CS_CONFIG" | awk -v h="$gate_host" '$1 == h { print $2 }')"
    dump="$CS_OUT/stores/held-blob-node-$node.dump"
    rm -rf "$dir/db-copy"
    cp -a "$PREDA_DIR/$CS_CLUSTER/host-$gate_host/node-$node/db" "$dir/db-copy"
    "$BADGER_PROBE" -mode blob -replay "$dir/db-copy" > "$dump" 2>>"$CS_DIR/probe-errors.txt" \
        || fail "conditional: a copy of the blob store of node $node could not be dumped"
    rm -rf "$dir/db-copy"
    for epoch in $epochs; do
        if grep -qE "^prep .* epoch=$epoch .*held$" "$dump"; then held_seen=$(( held_seen + 1 )); fi
    done
    cs_check "$([ "$held_seen" -eq 2 ] && echo true || echo false)" \
        "held abort phase: blob node $node holds a held shard for $held_seen of 2 pending intents before the reaper ran"

    kill -CONT "$leader_pid"
    log "conditional: leader host $leader thawed"
    start_host "$CS_CLUSTER" "$gate_host"
    cs_wait_ready "after the held abort phase"
    cs_settle "the held abort phase"

    for epoch in $epochs; do
        if cat "$PREDA_DIR/$CS_CLUSTER"/logs/host-*.log | jq -Rr --arg e "$epoch" \
            'fromjson? | select(.msg == "Reaper settled intent" and .epoch == $e and .state == "aborted") | .msg' | grep -q .; then
            settled_aborted=$(( settled_aborted + 1 ))
        fi
    done
    cs_check "$([ "$settled_aborted" -eq 2 ] && echo true || echo false)" \
        "held abort phase: the reaper settled $settled_aborted of 2 intents as aborted"

    while read -r kind key <&3; do
        read -r status _ <<< "$(cs_answer "$dir/$key.race")"
        cp "$dir/$key.race" "$CS_OUT/held-$key.race"
        log "conditional: held abort phase $kind $key answered ${status:-nothing}"
        case "$kind" in
            create) cs_expect absent "$CS_PLAIN" "$key" - - - - ;;
            overwrite) cs_expect exact "$CS_PLAIN" "$key" "$dir/seed-$key" "$(cs_etag_of "$dir/seed-$key")" - - ;;
        esac
    done 3< "$writes"
}

# cs_held_store_check reads the stopped-store dumps for the held abort phase.
# A read can return the seed with one shard lost, so each owner position must
# still hold the seed generation, and no shard row may keep an aborted epoch.
cs_held_store_check() {
    local key hash epoch seed_epoch="" got dump shard node index found positions=0 rows=0 ok=true
    key="$(cat "$CS_DIR/held-seed.txt")"
    hash="$(printf '%s' "$CS_PLAIN/$key" | sha256sum | awk '{ print $1 }')"
    for dump in "$CS_OUT"/stores/meta-node-*.dump; do
        got="$(cs_record_epoch "$hash" "$dump")"
        [ -n "$seed_epoch" ] || seed_epoch="$got"
        [ "$got" = "$seed_epoch" ] || ok=false
    done
    [ -n "$seed_epoch" ] || ok=false
    found=0
    while read -r shard _ node _; do
        positions=$(( positions + 1 ))
        index="${shard#shard=}"
        node="${node#node=}"
        if grep -qE "^shard +key=${hash:0:16}\.\. index=$index +epoch=$seed_epoch " "$CS_OUT/stores/blob-node-$node.dump"; then
            found=$(( found + 1 ))
        else
            ok=false
        fi
    done < <("$SHARD_PROBE" -config "$CS_CONFIG" -bucket "$CS_PLAIN" -key "$key" | awk '$2 != "role=handoff"')
    cs_check "$([ "$ok" = true ] && [ "$positions" -gt 0 ] && [ "$found" -eq "$positions" ] && echo true || echo false)" \
        "held abort phase: the seed of $key keeps epoch ${seed_epoch:-none} on $found of $positions owner positions"

    while read -r epoch; do
        [ -n "$epoch" ] || continue
        rows=$(( rows + $(cat "$CS_OUT"/stores/blob-node-*.dump | grep -cE "^(shard|retain|prep|defer) .* epoch=$epoch " || true) ))
    done < "$CS_DIR/held-epochs.txt"
    cs_check "$([ "$rows" -eq 0 ] && echo true || echo false)" \
        "held abort phase: $rows shard row(s) remain at an aborted epoch, want 0"
}

# --- Phase: store check ---
cs_blob_nodes() {
    awk '
    function endnode() { if (sect == "node" && role == "blob" && nid != "") print hid, nid; role = ""; nid = "" }
    function num(s)    { sub(/^[^=]*=[[:space:]]*/, "", s); gsub(/[[:space:]]/, "", s); return s }
    function str(s)    { sub(/^[^=]*=[[:space:]]*"/, "", s); sub(/".*$/, "", s); return s }
    /^[[:space:]]*#/                  { next }
    /^[[:space:]]*\[\[host\]\]/       { endnode(); sect = "host"; next }
    /^[[:space:]]*\[\[host\.node\]\]/ { endnode(); sect = "node"; next }
    /^[[:space:]]*\[/                 { endnode(); sect = "other"; next }
    sect == "host" && /^[[:space:]]*id[[:space:]]*=/   { hid = num($0) }
    sect == "node" && /^[[:space:]]*id[[:space:]]*=/   { nid = num($0) }
    sect == "node" && /^[[:space:]]*role[[:space:]]*=/ { role = str($0) }
    END { endnode() }
    ' "$1"
}

# cs_record_epoch prints the epoch of the placement record of a full hash in
# one meta dump. Records of version 2 and later print as a hex preview.
cs_record_epoch() {
    awk -v k="objects/<$1>" '$1 == k {
        if (match($0, / epoch=[0-9a-f]+/)) { print substr($0, RSTART + 7, RLENGTH - 7); exit }
        p = $NF
        if (substr(p, 1, 2) == "00" && substr(p, 3, 2) ~ /^0[1-4]$/) { print substr(p, 23, 16); exit }
    }' "$2"
}

# cs_store_check reads every stopped store. It writes "host key" to $1 for
# each deferred handoff row that a record names, which a readback must waive.
cs_store_check() {
    local candidates="$1" host node dump rows=0 held deferred hashes="$CS_DIR/hashes.txt" line hash16 index epoch key
    local placed owner handoff full named meta_dump
    mkdir -p "$CS_OUT/stores"
    : > "$candidates"
    while read -r host node <&3; do
        dump="$CS_OUT/stores/meta-node-$node.dump"
        "$BADGER_PROBE" -mode meta "$PREDA_DIR/$CS_CLUSTER/host-$host/node-$node/badger" > "$dump" 2>>"$CS_DIR/probe-errors.txt" \
            || fail "conditional: the meta store of node $node could not be dumped"
        rows=$(( rows + $(grep -c '^intents/' "$dump" || true) ))
    done 3< <(meta_nodes "$CS_CONFIG")
    cs_check "$([ "$rows" -eq 0 ] && echo true || echo false)" \
        "the stopped meta stores hold $rows intent row(s), want 0"

    awk '{ print $3 }' "$CS_EXPECT" | sort -u | while read -r key; do
        printf '%s %s\n' "$(printf '%s' "$CS_PLAIN/$key" | sha256sum | awk '{ print $1 }')" "$key"
    done > "$hashes"

    while read -r host node <&3; do
        dump="$CS_OUT/stores/blob-node-$node.dump"
        "$BADGER_PROBE" -mode blob "$PREDA_DIR/$CS_CLUSTER/host-$host/node-$node/db" > "$dump" 2>>"$CS_DIR/probe-errors.txt" \
            || fail "conditional: the blob store of node $node could not be dumped"
        held="$(grep -c '^prep .* held$' "$dump" || true)"
        cs_check "$([ "$held" -eq 0 ] && echo true || echo false)" \
            "blob node $node holds $held held prepared row(s), want 0"
        deferred="$(grep '^defer ' "$dump" || true)"
        [ -n "$deferred" ] || continue
        while read -r line; do
            hash16="$(grep -oE 'key=[0-9a-f]{16}' <<< "$line" | cut -d= -f2 || true)"
            index="$(grep -oE ' index=[0-9]+' <<< "$line" | cut -d= -f2 || true)"
            epoch="$(grep -oE ' epoch=[0-9a-f]{16}' <<< "$line" | cut -d= -f2 || true)"
            full="$(awk -v h="$hash16" 'substr($1, 1, 16) == h { print $1; exit }' "$hashes")"
            key="$(awk -v h="$hash16" 'substr($1, 1, 16) == h { print $2; exit }' "$hashes")"
            if [ -z "$key" ]; then
                cs_check false "blob node $node holds a deferred row of no write of this run: $line"
                continue
            fi
            placed="$("$SHARD_PROBE" -config "$CS_CONFIG" -bucket "$CS_PLAIN" -key "$key")"
            owner="$(awk -v s="shard=$index" '$1 == s && $2 != "role=handoff" { sub(/^node=/, "", $3); print $3 }' <<< "$placed")"
            handoff="$(awk '$2 == "role=handoff" { sub(/^node=/, "", $3); print $3 }' <<< "$placed")"
            if [ "$node" = "$owner" ]; then
                cs_check false "blob node $node holds a deferred row of $key on the record's owner: $line"
                continue
            fi
            named=false
            for meta_dump in "$CS_OUT"/stores/meta-node-*.dump; do
                [ "$(cs_record_epoch "$full" "$meta_dump")" = "$epoch" ] && named=true
            done
            if [ "$node" = "$handoff" ] && [ "$named" = true ]; then
                log "conditional: blob node $node holds a deferred handoff row of $key at epoch $epoch that its record names; it is waived only if $key reads back with host $host stopped"
                echo "$host $key" >> "$candidates"
            else
                cs_check false "blob node $node holds a deferred handoff row of $key that no record names at epoch $epoch: $line"
            fi
        done <<< "$deferred"
    done 3< <(cs_blob_nodes "$CS_CONFIG")
}

# cs_waive reads each named write through a surviving gate while its holder's
# host is stopped, so the read uses owner positions alone.
cs_waive() {
    local candidates="$1" holder key gate rule bucket body_a etag_a body_b etag_b state waived=0 holders
    holders="$(awk '{ print $1 }' <<< "$candidates" | sort -u)"
    while read -r holder <&4; do
        cs_start_hosts "$holder"
        cs_wait_ready "with host $holder stopped" "$holder"
        gate="$(survivor_gate "$CS_CONFIG" "$holder")"
        while read -r key <&5; do
            read -r rule bucket _ body_a etag_a body_b etag_b \
                <<< "$(awk -v k="$key" -v b="$CS_PLAIN" '$2 == b && $3 == k' "$CS_EXPECT" | head -1)"
            state="$(cs_state "$gate" "$CS_PLAIN" "$key" "$body_a" "$etag_a" "$body_b" "$etag_b")"
            case "$state" in
                a|b)
                    waived=$(( waived + 1 ))
                    cs_check true "$key reads back with its body and ETag through $gate with handoff holder host $holder stopped, so its deferred handoff row is waived" ;;
                *)
                    cs_check false "$key reads $state through $gate with handoff holder host $holder stopped, so its deferred handoff row is not waived" ;;
            esac
        done 5< <(awk -v h="$holder" '$1 == h { print $2 }' <<< "$candidates" | sort -u)
        cs_stop_hosts
    done 4<<< "$holders"
    log "conditional: waived $waived deferred handoff row(s)"
}

run_conditional() {
    local started candidates
    started="$(date +%s)"
    NODE_MODE=conditional
    BADGER_PROBE="$WORK_DIR/badgerdump"
    go build -o "$BADGER_PROBE" "$REPO_DIR/scripts/bench/badgerdump"
    TOMB_PROBE="$WORK_DIR/tombstones"
    go build -o "$TOMB_PROBE" "$REPO_DIR/scripts/bench/tombstones"
    RACE_PROBE="$WORK_DIR/racedput"
    go build -o "$RACE_PROBE" "$REPO_DIR/scripts/bench/racedput"
    CAS_PROBE="$WORK_DIR/casloop"
    go build -o "$CAS_PROBE" "$REPO_DIR/scripts/bench/casloop"
    command -v jq >/dev/null || fail "conditional: jq is required"

    mkdir -p "$CS_DIR" "$CS_OUT"
    : > "$CS_EXPECT"
    render_conditional_profile
    log "conditional: starting $CS_CLUSTER"
    "$SCRIPTS_DIR/start.sh" -w "$CS_CLUSTER"
    cs_wait_ready "at start"
    mapfile -t CS_GATES < <(gate_endpoints "$CS_CONFIG" | sed 's#^#https://#')

    aws_s3 "${CS_GATES[0]}" s3 mb "s3://$CS_PLAIN" >/dev/null
    aws_s3 "${CS_GATES[0]}" s3 mb "s3://$CS_ENABLED" >/dev/null
    aws_s3 "${CS_GATES[0]}" s3api put-bucket-versioning --bucket "$CS_ENABLED" \
        --versioning-configuration Status=Enabled
    aws_s3 "${CS_GATES[0]}" s3 mb "s3://$CS_SUSPENDED" >/dev/null
    aws_s3 "${CS_GATES[0]}" s3api put-bucket-versioning --bucket "$CS_SUSPENDED" \
        --versioning-configuration Status=Enabled
    aws_s3 "${CS_GATES[0]}" s3api put-bucket-versioning --bucket "$CS_SUSPENDED" \
        --versioning-configuration Status=Suspended

    cs_create_race
    cs_cas
    cs_settle "the phases with no fault"

    cs_crash_round follower
    cs_crash_round leader
    cs_held_abort

    cs_save_logs running
    log "conditional: stopping every node for the store check"
    cs_stop_hosts
    candidates="$CS_DIR/waive.txt"
    cs_store_check "$candidates"
    cs_held_store_check
    if [ -s "$candidates" ]; then
        cs_waive "$(cat "$candidates")"
    fi

    cs_start_hosts
    cs_wait_ready "after the store check"
    cs_readback "after every node restarted" "${CS_GATES[@]}"

    cs_save_logs final
    stop_clusters
    cp "$CS_EXPECT" "$CS_OUT/expect.txt"
    if [ "$CS_FAILURES" -eq 0 ]; then
        log "conditional: passed $CS_CASES assertions in $(( $(date +%s) - started ))s"
    else
        log "conditional: FAILED $CS_FAILURES of $CS_CASES assertions in $(( $(date +%s) - started ))s"
    fi
}

if [ "$SCENARIO" = conditional ]; then
    run_conditional
    echo "Stress results: $RUN_DIR"
    [ "$CS_FAILURES" -eq 0 ] \
        || fail "conditional failed $CS_FAILURES of $CS_CASES assertions"
    exit 0
fi

# --- Scenario: large-object ---
#
# Every other scenario in this file writes 8 MiB or less. At RS(2,1) that is a
# 4 MiB shard: exactly one reedsolomon stream block, and inside every timeout
# the gate applies. So the whole suite can be green while the gate cannot serve
# an object larger than about a gigabyte, which is what happened.
#
# This scenario writes objects big enough to leave that regime, and records
# what they cost. The assertion that matters is not a throughput number but a
# flat memory curve: peak RSS at the largest size must not be materially above
# peak RSS at the smallest. A gate that streams has a working set set by its
# block size; a gate that buffers has one set by the object.

LARGE_CLUSTER="${CONFIG_NAME}-large"
LARGE_CONFIG="$PREDA_CONFIG_DIR/$LARGE_CLUSTER.toml"
LARGE_PID_DIR="$PREDA_DIR/$LARGE_CLUSTER/pids"
LARGE_BUCKET="stress-large"
LARGE_SIZES="${STRESS_LARGE_SIZES:-2GiB 4GiB}"
LARGE_FAILURES=0
LARGE_CASES=0
LARGE_SKIPPED=0
LARGE_RSS_SAMPLER=""

# Deterministic pseudorandom bytes at line rate, from a fixed key over zeros.
# The object is generated twice — once to digest, once to upload — rather than
# staged, because staging a copy of a 16 GiB object doubles the disk footprint
# to prove nothing the digest does not already prove.
LARGE_KEY="00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
LARGE_IV="000102030405060708090a0b0c0d0e0f"

gen_stream() {
    head -c "$1" /dev/zero | openssl enc -aes-256-ctr -K "$LARGE_KEY" -iv "$LARGE_IV" -nosalt 2>/dev/null
}

# parse_size turns 2GiB, 512MiB or a bare byte count into bytes. An
# unrecognised unit is fatal rather than defaulted: a scenario that silently
# ran at 2 bytes would pass every assertion in it.
parse_size() {
    local spec="$1" n unit
    n="${spec%%[!0-9]*}"
    unit="${spec#"$n"}"
    [ -n "$n" ] || fail "large-object: cannot parse size '$spec'"
    case "$unit" in
        ""|B) echo "$n" ;;
        KiB|K) echo $(( n * 1024 )) ;;
        MiB|M) echo $(( n * 1024 * 1024 )) ;;
        GiB|G) echo $(( n * 1024 * 1024 * 1024 )) ;;
        *) fail "large-object: unknown unit in '$spec'" ;;
    esac
}

# Peak RSS per node, sampled while the transfer runs. Sampling is the only way
# to see this: the peak is transient and gone by the time a transfer returns.
start_rss_sampler() {
    local out="$1"
    : > "$out"
    (
        while :; do
            local pidfile pid rss
            for pidfile in "$LARGE_PID_DIR"/*.pid; do
                [ -e "$pidfile" ] || continue
                pid="$(cat "$pidfile" 2>/dev/null || true)"
                [ -n "$pid" ] || continue
                rss="$(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' ' || true)"
                if [ -n "$rss" ]; then
                    printf '%s %s\n' "$(basename "$pidfile" .pid)" "$rss" >> "$out"
                fi
            done
            sleep 1
        done
    ) &
    LARGE_RSS_SAMPLER=$!
}

stop_rss_sampler() {
    if [ -n "$LARGE_RSS_SAMPLER" ] && kill -0 "$LARGE_RSS_SAMPLER" 2>/dev/null; then
        kill "$LARGE_RSS_SAMPLER" 2>/dev/null || true
        wait "$LARGE_RSS_SAMPLER" 2>/dev/null || true
    fi
    LARGE_RSS_SAMPLER=""
}

# The largest single node's peak, in MiB. The gate handling the request is one
# process, so the maximum across nodes is what says whether it held the object;
# a sum across nodes would blur that with the blob nodes' own buffers.
peak_rss_mib() {
    awk '{ if ($2 > peak[$1]) peak[$1] = $2 }
         END { m = 0; for (h in peak) if (peak[h] > m) m = peak[h]; printf "%d", m / 1024 }' "$1"
}

render_large_profile() {
    render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$LARGE_CONFIG" "$(( PORT_OFFSET + 300 ))"
    pin_availability "$LARGE_CONFIG" false false
    pin_repair_off "$LARGE_CONFIG"
    cat >> "$LARGE_CONFIG" <<EOF

[[bucket]]
name = "$LARGE_BUCKET"
region = "$REGION"
public = true
account_id = "123456789012"
EOF
    cp "$LARGE_CONFIG" "$RUN_DIR/$LARGE_CLUSTER.toml"
}

large_check() {
    local ok="$1" message="$2"
    LARGE_CASES=$(( LARGE_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "large-object: pass, $message"
    else
        log "large-object: FAIL $message"
        LARGE_FAILURES=$(( LARGE_FAILURES + 1 ))
    fi
}

# Anything at or below this goes through s3api put-object, which is a single
# PUT and exercises writeObject directly. Above it the object is streamed from
# stdin and the CLI makes it multipart, which reaches the same code through
# CompleteMultipartUpload with the assembled size. Both paths matter and they
# are not the same path.
LARGE_SINGLE_SHOT_MAX=$(( 4 * 1024 * 1024 * 1024 ))

run_large_object() {
    local results="$RUN_DIR/large-object.tsv"
    local gate spec bytes need avail key src digest got_digest
    local put_peak get_peak put_start put_secs get_secs reconstructed hedges status hdr

    render_large_profile

    gate="$(parse_hosts "$LARGE_CONFIG" | awk '!f && $3 != "" { print "https://" $2 ":" $3; f = 1 }')"
    [ -n "$gate" ] || fail "large-object: no gate in $LARGE_CLUSTER"

    printf 'size\tbytes\tpath\tput_s\tput_MiBps\tget_s\tget_MiBps\tput_peak_MiB\tget_peak_MiB\treconstructed\tverdict\n' > "$results"

    for spec in $LARGE_SIZES; do
        bytes="$(parse_size "$spec")"
        key="large-${spec}.bin"

        # Each size gets the cluster to itself on an empty data directory. The
        # shards of an earlier size are not returned by DeleteObject promptly
        # enough to fund the next one, and a cold store also makes the sizes
        # comparable to each other rather than to whatever ran before them.
        stop_clusters
        if [ -d "$PREDA_DIR/$LARGE_CLUSTER/logs" ]; then
            mkdir -p "$RUN_DIR/logs-large"
            cp -R "$PREDA_DIR/$LARGE_CLUSTER/logs/." "$RUN_DIR/logs-large/" 2>/dev/null || true
        fi
        rm -rf "${PREDA_DIR:?}/$LARGE_CLUSTER"
        log "large-object: starting $LARGE_CLUSTER for $spec"
        "$SCRIPTS_DIR/start.sh" -w "$LARGE_CLUSTER"

        # Shards are 1.5x the object at RS(2,1). The single-shot path needs a
        # source file on top of that, so 2.5x.
        #
        # The multipart path needs 3x, not 1.5x: CompleteMultipartUpload
        # assembles the object while the parts are still stored, and only
        # deletes them afterwards, so both exist at once. Assuming 1.5x here is
        # what filled the disk mid-run rather than skipping the size cleanly.
        if [ "$bytes" -le "$LARGE_SINGLE_SHOT_MAX" ]; then
            need=$(( bytes * 5 / 2 + 2 * 1024 * 1024 * 1024 ))
        else
            need=$(( bytes * 3 + 2 * 1024 * 1024 * 1024 ))
        fi
        avail="$(df -PB1 "$PREDA_DIR" | awk 'NR == 2 { print $4 }')"
        if [ "$avail" -lt "$need" ]; then
            log "large-object: SKIP $spec — needs $(( need / 1024 / 1024 / 1024 ))GiB free under $PREDA_DIR, has $(( avail / 1024 / 1024 / 1024 ))GiB"
            printf '%s\t%s\t-\t-\t-\t-\t-\t-\t-\t-\tskipped-no-disk\n' "$spec" "$bytes" >> "$results"
            LARGE_SKIPPED=$(( LARGE_SKIPPED + 1 ))
            continue
        fi

        digest="$(gen_stream "$bytes" | sha256sum | awk '{ print $1 }')"
        start_rss_sampler "$WORK_DIR/large-rss-put-$spec.txt"

        put_start="$(date +%s)"
        if [ "$bytes" -le "$LARGE_SINGLE_SHOT_MAX" ]; then
            src="$WORK_DIR/large-$spec.bin"
            gen_stream "$bytes" > "$src"
            status=ok
            aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 0 \
                s3api put-object --bucket "$LARGE_BUCKET" --key "$key" --body "$src" \
                >/dev/null 2>>"$RUN_DIR/large-puts.txt" || status=put-failed
            rm -f "$src"
        else
            status=ok
            gen_stream "$bytes" | aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 0 \
                s3 cp - "s3://$LARGE_BUCKET/$key" --expected-size "$bytes" --only-show-errors \
                2>>"$RUN_DIR/large-puts.txt" || status=put-failed
        fi
        put_secs=$(( $(date +%s) - put_start ))
        stop_rss_sampler
        put_peak="$(peak_rss_mib "$WORK_DIR/large-rss-put-$spec.txt")"

        if [ "$status" != ok ]; then
            large_check false "$spec PUT failed after ${put_secs}s (peak RSS ${put_peak}MiB) — see large-puts.txt"
            printf '%s\t%s\t%s\t%s\t-\t-\t-\t%s\t-\t-\tput-failed\n' \
                "$spec" "$bytes" "$([ "$bytes" -le "$LARGE_SINGLE_SHOT_MAX" ] && echo single || echo multipart)" \
                "$put_secs" "$put_peak" >> "$results"
            continue
        fi

        # Read back through the digest rather than to a file: a second copy on
        # disk doubles the footprint and proves nothing more.
        hdr="$WORK_DIR/large-headers-$spec.txt"
        local get_start http_status verdict
        start_rss_sampler "$WORK_DIR/large-rss-get-$spec.txt"
        get_start="$(date +%s)"
        got_digest="$(curl -sk --max-time 3600 -D "$hdr" "$gate/$LARGE_BUCKET/$key" | sha256sum | awk '{ print $1 }')" \
            || got_digest="get-failed"
        get_secs=$(( $(date +%s) - get_start ))

        stop_rss_sampler
        get_peak="$(peak_rss_mib "$WORK_DIR/large-rss-get-$spec.txt")"

        # The status is checked before anything else is read from the response.
        # An error body has no X-Spx-Degraded header, so a 500 would otherwise
        # report zero reconstructions and pass the check that exists to prove
        # the read was clean.
        http_status="$(awk 'NR == 1 { print $2; exit }' "$hdr")"
        if [ "$http_status" != 200 ]; then
            curl -sk -o "$RUN_DIR/large-get-error-$spec.xml" "$gate/$LARGE_BUCKET/$key" 2>/dev/null || true
            large_check false "$spec GET returned HTTP $http_status after ${get_secs}s (peak RSS ${get_peak}MiB) — body in large-get-error-$spec.xml"
            printf '%s\t%s\t%s\t%s\t%s\t%s\t-\t%s\t%s\t-\tget-http-%s\n' \
                "$spec" "$bytes" \
                "$([ "$bytes" -le "$LARGE_SINGLE_SHOT_MAX" ] && echo single || echo multipart)" \
                "$put_secs" "$(( bytes / 1024 / 1024 / (put_secs > 0 ? put_secs : 1) ))" \
                "$get_secs" "$put_peak" "$get_peak" "$http_status" >> "$results"
            continue
        fi

        reconstructed="$(awk 'tolower($1) == "x-spx-degraded:" { gsub(/\r/, "", $2); print $2; found = 1 }
                              END { if (!found) print 0 }' "$hdr")"

        # The header is written before the second stripe is read, so it reports
        # the first stripe alone and is a floor rather than a total. The gate's
        # own log is the authoritative count for everything after that.
        hedges="$(cat "$PREDA_DIR/$LARGE_CLUSTER/logs"/*.log 2>/dev/null \
            | grep -c 'Served degraded read\|Shard delivered below the throughput floor')" || hedges=0

        verdict=mismatch
        if [ "$got_digest" = "$digest" ]; then
            verdict=ok
            large_check true "$spec round-tripped byte for byte in ${put_secs}s up, ${get_secs}s down, peak RSS ${put_peak}MiB writing and ${get_peak}MiB reading"
        else
            large_check false "$spec read back as $got_digest, wrote $digest"
        fi
        large_check "$([ "$reconstructed" = 0 ] && echo true || echo false)" \
            "$spec read cost $reconstructed reconstructions on a healthy cluster"
        large_check "$([ "$hedges" = 0 ] && echo true || echo false)" \
            "$spec read fetched k shards and never fell back to parity ($hedges gate log entries say otherwise)"

        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
            "$spec" "$bytes" \
            "$([ "$bytes" -le "$LARGE_SINGLE_SHOT_MAX" ] && echo single || echo multipart)" \
            "$put_secs" "$(( bytes / 1024 / 1024 / (put_secs > 0 ? put_secs : 1) ))" \
            "$get_secs" "$(( bytes / 1024 / 1024 / (get_secs > 0 ? get_secs : 1) ))" \
            "$put_peak" "$get_peak" "$reconstructed" "$verdict" >> "$results"

        aws_s3 "$gate" s3 rm "s3://$LARGE_BUCKET/$key" --only-show-errors >/dev/null 2>&1 || true
    done

    # The property under test, stated as what streaming means rather than as a
    # growth rate: a streaming path holds a fixed working set, so its peak is
    # below the object at every size, while a buffered one is a multiple of it.
    #
    # This replaced a largest-against-smallest ratio with a 200% budget, which
    # a linear path passes whenever the two sizes are 2x apart -- the read path
    # scored 197% and passed while holding 5x the object. The growth figure is
    # still logged, because it is informative, but it is not the assertion.
    local col label peak size_mib completed
    completed="$(awk -F'\t' 'NR > 1 && $11 == "ok"' "$results" | wc -l)"
    if [ "$completed" -eq 0 ]; then
        log "large-object: NOTE no size round-tripped, so memory was not judged"
    else
        for col in 8 9; do
            if [ "$col" = 8 ]; then label="write"; else label="read"; fi
            while IFS="$(printf '\t')" read -r spec size_mib peak; do
                large_check "$([ "$peak" -lt "$size_mib" ] && echo true || echo false)" \
                    "$spec $label peak RSS ${peak}MiB is below the ${size_mib}MiB object, so the $label path streams"
            done < <(awk -F'\t' -v c="$col" 'NR > 1 && $11 == "ok" {
                         print $1 "\t" int($2 / 1048576) "\t" $c }' "$results")
        done
    fi

    # Appended without the header, prefixed with the run and the commit, so a
    # regression on this path is visible across runs rather than only inside one.
    awk -F'\t' -v run="$STAMP" -v sha="$SHA" 'NR > 1 { print run "\t" sha "\t" $0 }' "$results" \
        >> "$RESULTS_ROOT/large-object-history.tsv"
    log "large-object: results in $results"

    log "large-object: stopping $LARGE_CLUSTER"
    stop_clusters
    # Taken here rather than by the exit trap, which only knows about the
    # shared cluster: without this the evidence for a failure goes with the
    # work directory.
    if [ -d "$PREDA_DIR/$LARGE_CLUSTER/logs" ]; then
        mkdir -p "$RUN_DIR/logs-large"
        cp -R "$PREDA_DIR/$LARGE_CLUSTER/logs/." "$RUN_DIR/logs-large/" 2>/dev/null || true
    fi
    if [ "$LARGE_SKIPPED" -gt 0 ]; then
        log "large-object: $LARGE_SKIPPED size(s) skipped for want of disk — the run does not cover them"
    fi
    if [ "$LARGE_FAILURES" -eq 0 ]; then
        log "large-object: passed $LARGE_CASES assertions"
    else
        log "large-object: FAILED $LARGE_FAILURES of $LARGE_CASES assertions"
    fi
}

# --- Scenario: multipart-upload ---
#
# Multipart is the path large writes actually take: above 4 GiB there is no
# single-shot option, and the AWS CLI switches to it at 8 MiB by default. The
# fault it is here to measure is a working set bounded by how *many* parts are
# held rather than by how much, so the part size is the variable and the part
# count is held fixed.
#
# The parts are driven explicitly rather than through `aws s3 cp`, because the
# window that matters is completion alone. Folded into the upload it would be
# hidden by whichever of the two is larger, which is exactly how a 28x
# improvement in the write path first showed up as 17%.

MP_BUCKET="stress-multipart"
MP_PARTS="${STRESS_MULTIPART_PARTS:-64MiB 256MiB 1GiB}"
MP_PART_COUNT="${STRESS_MULTIPART_COUNT:-8}"
MP_FAILURES=0
MP_CASES=0
MP_SKIPPED=0

mp_check() {
    local ok="$1" message="$2"
    MP_CASES=$(( MP_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "multipart-upload: pass, $message"
    else
        log "multipart-upload: FAIL $message"
        MP_FAILURES=$(( MP_FAILURES + 1 ))
    fi
}

# Each part gets its own IV, so the parts differ from each other. Identical
# parts would let an assembly that dropped or reordered one still digest
# correctly, which is the bug most worth catching here.
gen_part() {
    head -c "$2" /dev/zero \
        | openssl enc -aes-256-ctr -K "$LARGE_KEY" -iv "$(printf '%032x' "$1")" -nosalt 2>/dev/null
}

run_multipart_upload() {
    local results="$RUN_DIR/multipart-upload.tsv"
    local gate spec part_bytes total need avail key digest got_digest
    local upload_id up_peak done_peak get_peak up_secs done_secs get_secs
    local reconstructed verdict two_parts i etag partfile hdr
    local up_start done_start get_start

    render_large_profile
    printf '\n[[bucket]]\nname = "%s"\nregion = "%s"\npublic = true\naccount_id = "123456789012"\n' \
        "$MP_BUCKET" "$REGION" >> "$LARGE_CONFIG"
    cp "$LARGE_CONFIG" "$RUN_DIR/$LARGE_CLUSTER.toml"

    gate="$(parse_hosts "$LARGE_CONFIG" | awk '!f && $3 != "" { print "https://" $2 ":" $3; f = 1 }')"
    [ -n "$gate" ] || fail "multipart-upload: no gate in $LARGE_CLUSTER"

    printf 'part\tparts\tbytes\tupload_s\tupload_MiBps\tcomplete_s\tget_s\tget_MiBps\tupload_peak_MiB\tcomplete_peak_MiB\tget_peak_MiB\treconstructed\tverdict\n' > "$results"

    for spec in $MP_PARTS; do
        part_bytes="$(parse_size "$spec")"
        total=$(( part_bytes * MP_PART_COUNT ))
        key="multipart-${spec}x${MP_PART_COUNT}.bin"

        # Parts and the assembled object coexist until cleanupMultipartUpload
        # runs, so completion transiently needs 3x the object in shards. One
        # staged part on top of that, plus headroom.
        need=$(( total * 3 + part_bytes + 2 * 1024 * 1024 * 1024 ))
        avail="$(df -PB1 "$PREDA_DIR" | awk 'NR == 2 { print $4 }')"
        if [ "$avail" -lt "$need" ]; then
            log "multipart-upload: SKIP ${spec}x${MP_PART_COUNT} — needs $(( need / 1024 / 1024 / 1024 ))GiB free under $PREDA_DIR, has $(( avail / 1024 / 1024 / 1024 ))GiB"
            printf '%s\t%s\t%s\t-\t-\t-\t-\t-\t-\t-\t-\t-\tskipped-no-disk\n' \
                "$spec" "$MP_PART_COUNT" "$total" >> "$results"
            MP_SKIPPED=$(( MP_SKIPPED + 1 ))
            continue
        fi

        # A cold store per part size, so the sizes are comparable to each other
        # rather than to whatever ran before them.
        "$SCRIPTS_DIR/stop.sh" -w "$LARGE_CLUSTER" >/dev/null 2>&1 || true
        rm -rf "${PREDA_DIR:?}/$LARGE_CLUSTER/data"
        log "multipart-upload: starting $LARGE_CLUSTER for ${spec}x${MP_PART_COUNT}"
        "$SCRIPTS_DIR/start.sh" -w "$LARGE_CLUSTER"

        digest="$(for i in $(seq 1 "$MP_PART_COUNT"); do gen_part "$i" "$part_bytes"; done | sha256sum | awk '{ print $1 }')"

        upload_id="$(aws_s3 "$gate" s3api create-multipart-upload \
            --bucket "$MP_BUCKET" --key "$key" --query UploadId --output text)" \
            || { mp_check false "${spec}x${MP_PART_COUNT} create-multipart-upload failed"; continue; }

        : > "$WORK_DIR/mp-parts-$spec.json.parts"
        partfile="$WORK_DIR/mp-part.bin"
        start_rss_sampler "$WORK_DIR/mp-rss-upload-$spec.txt"
        up_start=$(date +%s)
        for i in $(seq 1 "$MP_PART_COUNT"); do
            gen_part "$i" "$part_bytes" > "$partfile"
            etag="$(aws_s3 "$gate" s3api upload-part --bucket "$MP_BUCKET" --key "$key" \
                --upload-id "$upload_id" --part-number "$i" --body "$partfile" \
                --query ETag --output text)" || etag=""
            [ -n "$etag" ] || { mp_check false "${spec}x${MP_PART_COUNT} part $i failed to upload"; break; }
            printf '{"ETag":%s,"PartNumber":%d}\n' "$etag" "$i" >> "$WORK_DIR/mp-parts-$spec.json.parts"
        done
        up_secs=$(( $(date +%s) - up_start ))
        stop_rss_sampler
        rm -f "$partfile"
        up_peak="$(peak_rss_mib "$WORK_DIR/mp-rss-upload-$spec.txt")"

        if [ "$(wc -l < "$WORK_DIR/mp-parts-$spec.json.parts")" -ne "$MP_PART_COUNT" ]; then
            aws_s3 "$gate" s3api abort-multipart-upload --bucket "$MP_BUCKET" --key "$key" \
                --upload-id "$upload_id" >/dev/null 2>&1 || true
            continue
        fi
        printf '{"Parts":[%s]}' "$(paste -sd, "$WORK_DIR/mp-parts-$spec.json.parts")" \
            > "$WORK_DIR/mp-parts-$spec.json"

        # The window this scenario exists for. It needs an explicit read timeout:
        # completing 1GiBx8 measures ~58s on a hosted runner, which straddles the
        # CLI's 60s default and failed about two runs in three on that alone.
        start_rss_sampler "$WORK_DIR/mp-rss-complete-$spec.txt"
        done_start=$(date +%s)
        aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 600 \
            s3api complete-multipart-upload --bucket "$MP_BUCKET" --key "$key" \
            --upload-id "$upload_id" \
            --multipart-upload "file://$WORK_DIR/mp-parts-$spec.json" >/dev/null \
            || mp_check false "${spec}x${MP_PART_COUNT} complete-multipart-upload failed"
        done_secs=$(( $(date +%s) - done_start ))
        stop_rss_sampler
        done_peak="$(peak_rss_mib "$WORK_DIR/mp-rss-complete-$spec.txt")"

        hdr="$WORK_DIR/mp-get-$spec.hdr"
        start_rss_sampler "$WORK_DIR/mp-rss-get-$spec.txt"
        get_start=$(date +%s)
        got_digest="$(curl -sk --max-time 3600 -D "$hdr" "$gate/$MP_BUCKET/$key" | sha256sum | awk '{ print $1 }')" \
            || got_digest="get-failed"
        get_secs=$(( $(date +%s) - get_start ))
        stop_rss_sampler
        get_peak="$(peak_rss_mib "$WORK_DIR/mp-rss-get-$spec.txt")"

        reconstructed="$(awk 'tolower($1) == "x-spx-degraded:" { gsub(/\r/, "", $2); print $2; found = 1 }
                              END { if (!found) print 0 }' "$hdr")"

        verdict=mismatch
        if [ "$got_digest" = "$digest" ]; then
            verdict=ok
            mp_check true "${spec}x${MP_PART_COUNT} ($(( total / 1024 / 1024 ))MiB) round-tripped byte for byte: ${up_secs}s up, ${done_secs}s to complete, ${get_secs}s down"
        else
            mp_check false "${spec}x${MP_PART_COUNT} read back as $got_digest, wrote $digest"
        fi

        # The property, stated in bytes rather than in parts: assembling an
        # object must cost a working set set by the block size, not by the part
        # size the client happened to choose. Measured as growth over the upload
        # phase, because total RSS carries a process floor that no part size
        # explains -- and because Go hands the heap back to the OS lazily, so a
        # buffering completion stays resident and an absolute bound would read
        # the floor rather than the object. Two parts' worth is a generous
        # ceiling that buffering a whole object still fails at every size.
        two_parts=$(( part_bytes * 2 / 1024 / 1024 ))
        mp_check "$([ $(( done_peak - up_peak )) -lt "$two_parts" ] && echo true || echo false)" \
            "${spec}x${MP_PART_COUNT} completion grew RSS by $(( done_peak - up_peak ))MiB (${up_peak}->${done_peak}), under two parts (${two_parts}MiB), so completion streams"
        mp_check "$([ "$reconstructed" = 0 ] && echo true || echo false)" \
            "${spec}x${MP_PART_COUNT} read cost $reconstructed reconstructions on a healthy cluster"

        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
            "$spec" "$MP_PART_COUNT" "$total" \
            "$up_secs" "$(( total / 1024 / 1024 / (up_secs > 0 ? up_secs : 1) ))" \
            "$done_secs" \
            "$get_secs" "$(( total / 1024 / 1024 / (get_secs > 0 ? get_secs : 1) ))" \
            "$up_peak" "$done_peak" "$get_peak" "$reconstructed" "$verdict" >> "$results"

        aws_s3 "$gate" s3 rm "s3://$MP_BUCKET/$key" --only-show-errors >/dev/null 2>&1 || true
    done

    log "multipart-upload: results in $results"
    log "multipart-upload: stopping $LARGE_CLUSTER"
    "$SCRIPTS_DIR/stop.sh" -w "$LARGE_CLUSTER" >/dev/null 2>&1 || true
    if [ -d "$PREDA_DIR/$LARGE_CLUSTER/logs" ]; then
        mkdir -p "$RUN_DIR/logs-multipart"
        cp -R "$PREDA_DIR/$LARGE_CLUSTER/logs/." "$RUN_DIR/logs-multipart/" 2>/dev/null || true
    fi
    if [ "$MP_SKIPPED" -gt 0 ]; then
        log "multipart-upload: $MP_SKIPPED part size(s) skipped for want of disk — the run does not cover them"
    fi
    if [ "$MP_FAILURES" -eq 0 ]; then
        log "multipart-upload: passed $MP_CASES assertions"
    else
        log "multipart-upload: FAILED $MP_FAILURES of $MP_CASES assertions"
    fi
}

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = multipart-upload ]; then
    run_multipart_upload

    if [ "$SCENARIO" = multipart-upload ]; then
        echo "Stress results: $RUN_DIR"
        [ "$MP_FAILURES" -eq 0 ] \
            || fail "multipart-upload failed $MP_FAILURES of $MP_CASES assertions"
        exit 0
    fi
fi

# --- Scenario: last-modified ---
#
# The user-visible claim: every surface that dates an object reports when that
# object was written, and they all report the same thing. HEAD and GET dated
# every object 0001-01-01 and ListObjectsV2 answered the time of the listing,
# so a client that listed a bucket and then headed a key got two answers
# decades apart and an incremental sync saw every object change on every pass.
#
# The date is the write epoch in the placement record, so this is asserted end
# to end rather than in a handler test: it has to survive being encoded into
# the record, committed through raft, and decoded again by a different gate
# from the one that wrote it. Reads are therefore taken from a second gate.

LM_CLUSTER="${CONFIG_NAME}-lastmod"
LM_CONFIG="$PREDA_CONFIG_DIR/$LM_CLUSTER.toml"
LM_BUCKET="stress-lastmod"
LM_FAILURES=0
LM_CASES=0
PARTIAL_FAILURES=0
PARTIAL_CASES=0

# --- Scenario: object-sizes ---
#
# Every other scenario here writes megabytes. The sizes a control plane actually
# stores are much smaller — a placement record, a volume state document, a piece
# of user data — and nothing was reading one back across nodes.
#
# What that missed: the gate judged every shard read against an 8 MiB/s
# throughput floor with no minimum size, and for an object that arrives in one
# read the window it divides by is the round trip. 195 warnings across two e2e
# cells were all on objects of 297-489 bytes, all naming one node, and were read
# as a blob node degrading.
#
# So this is a ladder rather than a size: small enough to be latency-bound, wide
# enough that a padding or rounding error at a shard boundary has somewhere to
# show, and written under many keys because placement follows the object hash.
# One key exercises one placement; sixteen exercise the ring.

SIZES_CLUSTER="${CONFIG_NAME}-sizes"
SIZES_CONFIG="$PREDA_CONFIG_DIR/$SIZES_CLUSTER.toml"
SIZES_BUCKET="stress-sizes"
SIZES_LADDER="${STRESS_SIZES:-4 8 96 297 489 512 1024 2048 4096 8192 16384 32768 65536 131072}"
SIZES_KEYS="${STRESS_SIZE_KEYS:-16}"
SIZES_FAILURES=0
SIZES_CASES=0

# The warning this scenario exists to keep out of the logs. Matched as a fixed
# string against every node log, since a gate names its own node in the line.
SIZES_FLOOR_WARNING="Shard delivered below the throughput floor"

sizes_check() {
    local ok="$1" message="$2"
    SIZES_CASES=$(( SIZES_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "object-sizes: pass, $message"
    else
        log "object-sizes: FAIL $message"
        SIZES_FAILURES=$(( SIZES_FAILURES + 1 ))
    fi
}

render_sizes_profile() {
    render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$SIZES_CONFIG" "$(( PORT_OFFSET + 800 ))"
    pin_availability "$SIZES_CONFIG" false false
    pin_repair_off "$SIZES_CONFIG"
    cat >> "$SIZES_CONFIG" <<EOF

[[bucket]]
name = "$SIZES_BUCKET"
region = "$REGION"
public = true
account_id = "123456789012"
EOF
    cp "$SIZES_CONFIG" "$RUN_DIR/$SIZES_CLUSTER.toml"
}

run_object_sizes() {
    local results="$RUN_DIR/object-sizes.tsv"
    local gate read_gate size i key src dst bad short floor_lines log_file
    local content_length

    render_sizes_profile
    log "object-sizes: starting $SIZES_CLUSTER"
    "$SCRIPTS_DIR/start.sh" -w "$SIZES_CLUSTER"

    gate="$(parse_hosts "$SIZES_CONFIG" | awk '!f && $3 != "" { print "https://" $2 ":" $3; f = 1 }')"
    [ -n "$gate" ] || fail "object-sizes: no gate in $SIZES_CLUSTER"
    read_gate="$(survivor_gate "$SIZES_CONFIG" "$(parse_hosts "$SIZES_CONFIG" | awk 'NR == 1 { print $1 }')")"
    [ -n "$read_gate" ] \
        || fail "object-sizes: $SIZES_CLUSTER has only one gate, so a read cannot come from another"
    log "object-sizes: writing through $gate, reading back through $read_gate, $SIZES_KEYS keys per size"

    printf 'size\tkeys\tmismatched\twrong_length\tverdict\n' > "$results"

    src="$WORK_DIR/sizes-src.bin"
    dst="$WORK_DIR/sizes-got.bin"

    for size in $SIZES_LADDER; do
        bad=0
        short=0
        for (( i = 0; i < SIZES_KEYS; i++ )); do
            key="$(printf 'prefix-%02d/object-%d.bin' "$i" "$size")"
            openssl rand -out "$src" "$size"

            if ! aws_s3 "$gate" s3api put-object --bucket "$SIZES_BUCKET" --key "$key" \
                --body "$src" >/dev/null 2>>"$RUN_DIR/object-sizes-errors.txt"; then
                bad=$(( bad + 1 ))
                continue
            fi

            # The read deliberately goes to a host that did not accept the
            # write, so the shards cross the wire from nodes that have them
            # only because the encode put them there.
            #
            # ContentLength comes off the GET rather than a third call: padding
            # squares the last stripe, so an object that compares equal can
            # still be served with the padded length, and this is the length
            # the client was actually given.
            content_length="$(aws_s3 "$read_gate" s3api get-object --bucket "$SIZES_BUCKET" \
                --key "$key" --query ContentLength --output text \
                "$dst" 2>>"$RUN_DIR/object-sizes-errors.txt")" || content_length=""
            if [ -z "$content_length" ]; then
                bad=$(( bad + 1 ))
                continue
            fi
            cmp -s "$src" "$dst" || bad=$(( bad + 1 ))
            [ "$content_length" = "$size" ] || short=$(( short + 1 ))
        done

        # HEAD is a different handler from GET and answers from the placement
        # record rather than the stream, so one key per size is headed too.
        key="$(printf 'prefix-00/object-%d.bin' "$size")"
        content_length="$(aws_s3 "$read_gate" s3api head-object --bucket "$SIZES_BUCKET" \
            --key "$key" --query ContentLength --output text 2>>"$RUN_DIR/object-sizes-errors.txt")"
        sizes_check "$([ "$content_length" = "$size" ] && echo true || echo false)" \
            "HEAD answers $size bytes for $key (got ${content_length:-nothing})"

        if [ "$bad" -eq 0 ] && [ "$short" -eq 0 ]; then
            printf '%s\t%s\t0\t0\tok\n' "$size" "$SIZES_KEYS" >> "$results"
        else
            printf '%s\t%s\t%s\t%s\tfailed\n' "$size" "$SIZES_KEYS" "$bad" "$short" >> "$results"
        fi
        sizes_check "$([ "$bad" -eq 0 ] && echo true || echo false)" \
            "all $SIZES_KEYS keys at $size bytes round-tripped through a second gate ($bad mismatched)"
        sizes_check "$([ "$short" -eq 0 ] && echo true || echo false)" \
            "every GET at $size bytes was served that length ($short wrong)"
    done
    rm -f "$src" "$dst"

    # The cluster is fresh and this scenario is its only workload, so any
    # occurrence of the floor warning belongs to the ladder above — and every
    # size in it is far too small for a throughput to have been measured.
    floor_lines=0
    for log_file in "$PREDA_DIR/$SIZES_CLUSTER/logs"/*; do
        [ -f "$log_file" ] || continue
        floor_lines=$(( floor_lines + $(grep -cF "$SIZES_FLOOR_WARNING" "$log_file" || true) ))
    done
    printf 'floor_warnings\t%s\n' "$floor_lines" >> "$results"
    sizes_check "$([ "$floor_lines" -eq 0 ] && echo true || echo false)" \
        "no node reported a shard below the throughput floor for a sub-128KiB object ($floor_lines lines)"

    log "object-sizes: stopping $SIZES_CLUSTER"
    "$SCRIPTS_DIR/stop.sh" -w "$SIZES_CLUSTER" >/dev/null 2>&1 || true
    mkdir -p "$RUN_DIR/logs-sizes"
    cp -R "$PREDA_DIR/$SIZES_CLUSTER/logs/." "$RUN_DIR/logs-sizes/" 2>/dev/null || true
    if [ "$SIZES_FAILURES" -eq 0 ]; then
        log "object-sizes: passed $SIZES_CASES assertions"
    else
        log "object-sizes: FAILED $SIZES_FAILURES of $SIZES_CASES assertions"
    fi
}

lm_check() {
    local ok="$1" message="$2"
    LM_CASES=$(( LM_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "last-modified: pass, $message"
    else
        log "last-modified: FAIL $message"
        LM_FAILURES=$(( LM_FAILURES + 1 ))
    fi
}

render_lastmod_profile() {
    render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$LM_CONFIG" "$(( PORT_OFFSET + 700 ))"
    pin_availability "$LM_CONFIG" false false
    pin_repair_off "$LM_CONFIG"
    cat >> "$LM_CONFIG" <<EOF

[[bucket]]
name = "$LM_BUCKET"
region = "$REGION"
public = true
account_id = "123456789012"
EOF
    cp "$LM_CONFIG" "$RUN_DIR/$LM_CLUSTER.toml"
}

# epoch_of parses either date form S3 serves — RFC 1123 in a header, ISO 8601
# in a listing — into seconds. An unparseable or absent date prints nothing,
# which every caller below treats as a failure rather than as zero.
epoch_of() {
    [ -n "$1" ] || return 0
    date -u -d "$1" +%s 2>/dev/null || true
}

# The header is read off the wire rather than from the CLI's parse of it: what
# was wrong before was a Last-Modified that was present and false, and a client
# reads exactly these bytes.
lm_header() {
    local method="$1" gate="$2" key="$3" args=(-sk --max-time 120)
    case "$method" in
        HEAD) args+=(-I) ;;
        *) args+=(-o /dev/null -D -) ;;
    esac
    curl "${args[@]}" "$gate/$LM_BUCKET/$key" \
        | awk '!f && tolower($1) == "last-modified:" { sub(/^[^:]*: */, ""); gsub(/\r/, ""); print; f = 1 }'
}

# within reports whether an epoch falls in the window the write was issued in,
# with a second of slack at each end for the clocks the two sides read.
within() {
    local got="$1" from="$2" to="$3"
    [ -n "$got" ] && [ "$got" -ge $(( from - 1 )) ] && [ "$got" -le $(( to + 1 )) ]
}

run_last_modified() {
    local src="$WORK_DIR/lastmod-src.bin" partfile="$WORK_DIR/lastmod-part.bin"
    local gate read_gate key before after
    local head_raw get_raw list_raw head_epoch get_epoch list_epoch
    local first_epoch second_epoch upload_id etag i
    local part_raw part_epoch object_epoch complete_before

    render_lastmod_profile
    log "last-modified: starting $LM_CLUSTER"
    "$SCRIPTS_DIR/start.sh" -w "$LM_CLUSTER"

    gate="$(parse_hosts "$LM_CONFIG" | awk '!f && $3 != "" { print "https://" $2 ":" $3; f = 1 }')"
    [ -n "$gate" ] || fail "last-modified: no gate in $LM_CLUSTER"
    read_gate="$(survivor_gate "$LM_CONFIG" "$(parse_hosts "$LM_CONFIG" | awk 'NR == 1 { print $1 }')")"
    [ -n "$read_gate" ] || fail "last-modified: $LM_CLUSTER has only one gate, so a read cannot come from another"
    log "last-modified: writing through $gate, reading through $read_gate"

    # --- A whole-object write ---

    key="lastmod-object.bin"
    openssl rand -out "$src" 1048576
    before="$(date -u +%s)"
    aws_s3 "$gate" s3api put-object --bucket "$LM_BUCKET" --key "$key" --body "$src" >/dev/null \
        || fail "last-modified: the object could not be written"
    after="$(date -u +%s)"

    head_raw="$(lm_header HEAD "$read_gate" "$key")"
    head_epoch="$(epoch_of "$head_raw")"
    lm_check "$(within "$head_epoch" "$before" "$after" && echo true || echo false)" \
        "HEAD reports the write time: ${head_raw:-<no Last-Modified header>}"

    get_raw="$(lm_header GET "$read_gate" "$key")"
    get_epoch="$(epoch_of "$get_raw")"
    lm_check "$([ -n "$get_epoch" ] && [ "$get_epoch" = "$head_epoch" ] && echo true || echo false)" \
        "GET and HEAD report the same time: ${get_raw:-<no Last-Modified header>}"

    list_raw="$(aws_s3 "$read_gate" s3api list-objects-v2 --bucket "$LM_BUCKET" \
        --query "Contents[?Key=='$key'].LastModified" --output text)"
    list_epoch="$(epoch_of "$list_raw")"
    lm_check "$([ -n "$list_epoch" ] && [ "$list_epoch" = "$head_epoch" ] && echo true || echo false)" \
        "ListObjectsV2 agrees with HEAD rather than answering the time of the listing: ${list_raw:-<none>}"

    # The two dates the broken surfaces served. Asserted by name because both
    # parse as a time and neither is one an object can have been written at.
    lm_check "$([ "${head_epoch:-0}" -gt 1600000000 ] && echo true || echo false)" \
        "the reported time is a real write time, not the zero date or the Unix epoch"

    # --- An overwrite ---
    #
    # A listing that answered time.Now() passed the window check above and
    # still told a sync every object had changed. What separates the two is
    # that the object's time moves when the object does and not otherwise.

    first_epoch="$head_epoch"
    sleep 2
    before="$(date -u +%s)"
    aws_s3 "$gate" s3api put-object --bucket "$LM_BUCKET" --key "$key" --body "$src" >/dev/null \
        || fail "last-modified: the object could not be overwritten"
    after="$(date -u +%s)"

    second_epoch="$(epoch_of "$(lm_header HEAD "$read_gate" "$key")")"
    lm_check "$([ -n "$second_epoch" ] && [ -n "$first_epoch" ] && [ "$second_epoch" -gt "$first_epoch" ] \
        && echo true || echo false)" \
        "an overwrite advances the reported time ($first_epoch to ${second_epoch:-unknown})"
    lm_check "$(within "$second_epoch" "$before" "$after" && echo true || echo false)" \
        "the overwrite reports its own write time"

    sleep 2
    lm_check "$([ "$(epoch_of "$(lm_header HEAD "$read_gate" "$key")")" = "$second_epoch" ] \
        && echo true || echo false)" \
        "reading again does not move the time"

    # --- A multipart upload ---
    #
    # ListParts is the one surface that always served a real time, so it is
    # asserted as a regression: parts are dated from their own epoch now, and
    # the assembled object is dated from its completion rather than from the
    # first part, which is the S3 semantic.

    key="lastmod-multipart.bin"
    upload_id="$(aws_s3 "$gate" s3api create-multipart-upload \
        --bucket "$LM_BUCKET" --key "$key" --query UploadId --output text)" \
        || fail "last-modified: create-multipart-upload failed"

    head -c $(( 5 * 1024 * 1024 )) /dev/urandom > "$partfile"
    : > "$WORK_DIR/lastmod-parts.txt"
    before="$(date -u +%s)"
    for i in 1 2; do
        etag="$(aws_s3 "$gate" s3api upload-part --bucket "$LM_BUCKET" --key "$key" \
            --upload-id "$upload_id" --part-number "$i" --body "$partfile" \
            --query ETag --output text)" || etag=""
        [ -n "$etag" ] || fail "last-modified: part $i failed to upload"
        printf '{"ETag":%s,"PartNumber":%d}\n' "$etag" "$i" >> "$WORK_DIR/lastmod-parts.txt"
    done
    after="$(date -u +%s)"

    part_raw="$(aws_s3 "$read_gate" s3api list-parts --bucket "$LM_BUCKET" --key "$key" \
        --upload-id "$upload_id" --query 'Parts[0].LastModified' --output text)"
    part_epoch="$(epoch_of "$part_raw")"
    lm_check "$(within "$part_epoch" "$before" "$after" && echo true || echo false)" \
        "ListParts reports when the part was uploaded: ${part_raw:-<none>}"

    # Held open on purpose: a completion dated from its first part rather than
    # from itself lands before this sleep ends and fails the check below.
    sleep 3
    printf '{"Parts":[%s]}' "$(paste -sd, "$WORK_DIR/lastmod-parts.txt")" \
        > "$WORK_DIR/lastmod-parts.json"
    complete_before="$(date -u +%s)"
    aws_s3 "$gate" s3api complete-multipart-upload --bucket "$LM_BUCKET" --key "$key" \
        --upload-id "$upload_id" \
        --multipart-upload "file://$WORK_DIR/lastmod-parts.json" >/dev/null \
        || fail "last-modified: complete-multipart-upload failed"

    object_epoch="$(epoch_of "$(lm_header HEAD "$read_gate" "$key")")"
    lm_check "$(within "$object_epoch" "$complete_before" "$(date -u +%s)" && echo true || echo false)" \
        "a completed multipart object is dated from its completion, not from its first part"

    list_epoch="$(epoch_of "$(aws_s3 "$read_gate" s3api list-objects-v2 --bucket "$LM_BUCKET" \
        --query "Contents[?Key=='$key'].LastModified" --output text)")"
    lm_check "$([ -n "$list_epoch" ] && [ "$list_epoch" = "$object_epoch" ] && echo true || echo false)" \
        "ListObjectsV2 and HEAD agree on the multipart object too"

    rm -f "$src" "$partfile"
    log "last-modified: stopping $LM_CLUSTER"
    "$SCRIPTS_DIR/stop.sh" -w "$LM_CLUSTER" >/dev/null 2>&1 || true
    mkdir -p "$RUN_DIR/logs-lastmod"
    cp -R "$PREDA_DIR/$LM_CLUSTER/logs/." "$RUN_DIR/logs-lastmod/" 2>/dev/null || true
    if [ "$LM_FAILURES" -eq 0 ]; then
        log "last-modified: passed $LM_CASES assertions"
    else
        log "last-modified: FAILED $LM_FAILURES of $LM_CASES assertions"
    fi
}

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = last-modified ]; then
    run_last_modified

    if [ "$SCENARIO" = last-modified ]; then
        echo "Stress results: $RUN_DIR"
        [ "$LM_FAILURES" -eq 0 ] \
            || fail "last-modified failed $LM_FAILURES of $LM_CASES assertions"
        exit 0
    fi
fi

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = large-object ]; then
    run_large_object

    if [ "$SCENARIO" = large-object ]; then
        echo "Stress results: $RUN_DIR"
        [ "$LARGE_FAILURES" -eq 0 ] \
            || fail "large-object failed $LARGE_FAILURES of $LARGE_CASES assertions"
        exit 0
    fi
fi

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = object-sizes ]; then
    run_object_sizes

    if [ "$SCENARIO" = object-sizes ]; then
        echo "Stress results: $RUN_DIR"
        [ "$SIZES_FAILURES" -eq 0 ] \
            || fail "object-sizes failed $SIZES_FAILURES of $SIZES_CASES assertions"
        exit 0
    fi
fi

# --- Scenario: acked-readback ---
#
# The user-visible claim: a write that answered success reads back, straight
# away and later, while one host of the stripe freezes for 50s, the shape of
# an NVMe completion stall that outlasts the kernel's 30s timeout. Eight
# writers put fresh keys throughout and read each success straight back, as
# viperblock does with a chunk. The freeze outlasts the 45s commit bound, so
# writes the frozen host holds give up on it and commit short a shard; a
# shorter freeze heals before any write path notices.
#
# This is a soak, not the reproduction. The incident needs a commit cut off on
# a write whose stripe is already short, which one frozen host cannot produce
# on its own. The deterministic reproduction is the gate suite on real
# blob stores (internal/gate/handlers/acked_readback_test.go). What this run
# holds is the invariant under a process-level fault: every success reads back.
#
# Only one host is ever stopped, so the four-replica meta group keeps quorum.
# It runs its own cluster under the production settings: degraded writes and
# hinted handoff on, repair off so nothing heals a defect before it is read.
# A failed write is not asserted on either way. The fault has to be shown to
# have been met: an acknowledgement whose response came back inside a freeze,
# and a short-stripe write logged between that freeze and its thaw. A run without both proves nothing and is inconclusive.

ACKED_CLUSTER="${CONFIG_NAME}-acked"
ACKED_CONFIG="$PREDA_CONFIG_DIR/$ACKED_CLUSTER.toml"
ACKED_PID_DIR="$PREDA_DIR/$ACKED_CLUSTER/pids"
ACKED_BUCKET="stress-acked"
ACKED_CYCLES="${STRESS_ACK_CYCLES:-3}"
ACKED_WRITERS="${STRESS_ACK_WRITERS:-8}"
ACKED_FREEZE="${STRESS_ACK_FREEZE:-50}"
ACKED_FAILURES=0
ACKED_CASES=0

render_acked_profile() {
    render_profile "$CONFIG_DIR/$CONFIG_NAME.toml" "$ACKED_CONFIG" "$(( PORT_OFFSET + 900 ))"
    pin_availability "$ACKED_CONFIG" true true
    pin_repair_off "$ACKED_CONFIG"
    cat >> "$ACKED_CONFIG" <<PROFILE

[[bucket]]
name = "$ACKED_BUCKET"
region = "$REGION"
account_id = "123456789012"
PROFILE
    grep -q '^degraded_writes = true$' "$ACKED_CONFIG" \
        || fail "acked-readback: degraded_writes was not written into $ACKED_CONFIG"
    cp "$ACKED_CONFIG" "$RUN_DIR/$ACKED_CLUSTER.toml"
}

acked_check() {
    local ok="$1" message="$2"
    ACKED_CASES=$(( ACKED_CASES + 1 ))
    if [ "$ok" = true ]; then
        log "acked-readback: pass, $message"
    else
        log "acked-readback: FAIL $message"
        ACKED_FAILURES=$(( ACKED_FAILURES + 1 ))
    fi
}

# acked_writer PUTs fresh keys through its gate until the stop file appears,
# and reads each success straight back. Each line it records is
# "returned_ms key put_rc readback body", stamped when the PUT answered.
acked_writer() {
    local id="$1" gate="$2" out="$3" stop="$4"
    local body="$WORK_DIR/acked-body-$id.bin" got="$WORK_DIR/acked-got-$id.bin"
    local n=0 key rc seen returned
    openssl rand -out "$body" 1048576
    while [ ! -e "$stop" ]; do
        n=$(( n + 1 ))
        key="$(printf 'w%02d-%06d.bin' "$id" "$n")"
        rc=0
        aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 60 \
            s3api put-object --bucket "$ACKED_BUCKET" --key "$key" --body "$body" \
            >/dev/null 2>&1 || rc=$?
        returned="$(date +%s%3N)"
        seen=-
        if [ "$rc" -eq 0 ]; then
            seen=bad
            if aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 60 \
                s3 cp "s3://$ACKED_BUCKET/$key" "$got" --only-show-errors >/dev/null 2>&1 \
                && cmp -s "$body" "$got"; then
                seen=ok
            fi
        fi
        echo "$returned $key $rc $seen $body" >> "$out"
    done
}

# acked_log_lines prints, per host, how many lines its log holds now, so the
# lines a freeze wrote can be read back by offset without parsing timestamps.
acked_log_lines() {
    local f
    for f in "$PREDA_DIR/$ACKED_CLUSTER"/logs/host-*.log; do
        echo "$f $(wc -l < "$f")"
    done
}

# acked_faults_between counts the short-stripe events logged between two
# acked_log_lines snapshots: a shard write that failed, leaving its position
# empty. A handoff is not one, since it keeps the stripe at full width. A log
# that gained no lines is skipped, so the range never reads past the snapshot.
acked_faults_between() {
    local before="$1" after="$2" f a b total=0 n
    while read -r f b; do
        a="$(awk -v f="$f" '$1 == f { print $2 }' "$before")"
        a="${a:-0}"
        [ "$b" -gt "$a" ] || continue
        n="$(sed -n "$(( a + 1 )),${b}p" "$f" \
            | grep -c 'Shard write failed; the stripe is short one holder' || true)"
        total=$(( total + n ))
    done < "$after"
    echo "$total"
}

run_acked_readback() {
    local hosts frozen gate1 gate2 fpid stop records windows
    local cycle w t0 t1 faults=0 n pids=()

    render_acked_profile
    log "acked-readback: starting $ACKED_CLUSTER with degraded writes and handoff on, repair off"
    "$SCRIPTS_DIR/start.sh" -w "$ACKED_CLUSTER"

    mapfile -t hosts < <(parse_hosts "$ACKED_CONFIG" | awk '{ print $1 }')
    [ "${#hosts[@]}" -ge 4 ] || fail "acked-readback: needs four hosts, profile has ${#hosts[@]}"
    frozen="${hosts[2]}"
    gate1="$(gate_of "$ACKED_CONFIG" "${hosts[0]}")"
    gate2="$(gate_of "$ACKED_CONFIG" "${hosts[1]}")"
    if [ -z "$gate1" ] || [ -z "$gate2" ]; then
        fail "acked-readback: hosts ${hosts[0]} and ${hosts[1]} must run gates"
    fi

    records="$WORK_DIR/acked-records.txt"
    windows="$WORK_DIR/acked-windows.txt"
    stop="$WORK_DIR/acked-stop"
    : > "$windows"
    for w in $(seq 1 "$ACKED_WRITERS"); do
        : > "$records.$w"
        if [ $(( w % 2 )) -eq 0 ]; then
            acked_writer "$w" "$gate2" "$records.$w" "$stop" &
        else
            acked_writer "$w" "$gate1" "$records.$w" "$stop" &
        fi
        pids+=("$!")
    done
    log "acked-readback: $ACKED_WRITERS writers running through $gate1 and $gate2"
    sleep 8

    for cycle in $(seq 1 "$ACKED_CYCLES"); do
        fpid="$(cat "$ACKED_PID_DIR/host-${frozen}.pid")"
        acked_log_lines > "$WORK_DIR/acked-lines-before"
        t0="$(date +%s%3N)"
        kill -STOP "$fpid"
        FROZEN_PID="$fpid"
        log "acked-readback: cycle $cycle, SIGSTOP host $frozen for ${ACKED_FREEZE}s"
        sleep "$ACKED_FREEZE"
        kill -CONT "$fpid"
        FROZEN_PID=""
        t1="$(date +%s%3N)"
        acked_log_lines > "$WORK_DIR/acked-lines-after"
        echo "$t0 $t1" >> "$windows"
        n="$(acked_faults_between "$WORK_DIR/acked-lines-before" "$WORK_DIR/acked-lines-after")"
        faults=$(( faults + n ))
        log "acked-readback: cycle $cycle, SIGCONT host $frozen, $n short-stripe faults logged during the freeze"
        sleep 15
    done

    touch "$stop"
    for w in "${pids[@]}"; do wait "$w" || true; done
    cat "$records".* > "$records"
    cp "$records" "$RUN_DIR/acked-readback-records.txt"
    mkdir -p "$RUN_DIR/logs/$ACKED_CLUSTER"
    cp "$PREDA_DIR/$ACKED_CLUSTER"/logs/*.log "$RUN_DIR/logs/$ACKED_CLUSTER/" 2>/dev/null || true

    local total acked refused bad inside final_bad
    total="$(wc -l < "$records")"
    acked="$(awk '$3 == 0' "$records" | wc -l)"
    refused="$(awk '$3 != 0' "$records" | wc -l)"
    bad="$(awk '$4 == "bad"' "$records" | wc -l)"
    inside="$(awk 'NR == FNR { lo[NR] = $1; hi[NR] = $2; n = NR; next }
        $3 == 0 { for (i = 1; i <= n; i++) if ($1 >= lo[i] && $1 <= hi[i]) { c++; break } }
        END { print c + 0 }' "$windows" "$records")"
    log "acked-readback: $total writes, $acked acknowledged, $refused refused, $inside acknowledged inside a freeze, $faults short-stripe faults logged during freezes"

    # The settled pass: the cluster is whole again and every success is read
    # once more, through the gate the odd writers did not use.
    final_bad=0
    local key rc body got="$WORK_DIR/acked-final.bin"
    while read -r _ key rc _ body; do
        [ "$rc" -eq 0 ] || continue
        if ! aws_s3 "$gate2" --cli-connect-timeout 10 --cli-read-timeout 60 \
            s3 cp "s3://$ACKED_BUCKET/$key" "$got" --only-show-errors >/dev/null 2>&1 \
            || ! cmp -s "$body" "$got"; then
            final_bad=$(( final_bad + 1 ))
            log "acked-readback: $key was acknowledged and does not read back once settled"
        fi
    done < "$records"

    acked_check "$([ "$inside" -gt 0 ] && [ "$faults" -gt 0 ] && echo true || echo false)" \
        "fault reached: $inside acknowledgements answered inside a freeze and $faults short-stripe faults logged during one"
    acked_check "$([ "$bad" -eq 0 ] && echo true || echo false)" \
        "$bad of $acked acknowledged writes failed their immediate read-back"
    acked_check "$([ "$final_bad" -eq 0 ] && echo true || echo false)" \
        "$final_bad of $acked acknowledged writes failed the settled read-back"

    log "acked-readback: stopping $ACKED_CLUSTER"
    stop_clusters
    if [ "$ACKED_FAILURES" -eq 0 ]; then
        log "acked-readback: passed $ACKED_CASES assertions"
    else
        log "acked-readback: FAILED $ACKED_FAILURES of $ACKED_CASES assertions"
    fi
}

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = acked-readback ]; then
    run_acked_readback

    if [ "$SCENARIO" = acked-readback ]; then
        echo "Stress results: $RUN_DIR"
        [ "$ACKED_FAILURES" -eq 0 ] \
            || fail "acked-readback failed $ACKED_FAILURES of $ACKED_CASES assertions"
        exit 0
    fi
fi

# --- Start ---

log "starting $CONFIG_NAME"
"$SCRIPTS_DIR/start.sh" -w "$CONFIG_NAME"

mapfile -t META_ALL < <(meta_nodes "$CONFIG_FILE" | awk '{print $2}')
[ "${#META_ALL[@]}" -gt 0 ] || fail "no meta node in $CONFIG_NAME"

log "baseline raft state"
meta_status "${META_ALL[@]}" | tee -a "$EVENTS"

# --- Scenario: partial-put ---
#
# The freeze scenario below injects a fault in the cluster. This one injects a
# fault in the client, which is the class that stranded PUTs for 51 minutes on
# the test-prod cluster and corrupted eleven volume documents doing it.
#
# A client that stops sending mid-body is not a client that aborts: the request
# stays open and the gate keeps waiting on bytes that never arrive. What makes
# it a data-loss bug rather than a leak is that the shards of the object being
# overwritten have already been replaced with the truncated ones, while the
# metadata record still describes the object that was there before.
if [ "$SCENARIO" = all ] || [ "$SCENARIO" = partial-put ]; then
    PARTIAL_PROBE="$WORK_DIR/partialput"
    go build -o "$PARTIAL_PROBE" "$REPO_DIR/scripts/bench/partialput"

    GATE="$(parse_hosts "$CONFIG_FILE" | awk '$3 != "" {print $2 ":" $3; exit}')"
    [ -n "$GATE" ] || fail "no gate in $CONFIG_NAME"
    ENDPOINT="https://$GATE"
    BUCKET="stress-partial-${RUN_ID}"
    KEY="victim.bin"
    V1="$WORK_DIR/v1.bin"
    GOT="$WORK_DIR/got.bin"

    HOLD="${STRESS_PARTIAL_HOLD:-180}"
    ABANDON="${STRESS_PARTIAL_ABANDON:-90}"
    DECLARE="${STRESS_PARTIAL_DECLARE:-4194304}"
    SEND="${STRESS_PARTIAL_SEND:-1048576}"

    # The large case exists because the gate buffers every data shard in memory
    # before it sends any of them, sized from the Content-Length the client
    # declared. 512MiB declared is 512MiB of gate heap for a body that never
    # arrives, which the 4MiB default cannot show.
    LARGE_DECLARE="${STRESS_PARTIAL_LARGE_DECLARE:-536870912}"
    LARGE_SEND="${STRESS_PARTIAL_LARGE_SEND:-134217728}"

    # Paced so the client is provably still transmitting when it is killed,
    # rather than already stalled: on loopback an unthrottled body of any size
    # is finished before the kill lands.
    KILL_RATE="${STRESS_PARTIAL_KILL_RATE:-4194304}"
    KILL_AFTER="${STRESS_PARTIAL_KILL_AFTER:-5}"

    log "partial-put scenario against $ENDPOINT (declare $DECLARE, send $SEND, hold ${HOLD}s)"

    openssl rand -out "$V1" 1048576
    aws_s3 "$ENDPOINT" s3 mb "s3://$BUCKET" >/dev/null
    aws_s3 "$ENDPOINT" s3api put-object --bucket "$BUCKET" --key "$KEY" --body "$V1" >/dev/null
    aws_s3 "$ENDPOINT" s3 cp "s3://$BUCKET/$KEY" "$GOT" --only-show-errors
    diff -q "$V1" "$GOT" >/dev/null || fail "baseline object did not round trip"
    log "baseline object stored and verified"

    GATE_LOGS="$PREDA_DIR/$CONFIG_NAME/logs"

    # gate_max_elapsed reports the longest the gate itself admits to still
    # running a request for this key. The gate's own tracker is the measure that
    # matters: a client's elapsed time also counts however long the client chose
    # to stall, which is not evidence about the server.
    #
    # No matching line is the best possible answer, not an error: the tracker
    # only starts logging once a request is already slow, so silence means the
    # gate finished with it promptly. Reported as 0.
    gate_max_elapsed() {
        local found
        found="$(grep -h "S3 request still running" "$GATE_LOGS"/*.log 2>/dev/null \
            | grep -F "$1" \
            | grep -oE '"elapsed_ms":[0-9]+' | cut -d: -f2 \
            | sort -n | tail -1)" || true
        echo "${found:-0}"
    }

    # run_case: <name> <http2> <declare> <send> <rate> <kill-after-seconds, 0 to stall>
    #
    # Each case stores a fresh object under its own key and then overwrites that
    # key part-way. The overwrite has to target a key that already holds a
    # readable object, or there is nothing for the partial write to damage and
    # the assertions mean nothing.
    run_case() {
        local name="$1" http2_flag="$2" declare_len="$3" send_len="$4" rate="$5" kill_after="$6"
        local case_key="case-${name}.bin"
        local out="$RUN_DIR/partial-put-${name}.txt"

        aws_s3 "$ENDPOINT" s3api put-object --bucket "$BUCKET" --key "$case_key" --body "$V1" >/dev/null
        aws_s3 "$ENDPOINT" s3 cp "s3://$BUCKET/$case_key" "$GOT" --only-show-errors
        diff -q "$V1" "$GOT" >/dev/null || fail "$name: baseline object did not round trip"

        "$PARTIAL_PROBE" -endpoint "$ENDPOINT" -bucket "$BUCKET" -key "$case_key" \
            -declare "$declare_len" -send "$send_len" -hold "${HOLD}s" -region "$REGION" \
            -http2="$http2_flag" -rate "$rate" \
            -access-key "$ACCESS_KEY" -secret-key "$SECRET_KEY" > "$out" 2>&1 &
        local probe_pid="$!"

        if [ "$kill_after" -gt 0 ]; then
            # SIGKILL, because the production clients were killed rather than
            # asked to stop: qemu and nbdkit went away mid-upload and never got
            # to close anything. The kernel still closes the socket on process
            # death, so this is the closest reachable approximation without
            # dropping packets, and the gap between it and a truly vanished peer
            # is itself worth knowing.
            sleep "$kill_after"
            kill -KILL "$probe_pid" 2>/dev/null || true
            log "$name: killed the uploading client after ${kill_after}s"
        else
            # Long enough for the declared bytes to be sent and the gate to be
            # waiting on the rest, short enough to still be inside the deadline.
            sleep 10
        fi

        local during=pass
        if ! aws_s3 "$ENDPOINT" s3 cp "s3://$BUCKET/$case_key" "$GOT" --only-show-errors 2>>"$EVENTS"; then
            during="fail: GET errored"
        elif ! diff -q "$V1" "$GOT" >/dev/null 2>&1; then
            during="fail: GET returned different bytes"
        fi

        wait "$probe_pid" 2>/dev/null || true
        if [ -s "$out" ]; then
            log "$name probe: $(cat "$out")"
        else
            log "$name probe: killed before it reported"
        fi

        # The gate is given a moment past the bound to still be logging, so a
        # request abandoned exactly on it is not read as one that ran.
        sleep 5
        local gate_ms
        gate_ms="$(gate_max_elapsed "$case_key")"
        gate_ms="${gate_ms:-0}"

        local abandoned=pass
        if [ "$gate_ms" -ge $(( ABANDON * 1000 )) ]; then
            abandoned="fail: gate still ran the request at ${gate_ms}ms, past the ${ABANDON}s bound"
        fi

        local after=pass
        if ! aws_s3 "$ENDPOINT" s3 cp "s3://$BUCKET/$case_key" "$GOT" --only-show-errors 2>>"$EVENTS"; then
            after="fail: GET errored"
        elif ! diff -q "$V1" "$GOT" >/dev/null 2>&1; then
            after="fail: GET returned different bytes"
        fi

        log "$name: during=$during gate_max=${gate_ms}ms abandoned=$abandoned after=$after"
        local result
        for result in "$during" "$abandoned" "$after"; do
            [ "$result" = pass ] || PARTIAL_FAILURES=$(( PARTIAL_FAILURES + 1 ))
        done
        PARTIAL_CASES=$(( PARTIAL_CASES + 3 ))
    }

    # Both protocols, because they need not fail the same way: a stalled h2
    # stream is flow-control state on a shared connection, an HTTP/1.1 stall is
    # a socket the server owns outright.
    run_case http1-stall false "$DECLARE" "$SEND" 0 0
    run_case http2-stall true  "$DECLARE" "$SEND" 0 0

    # A body the size of the production writes that stranded, which were volume
    # chunks rather than the 4MiB this defaults to. The gate buffers every data
    # shard in memory before sending any, sized from the declared length, so
    # size is the axis the small cases cannot vary.
    run_case http1-large false "$LARGE_DECLARE" "$LARGE_SEND" 0 0

    # The production shape: a client killed mid-upload rather than one that
    # politely stops sending. Both protocols, because what the peer's death does
    # to an h2 connection carrying other streams is not what it does to a
    # dedicated HTTP/1.1 socket.
    run_case http1-kill false "$LARGE_DECLARE" "$LARGE_SEND" "$KILL_RATE" "$KILL_AFTER"
    run_case http2-kill true  "$LARGE_DECLARE" "$LARGE_SEND" "$KILL_RATE" "$KILL_AFTER"

    # --- Many stalled uploads at once ---
    #
    # The last difference from production, which had 74 instances' worth of
    # traffic in flight rather than one probe against an idle cluster.
    #
    # It also puts a number on the gate's shard buffers. writeObject reserves
    # declared/DataShards bytes per data shard before it reads a byte, so N
    # stalled uploads reserve N x declared bytes. Reserved is not resident, which
    # is why both are recorded. Neither is asserted: what the right ceiling is
    # has not been decided, and a threshold now would only be a guess.
    CONCURRENCY="${STRESS_PARTIAL_CONCURRENCY:-8}"
    GATE_PID="$(cat "$PREDA_DIR/$CONFIG_NAME/pids/host-1.pid")"

    gate_rss_mb() {
        awk '/^VmRSS:/ {print int($2/1024)}' "/proc/$GATE_PID/status" 2>/dev/null || echo 0
    }

    # Reserved separately from resident, because the shard buffers are allocated
    # by capacity and untouched pages never become resident. A body that is
    # declared but not sent moves this and not RSS, and the difference is the
    # whole question.
    gate_vsz_mb() {
        awk '/^VmSize:/ {print int($2/1024)}' "/proc/$GATE_PID/status" 2>/dev/null || echo 0
    }

    CONC_KEYS=()
    for i in $(seq 1 "$CONCURRENCY"); do
        conc_key="case-concurrent-${i}.bin"
        CONC_KEYS+=("$conc_key")
        aws_s3 "$ENDPOINT" s3api put-object --bucket "$BUCKET" --key "$conc_key" --body "$V1" >/dev/null
    done

    RSS_BEFORE="$(gate_rss_mb)"
    VSZ_BEFORE="$(gate_vsz_mb)"
    CONC_PIDS=()
    for conc_key in "${CONC_KEYS[@]}"; do
        "$PARTIAL_PROBE" -endpoint "$ENDPOINT" -bucket "$BUCKET" -key "$conc_key" \
            -declare "$LARGE_DECLARE" -send 1048576 -hold "${HOLD}s" -region "$REGION" \
            -access-key "$ACCESS_KEY" -secret-key "$SECRET_KEY" \
            > "$RUN_DIR/partial-put-concurrent-${#CONC_PIDS[@]}.txt" 2>&1 &
        CONC_PIDS+=("$!")
    done
    log "concurrent: launched $CONCURRENCY stalled uploads declaring $LARGE_DECLARE each"

    # Sampled across the deadline rather than read once, because the buffers are
    # released when the handler returns and a single late read would miss them.
    RSS_PEAK="$RSS_BEFORE"
    VSZ_PEAK="$VSZ_BEFORE"
    for _ in $(seq 1 30); do
        sleep 2
        rss="$(gate_rss_mb)"
        if [ "$rss" -gt "$RSS_PEAK" ]; then
            RSS_PEAK="$rss"
        fi
        vsz="$(gate_vsz_mb)"
        if [ "$vsz" -gt "$VSZ_PEAK" ]; then
            VSZ_PEAK="$vsz"
        fi
    done

    CONC_DURING=pass
    if ! aws_s3 "$ENDPOINT" s3 cp "s3://$BUCKET/${CONC_KEYS[0]}" "$GOT" --only-show-errors 2>>"$EVENTS"; then
        CONC_DURING="fail: GET errored"
    elif ! diff -q "$V1" "$GOT" >/dev/null 2>&1; then
        CONC_DURING="fail: GET returned different bytes"
    fi

    for pid in "${CONC_PIDS[@]}"; do
        wait "$pid" 2>/dev/null || true
    done
    sleep 5

    CONC_GATE_MS="$(gate_max_elapsed "case-concurrent-")"
    CONC_ABANDONED=pass
    if [ "$CONC_GATE_MS" -ge $(( ABANDON * 1000 )) ]; then
        CONC_ABANDONED="fail: gate still ran a request at ${CONC_GATE_MS}ms, past the ${ABANDON}s bound"
    fi

    # Every key, not a sample: a partial write that damaged one object out of
    # eight is exactly the production shape, and checking one would miss it.
    CONC_AFTER=pass
    for conc_key in "${CONC_KEYS[@]}"; do
        if ! aws_s3 "$ENDPOINT" s3 cp "s3://$BUCKET/$conc_key" "$GOT" --only-show-errors 2>>"$EVENTS"; then
            CONC_AFTER="fail: GET errored for $conc_key"
            break
        elif ! diff -q "$V1" "$GOT" >/dev/null 2>&1; then
            CONC_AFTER="fail: $conc_key returned different bytes"
            break
        fi
    done

    log "concurrent: during=$CONC_DURING gate_max=${CONC_GATE_MS}ms abandoned=$CONC_ABANDONED after=$CONC_AFTER"
    log "concurrent: gate rss ${RSS_BEFORE}->${RSS_PEAK}MB, vsz ${VSZ_BEFORE}->${VSZ_PEAK}MB across $CONCURRENCY stalled uploads"
    for result in "$CONC_DURING" "$CONC_ABANDONED" "$CONC_AFTER"; do
        [ "$result" = pass ] || PARTIAL_FAILURES=$(( PARTIAL_FAILURES + 1 ))
    done
    PARTIAL_CASES=$(( PARTIAL_CASES + 3 ))

    aws_s3 "$ENDPOINT" s3 rb "s3://$BUCKET" --force >/dev/null 2>&1 || true

    if [ "$PARTIAL_FAILURES" -eq 0 ]; then
        log "partial-put: passed $PARTIAL_CASES assertions"
    else
        log "partial-put: FAILED $PARTIAL_FAILURES of $PARTIAL_CASES assertions"
    fi

    if [ "$SCENARIO" = partial-put ]; then
        echo "Stress results: $RUN_DIR"
        [ "$PARTIAL_FAILURES" -eq 0 ] \
            || fail "partial-put failed $PARTIAL_FAILURES of $PARTIAL_CASES assertions"
        exit 0
    fi
fi

# A state document rather than random bytes, because the objects this destroyed
# in production were volume state: every record carries the generation that
# wrote it, so a mixture is legible in the file itself rather than only as a
# checksum that no longer matches. Both generations are byte-for-byte the same
# length, which is what an in-place rewrite of a state document looks like and
# what keeps the stored size honest.
make_state() {
    awk -v gen="$1" -v n="$3" 'BEGIN {
        printf "{\n  \"v\": 1,\n  \"generation\": \"%s\",\n", gen
        for (i = 1; i <= n; i++)
            printf "  \"extent_%06d\": \"%s-%06d-0123456789abcdef0123456789abcdef\",\n", i, gen, i
        printf "  \"trailer\": \"%s\"\n}\n", gen
    }' > "$2"
}


# --- Scenario: concurrent-put ---
#
# Publishing an object is two independent writes, and nothing orders them
# against a second writer of the same key. The placement record naming the
# write epoch goes to the meta plane as a plain last-write-wins Put, and the
# shards are published separately by commitShards. So whoever writes the record
# last owns the record, whoever prepares last owns the shards, and those are
# two different races.
#
# When they disagree the object is unreadable and stays that way. A shard node
# keeps one prepared slot per position, so a second writer's prepare overwrites
# the first's; the first writer's commit is then refused as not-prepared and
# that refusal is logged and discarded. If that writer's record landed last,
# the object's record names an epoch no shard holds and every read fails on the
# epoch. Repair cannot mend it either, because repair rebuilds a shard at the
# epoch the record names and no node has one.
#
# Both writers are told 200.
#
# Nothing here injects a fault. The cluster is whole, every node is healthy,
# and the only ingredient is two clients writing the same key at the same time
# — which is why it is asserted on the ordinary path rather than behind a
# freeze. Writers are spread across all four gates, because two requests
# arriving at one gate could serialise somewhere and prove less than they look
# like proving.
#
# The assertion is deliberately weak about *which* value wins: concurrent
# writers to one key have no defined winner and picking one would be inventing
# a guarantee. It holds only that the object reads back, and reads back as
# exactly one of the bodies whose PUT was acknowledged. A writer told its write
# was superseded is not owed the object.
CPUT_FAILURES=0
CPUT_CASES=0

# cput_generation_of names which body came back, or reports a mixture. Separate
# from generation_of because that one is built for the two-generation torn
# tests and this scenario has one body per writer.
cput_generation_of() {
    local got="$1" writers="$2" i
    for i in $(seq 1 "$writers"); do
        if cmp -s "$WORK_DIR/cput-bodies/g${i}.json" "$got"; then
            echo "g${i}"
            return
        fi
    done
    echo "spliced($(grep -oE '"g[0-9]+-' "$got" | sort -u | tr -d '"-' | paste -sd,))"
}

run_concurrent_put() {
    BUCKET="stress-cput-${RUN_ID}"
    local writers="${STRESS_CPUT_WRITERS:-6}"
    local keys_n="${STRESS_CPUT_KEYS:-8}"
    local rounds="${STRESS_CPUT_ROUNDS:-3}"
    local lines="${STRESS_CPUT_LINES:-2048}"

    CPUT_FAILURES=0
    CPUT_CASES=0

    local first_gate gates=() endpoint_list
    mapfile -t gates < <(gate_endpoints "$CONFIG_FILE" | sed 's#^#https://#')
    [ "${#gates[@]}" -gt 0 ] || fail "concurrent-put: no gate in $CONFIG_NAME"
    first_gate="${gates[0]}"
    endpoint_list="$(printf '%s\n' "${gates[@]}" | paste -sd,)"

    # The AWS CLI cannot race anything: each invocation spends the better part
    # of a second starting Python, which staggers writers by far more than the
    # window under test. racedput signs every request up front and releases them
    # on a barrier, so they are inside the gate together.
    local RACE_PROBE="$WORK_DIR/racedput"
    go build -o "$RACE_PROBE" "$REPO_DIR/scripts/bench/racedput"

    # Named for the writer, because racedput takes each writer's name from its
    # body file and the readback matches what came back against that name.
    mkdir -p "$WORK_DIR/cput-bodies"

    local i body_list=()
    for i in $(seq 1 "$writers"); do
        make_state "g${i}" "$WORK_DIR/cput-bodies/g${i}.json" "$lines"
        body_list+=("$WORK_DIR/cput-bodies/g${i}.json")
    done
    local bodies
    bodies="$(printf '%s\n' "${body_list[@]}" | paste -sd,)"
    log "concurrent-put: $writers bodies of $(wc -c < "$WORK_DIR/cput-bodies/g1.json") bytes, one per writer"

    aws_s3 "$first_gate" s3 mb "s3://$BUCKET" >/dev/null

    local outdir="$WORK_DIR/cput-out"
    rm -rf "$outdir"
    mkdir -p "$outdir"

    local round key k pids=() p
    for round in $(seq 1 "$rounds"); do
        pids=()
        for k in $(seq 1 "$keys_n"); do
            key="$(printf 'cput-r%02d-k%02d.json' "$round" "$k")"
            (
                "$RACE_PROBE" -endpoints "$endpoint_list" -bucket "$BUCKET" -key "$key" \
                    -bodies "$bodies" -region "$REGION" \
                    -access-key "$ACCESS_KEY" -secret-key "$SECRET_KEY" \
                    > "$outdir/${key}.race" 2>>"$outdir/put-errors.txt"
            ) &
            pids+=("$!")
        done
        for p in "${pids[@]}"; do wait "$p" || true; done
        log "concurrent-put: round $round wrote $keys_n keys with $writers simultaneous writers each"
    done

    # What each writer was told, tallied. A key can read back correctly while
    # most of its writers were refused, so the verdicts are a separate finding
    # from the readback and are worth stating even on a pass.
    local verdicts
    verdicts="$(awk '/^writer=/ {
        for (i = 1; i <= NF; i++) if ($i ~ /^status=/) { sub(/^status=/, "", $i); n[$i]++ }
        if ($0 ~ /outcome=client_error/) n["client_error"]++
    } END { for (s in n) printf "%s=%d ", s, n[s]; printf "\n" }' "$outdir"/*.race)"
    log "concurrent-put: writer verdicts $verdicts"

    # Read back through a gate that wrote nothing in the last round, so a
    # cached anything on the writing gate cannot answer for the cluster.
    local read_gate="${gates[${#gates[@]} - 1]}"
    local got="$WORK_DIR/cput-got.json" acked seen bad_keys=()
    for round in $(seq 1 "$rounds"); do
        for k in $(seq 1 "$keys_n"); do
            key="$(printf 'cput-r%02d-k%02d.json' "$round" "$k")"
            CPUT_CASES=$(( CPUT_CASES + 1 ))

            # Only a 2xx is a promise. A writer told its epoch was superseded is
            # not owed the object, so its body is not an acceptable answer.
            acked=" $(awk '/^writer=/ && /status=2[0-9][0-9]/ {
                sub(/^writer=/, "", $1); printf "%s ", $1 }' "$outdir/${key}.race")"
            acked="${acked% }"
            if [ -z "${acked// /}" ]; then
                log "concurrent-put: FAIL $key had no acknowledged writer, so nothing published it"
                CPUT_FAILURES=$(( CPUT_FAILURES + 1 ))
                bad_keys+=("$key")
                continue
            fi

            if ! aws_s3 "$read_gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
                s3api get-object --bucket "$BUCKET" --key "$key" "$got" \
                >/dev/null 2>>"$outdir/get-errors.txt"; then
                log "concurrent-put: FAIL $key is unreadable after$acked were acknowledged"
                CPUT_FAILURES=$(( CPUT_FAILURES + 1 ))
                bad_keys+=("$key")
                continue
            fi

            seen="$(cput_generation_of "$got" "$writers")"
            case " $acked " in
                *" $seen "*) ;;
                *)
                    log "concurrent-put: FAIL $key reads as $seen, which no acknowledged writer sent ($acked)"
                    cp "$got" "$RUN_DIR/concurrent-put-${key}"
                    CPUT_FAILURES=$(( CPUT_FAILURES + 1 ))
                    bad_keys+=("$key")
                    ;;
            esac
        done
    done

    # Whether it is permanent is the difference between a defect and a delay,
    # and repair runs by default, so a key still broken after a sweep interval
    # is one nothing in the system will mend.
    if [ "${#bad_keys[@]}" -gt 0 ]; then
        log "concurrent-put: ${#bad_keys[@]} keys broken; waiting one repair interval to see whether anything mends them"
        sleep "${STRESS_CPUT_RECHECK_S:-45}"
        local recovered=0
        for key in "${bad_keys[@]}"; do
            if aws_s3 "$read_gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
                s3api get-object --bucket "$BUCKET" --key "$key" "$got" >/dev/null 2>&1; then
                recovered=$(( recovered + 1 ))
            fi
        done
        log "concurrent-put: $recovered of ${#bad_keys[@]} broken keys became readable again"
        grep -oE 'An error occurred \([A-Za-z]+\)' "$outdir/get-errors.txt" 2>/dev/null \
            | sort | uniq -c | while read -r n code; do
                log "concurrent-put: read error $code x$n"
            done
    fi

    # The work dir goes with the run, and these are the only record of what each
    # writer was told, which is where a failing key's explanation lives.
    mkdir -p "$RUN_DIR/concurrent-put"
    cp "$outdir"/*.race "$outdir"/*errors.txt "$RUN_DIR/concurrent-put/" 2>/dev/null || true

    aws_s3 "$first_gate" s3 rb "s3://$BUCKET" --force >/dev/null 2>&1 || true

    if [ "$CPUT_FAILURES" -eq 0 ]; then
        log "concurrent-put: passed $CPUT_CASES assertions"
    else
        log "concurrent-put: FAILED $CPUT_FAILURES of $CPUT_CASES assertions"
    fi
}

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = concurrent-put ]; then
    run_concurrent_put

    if [ "$SCENARIO" = concurrent-put ]; then
        echo "Stress results: $RUN_DIR"
        [ "$CPUT_FAILURES" -eq 0 ] \
            || fail "concurrent-put failed $CPUT_FAILURES of $CPUT_CASES assertions"
        exit 0
    fi

    log "round trip after concurrent-put, before the torn-overwrite scenario"
    round_trip "https://$(gate_endpoints "$CONFIG_FILE" | head -1)" post-cput \
        || fail "the cluster did not take writes after the concurrent-put scenario"
fi

# --- Scenario: retained-reclaim ---
#
# A commit demotes the generation it replaces rather than destroying it, and
# only a publisher reporting that its record displaced that generation makes it
# reclaimable. A record that ends up naming a demoted generation nobody
# released is readable, and reclaiming that generation on age alone destroys an
# object every client was acknowledged for.
#
# Racing writers produce that state without any fault. The shard order and the
# record order are different races: whoever commits last owns the shards,
# whoever swaps last owns the record. When they disagree the record names the
# generation the other writer's commit demoted, and nothing released it.
#
# What makes it worth a scenario of its own is that it is a delayed failure.
# The object reads back perfectly for the whole retention window and then
# stops, so any test that writes and reads immediately passes on both the
# broken and the fixed engine. The dwell is the assertion.
#
# Many keys, because the orders agreeing or disagreeing is a coin flip per key,
# and only the last write to a key leaves state that survives: the next
# overwrite's swap releases the stale generation and heals it. So rounds buy
# nothing and keys buy everything — each key is one independent trial, and one
# broken key fails the run.
#
# Writers are spread across every gate, because two requests arriving at one
# gate could serialise somewhere and prove less than they look like proving.
#
# It is slow by construction. The retention window is not operator-settable —
# a shorter one would take shards from under an in-flight read — so the dwell
# is real time, about seven minutes.
RECLAIM_FAILURES=0
RECLAIM_CASES=0

run_retained_reclaim() {
    BUCKET="stress-reclaim-${RUN_ID}"
    local writers="${STRESS_RECLAIM_WRITERS:-6}"
    local keys_n="${STRESS_RECLAIM_KEYS:-24}"
    local lines="${STRESS_RECLAIM_LINES:-512}"
    local dwell="${STRESS_RECLAIM_DWELL:-420}"
    local poll="${STRESS_RECLAIM_POLL:-20}"

    RECLAIM_FAILURES=0
    RECLAIM_CASES=0

    local first_gate read_gate gates=() endpoint_list
    mapfile -t gates < <(gate_endpoints "$CONFIG_FILE" | sed 's#^#https://#')
    [ "${#gates[@]}" -gt 0 ] || fail "retained-reclaim: no gate in $CONFIG_NAME"
    first_gate="${gates[0]}"
    read_gate="${gates[${#gates[@]} - 1]}"
    endpoint_list="$(printf '%s\n' "${gates[@]}" | paste -sd,)"

    local RACE_PROBE="$WORK_DIR/racedput"
    go build -o "$RACE_PROBE" "$REPO_DIR/scripts/bench/racedput"

    mkdir -p "$WORK_DIR/reclaim-bodies"
    local i body_list=()
    for i in $(seq 1 "$writers"); do
        make_state "g${i}" "$WORK_DIR/reclaim-bodies/g${i}.json" "$lines"
        body_list+=("$WORK_DIR/reclaim-bodies/g${i}.json")
    done
    local bodies
    bodies="$(printf '%s\n' "${body_list[@]}" | paste -sd,)"

    aws_s3 "$first_gate" s3 mb "s3://$BUCKET" >/dev/null

    local outdir="$WORK_DIR/reclaim-out"
    rm -rf "$outdir"
    mkdir -p "$outdir"

    # The seed is a body no racer writes, so a key that settled on the seed is
    # a key no overwrite ever displaced. Seeding with a racer's body would make
    # that case indistinguishable from a race that worked.
    make_state seed "$WORK_DIR/reclaim-bodies/seed.json" "$lines"

    # Every key is written twice: once to establish a generation, then raced,
    # because a first write has no previous generation to demote and cannot
    # produce the state.
    log "retained-reclaim: seeding $keys_n keys, then racing $writers writers on each"
    local k key pids=() p
    for k in $(seq 1 "$keys_n"); do
        key="$(printf 'reclaim-k%03d.json' "$k")"
        aws_s3 "$first_gate" s3 cp "$WORK_DIR/reclaim-bodies/seed.json" "s3://$BUCKET/$key" >/dev/null
    done

    pids=()
    for k in $(seq 1 "$keys_n"); do
        key="$(printf 'reclaim-k%03d.json' "$k")"
        (
            "$RACE_PROBE" -endpoints "$endpoint_list" -bucket "$BUCKET" -key "$key" \
                -bodies "$bodies" -region "$REGION" \
                -access-key "$ACCESS_KEY" -secret-key "$SECRET_KEY" \
                > "$outdir/${key}.race" 2>>"$outdir/put-errors.txt"
        ) &
        pids+=("$!")
    done
    for p in "${pids[@]}"; do wait "$p" || true; done

    local verdicts
    verdicts="$(awk '/^writer=/ {
        for (i = 1; i <= NF; i++) if ($i ~ /^status=/) { sub(/^status=/, "", $i); n[$i]++ }
        if ($0 ~ /outcome=client_error/) n["client_error"]++
    } END { for (s in n) printf "%s=%d ", s, n[s]; printf "\n" }' "$outdir"/*.race)"
    log "retained-reclaim: writer verdicts $verdicts"

    # A run where every overwrite failed would re-read the seeded objects for
    # the whole dwell and pass, reporting a guarantee it never tested. Two
    # acknowledged racers per key is the minimum that can produce the state:
    # one commit to demote a generation and one record to name it.
    local acked
    for k in $(seq 1 "$keys_n"); do
        key="$(printf 'reclaim-k%03d.json' "$k")"
        RECLAIM_CASES=$(( RECLAIM_CASES + 1 ))
        acked="$(grep -c 'status=200' "$outdir/${key}.race" 2>/dev/null || true)"
        [ -n "$acked" ] || acked=0
        if [ "$acked" -lt 2 ]; then
            log "retained-reclaim: FAIL $key had $acked acknowledged overwrites, needs 2 to race at all"
            RECLAIM_FAILURES=$(( RECLAIM_FAILURES + 1 ))
        fi
    done

    # What the cluster settled on is the promise it has to keep. Taken through
    # a gate that did not write it last, so nothing local can answer for the
    # cluster.
    local settled_dir="$WORK_DIR/reclaim-settled"
    rm -rf "$settled_dir"
    mkdir -p "$settled_dir"
    local settled_n=0
    for k in $(seq 1 "$keys_n"); do
        key="$(printf 'reclaim-k%03d.json' "$k")"
        RECLAIM_CASES=$(( RECLAIM_CASES + 1 ))
        if aws_s3 "$read_gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
            s3api get-object --bucket "$BUCKET" --key "$key" "$settled_dir/$key" \
            >/dev/null 2>>"$outdir/get-errors.txt"; then
            settled_n=$(( settled_n + 1 ))
        else
            log "retained-reclaim: FAIL $key is unreadable before the dwell even starts"
            RECLAIM_FAILURES=$(( RECLAIM_FAILURES + 1 ))
            continue
        fi

        # Still answering the seed means no overwrite ever took, so there is no
        # demoted generation under this key and holding it proves nothing.
        RECLAIM_CASES=$(( RECLAIM_CASES + 1 ))
        if cmp -s "$WORK_DIR/reclaim-bodies/seed.json" "$settled_dir/$key"; then
            log "retained-reclaim: FAIL $key still answers the seed, no racer displaced a generation"
            RECLAIM_FAILURES=$(( RECLAIM_FAILURES + 1 ))
        fi
    done
    log "retained-reclaim: $settled_n of $keys_n keys settled; holding them for ${dwell}s"

    # The dwell. Nothing writes these keys again, so every read has to answer
    # the same object. A generation reclaimed underneath one shows up as a 500
    # on a key that was answering a moment ago, which is the prod symptom.
    local started elapsed cycles=0 got="$WORK_DIR/reclaim-got.json"
    local broken=() first_break="" final=0
    started="$(date +%s)"
    while :; do
        elapsed=$(( $(date +%s) - started ))
        cycles=$(( cycles + 1 ))

        for k in $(seq 1 "$keys_n"); do
            key="$(printf 'reclaim-k%03d.json' "$k")"
            [ -s "$settled_dir/$key" ] || continue
            case " ${broken[*]} " in *" $key "*) continue ;; esac
            RECLAIM_CASES=$(( RECLAIM_CASES + 1 ))

            if ! aws_s3 "$read_gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
                s3api get-object --bucket "$BUCKET" --key "$key" "$got" \
                >/dev/null 2>>"$outdir/get-errors.txt"; then
                log "retained-reclaim: FAIL $key stopped reading ${elapsed}s after its last write"
                RECLAIM_FAILURES=$(( RECLAIM_FAILURES + 1 ))
                broken+=("$key")
                [ -z "$first_break" ] && first_break="$elapsed"
                continue
            fi
            if ! cmp -s "$settled_dir/$key" "$got"; then
                log "retained-reclaim: FAIL $key changed body ${elapsed}s after its last write"
                cp "$got" "$RUN_DIR/retained-reclaim-${key}-${elapsed}s"
                RECLAIM_FAILURES=$(( RECLAIM_FAILURES + 1 ))
                broken+=("$key")
                [ -z "$first_break" ] && first_break="$elapsed"
            fi
        done

        [ "$final" -eq 1 ] && break
        elapsed=$(( $(date +%s) - started ))
        if [ "$elapsed" -ge "$dwell" ]; then
            # The sweep that counts is the one after the whole dwell has run
            # out. Breaking on the deadline leaves the last stretch of it
            # unread, which is exactly where a reclaim comes due.
            final=1
            continue
        fi
        command sleep "$poll"
    done

    if [ -n "$first_break" ]; then
        log "retained-reclaim: ${#broken[@]} of $settled_n keys broke, first at ${first_break}s"
        grep -oE 'An error occurred \([A-Za-z]+\)' "$outdir/get-errors.txt" 2>/dev/null \
            | sort | uniq -c | while read -r n code; do
                log "retained-reclaim: read error $code x$n"
            done
    fi
    log "retained-reclaim: $cycles sweeps of $settled_n keys over ${dwell}s"

    mkdir -p "$RUN_DIR/retained-reclaim"
    cp "$outdir"/*.race "$outdir"/*errors.txt "$RUN_DIR/retained-reclaim/" 2>/dev/null || true

    aws_s3 "$first_gate" s3 rb "s3://$BUCKET" --force >/dev/null 2>&1 || true

    if [ "$RECLAIM_FAILURES" -eq 0 ]; then
        log "retained-reclaim: passed $RECLAIM_CASES assertions"
    else
        log "retained-reclaim: FAILED $RECLAIM_FAILURES of $RECLAIM_CASES assertions"
    fi
}

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = retained-reclaim ]; then
    run_retained_reclaim

    if [ "$SCENARIO" = retained-reclaim ]; then
        echo "Stress results: $RUN_DIR"
        [ "$RECLAIM_FAILURES" -eq 0 ] \
            || fail "retained-reclaim failed $RECLAIM_FAILURES of $RECLAIM_CASES assertions"
        exit 0
    fi

    log "round trip after retained-reclaim, before the torn-overwrite scenario"
    round_trip "https://$(gate_endpoints "$CONFIG_FILE" | head -1)" post-reclaim \
        || fail "the cluster did not take writes after the retained-reclaim scenario"
fi

# --- Scenario: torn-overwrite ---
#
# An overwrite is not atomic across an object's shards. writeObject sends every
# shard concurrently and each blob node commits its own the moment that shard
# lands, so a fault that reaches one shard node and not the others leaves the
# object holding some shards from the new write and the rest from the old one.
# The PUT fails and the metadata record is never updated, so nothing anywhere
# records that the object is now a mixture — the next GET reads it back as if
# it were whole.
#
# SIGSTOP on one host is the fault, for the same reason the freeze scenario
# uses it: the node stays dialable and answers nothing, which is what a stalled
# peer looks like to the write path. One host is enough and two would prove
# less, because stopping two of four takes raft's quorum with it and the
# failure would then be ordinary loss of quorum rather than this.
#
# Which host to stop is not a guess. Placement follows the object hash, which
# is derived from bucket and key alone, so shardplace resolves the exact host
# holding a named shard of a named key before the object is written.
#
# This runs on every invocation rather than only when asked for. It is silent
# data loss on the ordinary overwrite path, so a run that skipped it would be
# reporting on a narrower cluster than the one being shipped. It costs about
# three minutes and needs no load, and its failures are recorded rather than
# fatal so the freeze test below still runs while this one is red.
TORN_FAILURES=0
TORN_CASES=0

# generation_of classifies what came back against the $V1 and $V2 the calling
# scenario built. Neither generation intact is the finding: a spliced object is
# one the reader cannot detect and the writer never knew it made.
generation_of() {
    local got="$1"
    if cmp -s "$V1" "$got"; then
        echo v1
    elif cmp -s "$V2" "$got"; then
        echo v2
    else
        echo "spliced(v1_records=$(grep -c '"v1-' "$got" || true) v2_records=$(grep -c '"v2-' "$got" || true))"
    fi
}

run_torn_overwrite() {
    BUCKET="stress-torn-${RUN_ID}"
    LINES="${STRESS_TORN_LINES:-16384}"
    V1="$WORK_DIR/state-v1.json"
    V2="$WORK_DIR/state-v2.json"

    make_state v1 "$V1" "$LINES"
    make_state v2 "$V2" "$LINES"
    [ "$(wc -c < "$V1")" -eq "$(wc -c < "$V2")" ] \
        || fail "the two generations differ in length, which is not the overwrite under test"
    log "torn-overwrite scenario: state document is $(wc -c < "$V1") bytes over $LINES records"

    FIRST_GATE="https://$(gate_endpoints "$CONFIG_FILE" | head -1)"
    aws_s3 "$FIRST_GATE" s3 mb "s3://$BUCKET" >/dev/null

    # No case overwrites this one, so a gate that cannot serve it is cold rather
    # than holding a torn object. Warming against a key under test would confuse
    # the two, which is the whole thing the assertions here distinguish.
    TORN_SENTINEL="sentinel.json"
    aws_s3 "$FIRST_GATE" s3api put-object \
        --bucket "$BUCKET" --key "$TORN_SENTINEL" --body "$V1" >/dev/null

    TORN_FAILURES=0
    TORN_CASES=0

    # freeze_and_overwrite stores v1, stops the host holding one named shard of
    # that key, overwrites with v2, and thaws. The PUT is expected to fail: one
    # shard node is unreachable and the write path fails on any shard error.
    # What the run is here to establish is the state it leaves behind.
    freeze_and_overwrite() {
        local name="$1" role="$2"
        local key="state-${name}.json"
        local got="$WORK_DIR/got-${name}.json"
        local host gate pid rc

        host="$(shard_host "$CONFIG_FILE" "$BUCKET" "$key" "$role")"
        [ -n "$host" ] || fail "$name: shardplace named no $role shard host for $key"
        gate="$(survivor_gate "$CONFIG_FILE" "$host")"
        [ -n "$gate" ] || fail "$name: no gate survives stopping host $host"
        pid="$(cat "$PID_DIR/host-${host}.pid")"
        kill -0 "$pid" 2>/dev/null || fail "$name: host $host is not running"

        log "$name: $role shard of $key is on host $host (pid $pid); writing through $gate"
        "$SHARD_PROBE" -config "$CONFIG_FILE" -bucket "$BUCKET" -key "$key" | tee -a "$EVENTS"

        aws_s3 "$gate" s3api put-object --bucket "$BUCKET" --key "$key" --body "$V1" >/dev/null
        aws_s3 "$gate" s3 cp "s3://$BUCKET/$key" "$got" --only-show-errors
        cmp -s "$V1" "$got" || fail "$name: baseline object did not round trip"
        log "$name: v1 stored and verified"

        kill -STOP "$pid"
        log "$name: SIGSTOP host $host, overwriting with v2"
        rc=0
        aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 180 \
            s3api put-object --bucket "$BUCKET" --key "$key" --body "$V2" >/dev/null 2>>"$EVENTS" || rc=$?
        kill -CONT "$pid"
        log "$name: SIGCONT host $host, overwriting PUT exited $rc"

        if [ "$rc" -eq 0 ]; then
            log "$name: FAIL the overwrite reported success with a shard node stopped"
            TORN_FAILURES=$(( TORN_FAILURES + 1 ))
        fi
        TORN_CASES=$(( TORN_CASES + 1 ))

        # The thawed host's own gate is warmed, not merely waited on. It holds
        # connections that died under the SIGSTOP, and the next case can pick it
        # as the gate it writes through, where the eviction delay reads as a
        # cluster fault rather than the recovery it is.
        local thawed_gate
        thawed_gate="$(gate_of "$CONFIG_FILE" "$host")"
        if [ -n "$thawed_gate" ]; then
            warm_gate "$thawed_gate" "$BUCKET" "$TORN_SENTINEL" "$name" \
                || fail "$name: the thawed host's gate never served again"
        else
            sleep 10
        fi

        local seen
        aws_s3 "$gate" s3 cp "s3://$BUCKET/$key" "$got" --only-show-errors 2>>"$EVENTS" || true
        seen="$(generation_of "$got")"
        cp "$got" "$RUN_DIR/torn-overwrite-${name}.json"

        # The assertion, and it does not depend on knowing the mechanism: the
        # overwrite failed, so the object still has to be exactly what it was.
        if [ "$seen" = v1 ]; then
            log "$name: pass, the failed overwrite left v1 intact"
        else
            log "$name: FAIL a failed overwrite left the object as $seen"
            TORN_FAILURES=$(( TORN_FAILURES + 1 ))
        fi
        TORN_CASES=$(( TORN_CASES + 1 ))
        TORN_KEY="$key"
    }

    # A data shard, where the mixture is served straight back: the reader takes
    # the data shards in order and joins them, so an object whose shards
    # disagree reads as one generation's bytes followed by another's.
    freeze_and_overwrite data-shard data

    # The parity shard, which is the quieter half of the same defect. Both data
    # shards take the new write and only parity is left behind, so an ordinary
    # GET returns the object the failed PUT was not supposed to store, and the
    # parity that is meant to rebuild it belongs to the generation before.
    freeze_and_overwrite parity-shard parity
    PARITY_KEY="$TORN_KEY"

    # What that stale parity is worth, which a healthy read never asks. One
    # data shard's host is stopped so the read has to reconstruct, and the
    # parity it reconstructs from is the older generation's.
    RECON_HOST="$(shard_host "$CONFIG_FILE" "$BUCKET" "$PARITY_KEY" data)"
    RECON_GATE="$(survivor_gate "$CONFIG_FILE" "$RECON_HOST")"
    RECON_PID="$(cat "$PID_DIR/host-${RECON_HOST}.pid")"
    RECON_GOT="$WORK_DIR/got-reconstructed.json"

    warm_gate "$RECON_GATE" "$BUCKET" "$PARITY_KEY" reconstruction \
        || fail "the read gate never recovered from its own freeze, so reconstruction is untestable"

    log "reconstruction: stopping host $RECON_HOST to force $PARITY_KEY to rebuild from parity"
    kill -STOP "$RECON_PID"
    RECON_RC=0
    aws_s3 "$RECON_GATE" --cli-connect-timeout 10 --cli-read-timeout 120 \
        s3 cp "s3://$BUCKET/$PARITY_KEY" "$RECON_GOT" --only-show-errors 2>>"$EVENTS" || RECON_RC=$?
    kill -CONT "$RECON_PID"

    if [ "$RECON_RC" -ne 0 ]; then
        log "reconstruction: GET failed with $RECON_RC, so the object is unreadable one node down"
        TORN_FAILURES=$(( TORN_FAILURES + 1 ))
    else
        cp "$RECON_GOT" "$RUN_DIR/torn-overwrite-reconstructed.json"
        RECON_SEEN="$(generation_of "$RECON_GOT")"
        if [ "$RECON_SEEN" = v1 ]; then
            log "reconstruction: pass, rebuilt v1 from parity"
        else
            log "reconstruction: FAIL rebuilt $RECON_SEEN from parity"
            TORN_FAILURES=$(( TORN_FAILURES + 1 ))
        fi
    fi
    TORN_CASES=$(( TORN_CASES + 1 ))

    # Same reason as each case above: the freeze scenario runs next and may
    # write through this host.
    RECON_THAWED="$(gate_of "$CONFIG_FILE" "$RECON_HOST")"
    if [ -n "$RECON_THAWED" ]; then
        warm_gate "$RECON_THAWED" "$BUCKET" "$TORN_SENTINEL" reconstruction \
            || fail "reconstruction: the thawed host's gate never served again"
    else
        sleep 10
    fi

    log "raft state after the scenario"
    meta_status "${META_ALL[@]}" | tee -a "$EVENTS"

    aws_s3 "$FIRST_GATE" s3 rb "s3://$BUCKET" --force >/dev/null 2>&1 || true

    if [ "$TORN_FAILURES" -eq 0 ]; then
        log "torn-overwrite: passed $TORN_CASES assertions"
    else
        log "torn-overwrite: FAILED $TORN_FAILURES of $TORN_CASES assertions"
    fi
}

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = torn-overwrite ]; then
    run_torn_overwrite

    # Asked for on its own, the scenario is the whole run and its result is the
    # exit status. Otherwise it is one part of a longer run and the verdict
    # waits until the end, so a red torn-overwrite does not cost the freeze
    # coverage.
    if [ "$SCENARIO" = torn-overwrite ]; then
        echo "Stress results: $RUN_DIR"
        [ "$TORN_FAILURES" -eq 0 ] \
            || fail "torn-overwrite failed $TORN_FAILURES of $TORN_CASES assertions"
        exit 0
    fi

    # The freeze test needs every shard node, and the scenario above stopped
    # two hosts and continued them. Proving the cluster is whole again here
    # keeps a leftover from it out of the freeze test's own assertions.
    log "round trip after torn-overwrite, before the freeze test"
    round_trip "https://$(gate_endpoints "$CONFIG_FILE" | head -1)" post-torn \
        || fail "the cluster did not take writes after the torn-overwrite scenario"
fi

# --- Scenario: stale-shard ---
#
# torn-overwrite asks the question on two objects and one overwrite each. This
# asks it at width and after the fault has cleared: one host is frozen for a
# whole batch of concurrent overwrites, thawed, and then every object is read
# back. A generation that survived on two objects and not on the other ten is
# the shape a two-object test misses.
#
# The assertion is not "everything is v1". It is that every object reads back
# as exactly the generation its own PUT reported, which is what makes this
# scenario outlive the phase it was written in: today a write with a shard node
# down fails and the answer is v1 for all of them, and once degraded writes
# land the answer becomes v2 for the ones that were accepted. Either way a
# spliced object, or a v2 the client was told had failed, is a failure.
#
# It is read four times over. Once with the cluster whole, which takes the data
# shards straight, and then once with each of the three other hosts stopped in
# turn. With three shards spread over three of four hosts, stopping any single
# peer of the thawed host forces its own shard to be read and the missing one
# rebuilt from parity — so the sweep is what reaches the shards a healthy read
# never touches, and a stale one hiding in parity is only ever found there.
STALE_FAILURES=0
STALE_CASES=0

run_stale_shard() {
    BUCKET="stress-stale-${RUN_ID}"
    LINES="${STRESS_STALE_LINES:-2048}"
    V1="$WORK_DIR/stale-v1.json"
    V2="$WORK_DIR/stale-v2.json"
    GOT="$WORK_DIR/stale-got.json"

    make_state v1 "$V1" "$LINES"
    make_state v2 "$V2" "$LINES"
    [ "$(wc -c < "$V1")" -eq "$(wc -c < "$V2")" ] \
        || fail "the two generations differ in length, which is not the overwrite under test"

    STALE_FAILURES=0
    STALE_CASES=0

    local keys=() key i
    for i in $(seq 1 "$STALE_KEYS"); do
        keys+=("$(printf 'state-stale-%03d.json' "$i")")
    done

    # expect_dir records what each PUT reported, one file per key, because the
    # overwrites run concurrently and a subshell cannot write back into an array.
    local expect_dir="$WORK_DIR/stale-expect"
    mkdir -p "$expect_dir"

    local first_gate
    first_gate="https://$(gate_endpoints "$CONFIG_FILE" | head -1)"
    aws_s3 "$first_gate" s3 mb "s3://$BUCKET" >/dev/null

    # The host to freeze is any host, but how much of the corpus it actually
    # holds is counted rather than assumed: freezing a host that carries no
    # shard of any key would inject no fault and still report a pass.
    local frozen on_frozen=0
    frozen="$(parse_hosts "$CONFIG_FILE" | awk 'NR == 1 { print $1 }')"
    for key in "${keys[@]}"; do
        if "$SHARD_PROBE" -config "$CONFIG_FILE" -bucket "$BUCKET" -key "$key" \
            | awk -v h="host=$frozen" '$4 == h { found = 1 } END { exit !found }'; then
            on_frozen=$(( on_frozen + 1 ))
        fi
    done
    [ "$on_frozen" -gt 0 ] \
        || fail "no key in the corpus places a shard on host $frozen, so freezing it proves nothing"
    log "stale-shard: $on_frozen of $STALE_KEYS keys hold a shard on host $frozen"

    for key in "${keys[@]}"; do
        aws_s3 "$first_gate" s3api put-object --bucket "$BUCKET" --key "$key" --body "$V1" >/dev/null
        echo v1 > "$expect_dir/$key"
    done
    log "stale-shard: $STALE_KEYS objects of $(wc -c < "$V1") bytes stored as v1"

    local gate pid p pids=()
    gate="$(survivor_gate "$CONFIG_FILE" "$frozen")"
    [ -n "$gate" ] || fail "no gate survives stopping host $frozen"
    pid="$(cat "$PID_DIR/host-${frozen}.pid")"
    kill -0 "$pid" 2>/dev/null || fail "host $frozen is not running"

    # Concurrently, so the freeze window is one write's worth of timeout rather
    # than one per key. It is also the more honest shape: a host does not go
    # away between requests, it goes away during all of them.
    kill -STOP "$pid"
    log "stale-shard: SIGSTOP host $frozen, overwriting all $STALE_KEYS objects with v2 through $gate"
    for key in "${keys[@]}"; do
        (
            if aws_s3 "$gate" --cli-connect-timeout 10 --cli-read-timeout 180 \
                s3api put-object --bucket "$BUCKET" --key "$key" --body "$V2" \
                >/dev/null 2>>"$RUN_DIR/stale-shard-puts.txt"; then
                echo v2 > "$expect_dir/$key"
            fi
        ) &
        pids+=("$!")
    done
    for p in "${pids[@]}"; do wait "$p" || true; done
    kill -CONT "$pid"

    local accepted=0
    for key in "${keys[@]}"; do
        if [ "$(cat "$expect_dir/$key")" = v2 ]; then accepted=$(( accepted + 1 )); fi
    done
    log "stale-shard: SIGCONT host $frozen; $accepted of $STALE_KEYS overwrites were accepted"

    # Long enough for the thawed host to answer again, so the reads below are
    # of the cluster's settled state rather than racing the thaw.
    sleep 15

    # check_all reads every key through one gate and holds each to the
    # generation its own PUT reported.
    check_all() {
        local read_gate="$1" label="$2" seen bad=0
        for key in "${keys[@]}"; do
            if ! aws_s3 "$read_gate" --cli-connect-timeout 10 --cli-read-timeout 120 \
                s3 cp "s3://$BUCKET/$key" "$GOT" --only-show-errors 2>>"$EVENTS"; then
                log "stale-shard: $label FAIL GET errored for $key"
                bad=$(( bad + 1 ))
                continue
            fi
            seen="$(generation_of "$GOT")"
            if [ "$seen" != "$(cat "$expect_dir/$key")" ]; then
                log "stale-shard: $label FAIL $key is $seen, but its PUT reported $(cat "$expect_dir/$key")"
                cp "$GOT" "$RUN_DIR/stale-shard-${label}-${key}"
                bad=$(( bad + 1 ))
            fi
        done
        STALE_CASES=$(( STALE_CASES + ${#keys[@]} ))
        if [ "$bad" -eq 0 ]; then
            log "stale-shard: $label pass, all ${#keys[@]} objects match what their PUT reported"
        else
            STALE_FAILURES=$(( STALE_FAILURES + bad ))
        fi
    }

    warm_gate "$first_gate" "$BUCKET" "${keys[0]}" stale-shard \
        || fail "no gate served after the thaw, so nothing below can be attributed"
    check_all "$first_gate" whole

    # Each of the thawed host's peers in turn, which is what forces its own
    # shards to be read and the missing one rebuilt from parity.
    local other opid ogate
    for other in $(parse_hosts "$CONFIG_FILE" | awk -v h="$frozen" '$1 != h { print $1 }'); do
        opid="$(cat "$PID_DIR/host-${other}.pid")"
        ogate="$(survivor_gate "$CONFIG_FILE" "$other")"
        warm_gate "$ogate" "$BUCKET" "${keys[0]}" "host-${other}-down" \
            || fail "the read gate did not serve before host $other was stopped"
        log "stale-shard: stopping host $other so every object rebuilds, reading through $ogate"
        kill -STOP "$opid"
        check_all "$ogate" "host-${other}-down"
        kill -CONT "$opid"
        sleep 10
    done

    aws_s3 "$first_gate" s3 rb "s3://$BUCKET" --force >/dev/null 2>&1 || true

    if [ "$STALE_FAILURES" -eq 0 ]; then
        log "stale-shard: passed $STALE_CASES assertions"
    else
        log "stale-shard: FAILED $STALE_FAILURES of $STALE_CASES assertions"
    fi
}

if [ "$SCENARIO" = all ] || [ "$SCENARIO" = stale-shard ]; then
    run_stale_shard

    if [ "$SCENARIO" = stale-shard ]; then
        echo "Stress results: $RUN_DIR"
        [ "$STALE_FAILURES" -eq 0 ] \
            || fail "stale-shard failed $STALE_FAILURES of $STALE_CASES assertions"
        exit 0
    fi

    log "round trip after stale-shard, before the freeze test"
    round_trip "https://$(gate_endpoints "$CONFIG_FILE" | head -1)" post-stale \
        || fail "the cluster did not take writes after the stale-shard scenario"
fi

# --- Topology ---
#
# Which host raft elects varies per run, so "leader" and "follower" are
# resolved from the cluster rather than fixed in the profile. Naming the role
# is the only way to test either case on purpose instead of one run in four by
# chance, and a fixed host id would make this a coin toss.

case "${STRESS_HOST:-follower}" in
    leader|follower)
        leader_node="$(meta_status "${META_ALL[@]}" | awk '/is_leader=true/ {sub(/^node=/, "", $1); print $1; exit}')"
        [ -n "$leader_node" ] || fail "no replica reports itself leader"
        leader_host="$(meta_nodes "$CONFIG_FILE" | awk -v n="$leader_node" '$2 == n {print $1; exit}')"
        if [ "${STRESS_HOST:-follower}" = leader ]; then
            FROZEN_HOST="$leader_host"
        else
            # Any host with a meta replica that is not the leader's, so the
            # frozen replica is one that has to catch up rather than one the
            # cluster must replace.
            FROZEN_HOST="$(meta_nodes "$CONFIG_FILE" | awk -v h="$leader_host" '$1 != h {print $1; exit}')"
            [ -n "$FROZEN_HOST" ] || fail "every meta replica is on the leader's host"
        fi
        log "leader is meta node $leader_node on host $leader_host; freezing host $FROZEN_HOST"
        ;;
    *)
        FROZEN_HOST="$STRESS_HOST"
        ;;
esac

parse_hosts "$CONFIG_FILE" | awk -v h="$FROZEN_HOST" '$1 == h {found = 1} END {exit !found}' \
    || fail "host $FROZEN_HOST is not in $CONFIG_NAME"

mapfile -t SURVIVOR_META < <(meta_nodes "$CONFIG_FILE" | awk -v h="$FROZEN_HOST" '$1 != h {print $2}')
FROZEN_META="$(meta_nodes "$CONFIG_FILE" | awk -v h="$FROZEN_HOST" '$1 == h {print $2; exit}')"
[ -n "$FROZEN_META" ] || fail "host $FROZEN_HOST runs no meta node, so freezing it proves nothing"

# A frozen host must leave a majority behind, or the stall under test is
# ordinary loss of quorum rather than a replica failing to rejoin one.
[ "${#SURVIVOR_META[@]}" -gt $(( ${#META_ALL[@]} / 2 )) ] \
    || fail "freezing host $FROZEN_HOST leaves ${#SURVIVOR_META[@]} of ${#META_ALL[@]} replicas, which is not a quorum"

FROZEN_GATE="$(parse_hosts "$CONFIG_FILE" | awk -v h="$FROZEN_HOST" '$1 == h && $3 != "" {print $2 ":" $3}')"
[ -n "$FROZEN_GATE" ] || fail "host $FROZEN_HOST runs no gate"
SURVIVOR_GATES="$(parse_hosts "$CONFIG_FILE" | awk -v h="$FROZEN_HOST" '$1 != h && $3 != "" {print $2 ":" $3}')"
[ -n "$SURVIVOR_GATES" ] || fail "no gate survives freezing host $FROZEN_HOST"
SURVIVOR_LIST="$(echo "$SURVIVOR_GATES" | paste -sd,)"
SURVIVOR_ENDPOINT="https://$(echo "$SURVIVOR_GATES" | head -1)"

FROZEN_PID="$(cat "$PID_DIR/host-${FROZEN_HOST}.pid")"
kill -0 "$FROZEN_PID" 2>/dev/null || fail "host $FROZEN_HOST is not running"
log "freezing host $FROZEN_HOST (meta node $FROZEN_META), survivors $SURVIVOR_LIST"

log "baseline round trip through the host about to be frozen"
round_trip "https://$FROZEN_GATE" baseline || fail "baseline round trip failed"

# --- Load ---
#
# Warp seeds its corpus with writes, which need every shard node, so the
# prepare phase has to finish before anything is frozen. Object count is
# polled rather than the log scraped, so the wait turns on the state of the
# cluster rather than on Warp's output format.

GET_BUCKET="warp-stress-get-${RUN_ID}"
log "starting Warp GET load over $SURVIVOR_LIST"
"$WARP" get \
    --host="$SURVIVOR_LIST" --tls --insecure --region="$REGION" \
    --access-key="$ACCESS_KEY" --secret-key="$SECRET_KEY" \
    --objects="$OBJECTS" --obj.size="$OBJ_SIZE" \
    --concurrent="$CONCURRENT" \
    --duration="$(( FREEZE_SECONDS + 60 ))s" \
    --bucket="$GET_BUCKET" --benchdata="$RUN_DIR/get" \
    --no-color --noclear --full > "$WARP_LOG" 2>&1 &
WARP_PID=$!

# corpus_count prints how many objects are in a bucket. Warp creates its bucket
# only once prepare starts, so NoSuchBucket counts as zero; any other listing
# failure is returned, with the CLI's error kept in $RUN_DIR/corpus-ls.err.
corpus_count() {
    local listing err="$RUN_DIR/corpus-ls.err" rc=0
    listing="$(aws_s3 "$1" s3 ls "s3://$2/" --recursive 2>"$err")" || rc=$?
    if [ "$rc" -ne 0 ]; then
        grep -q 'NoSuchBucket' "$err" || return "$rc"
        listing=""
    fi
    if [ -z "$listing" ]; then echo 0; else printf '%s\n' "$listing" | wc -l; fi
}

log "waiting for the Warp corpus to be written"
deadline=$(( $(date +%s) + 300 ))
while :; do
    count="$(corpus_count "$SURVIVOR_ENDPOINT" "$GET_BUCKET")" \
        || fail "listing the Warp corpus failed; see $RUN_DIR/corpus-ls.err"
    [ "$count" -ge "$OBJECTS" ] && break
    kill -0 "$WARP_PID" 2>/dev/null || fail "Warp exited during prepare; see $WARP_LOG"
    [ "$(date +%s)" -lt "$deadline" ] || fail "Warp corpus not ready after 300s"
    sleep 2
done
log "corpus ready ($count objects)"

# --- Freeze ---

# Where the frozen replica's log stood going in. The rejoin assertion is only
# worth making if the cluster commits past this while it is away.
FROZEN_BEFORE="$(applied_index "$FROZEN_META")"

log "SIGSTOP host $FROZEN_HOST (pid $FROZEN_PID) for ${FREEZE_SECONDS}s, applied=${FROZEN_BEFORE:-unknown}"
kill -STOP "$FROZEN_PID"
FREEZE_START="$(date +%s)"

# Reads survive because RS(2,1) reconstructs from parity, so losing one of the
# four shard nodes still leaves every object readable. Writes do not: the
# write path fails on any shard error and placement spreads over all four
# nodes, so PUTs are neither issued nor asserted while a host is frozen.
sleep 5
log "raft state during freeze"
meta_status "${META_ALL[@]}" | tee -a "$EVENTS"

leader_seen="$(meta_status "${SURVIVOR_META[@]}" | grep -c 'is_leader=true' || true)"
[ "$leader_seen" -ge 1 ] || fail "survivors elected no leader while host $FROZEN_HOST was frozen"
log "survivors hold a leader with the frozen host out"

# Bucket creates are meta writes with no shard of their own, so they commit
# with one voter absent where an object write would not. They are what gives
# the frozen replica something to catch up on, and a run without them proves
# only that a replica which never fell behind can answer.
frozen_writes=0
while [ $(( $(date +%s) - FREEZE_START )) -lt "$FREEZE_SECONDS" ]; do
    kill -0 "$WARP_PID" 2>/dev/null || fail "Warp exited while a host was frozen; see $WARP_LOG"
    frozen_writes=$(( frozen_writes + 1 ))
    aws_s3 "$SURVIVOR_ENDPOINT" --cli-connect-timeout 10 --cli-read-timeout 30 \
        s3 mb "s3://stress-frozen-${frozen_writes}-${RUN_ID}" >/dev/null \
        || fail "a survivor gate refused a meta write while host $FROZEN_HOST was frozen"
    sleep 5
done
log "$frozen_writes meta writes committed with host $FROZEN_HOST frozen"

# Bounded on purpose: a gate that answers eventually is still a gate that
# stopped serving, so the assertion is a deadline rather than an error code.
aws_s3 "$SURVIVOR_ENDPOINT" --cli-connect-timeout 10 --cli-read-timeout 30 \
    s3 ls "s3://$GET_BUCKET/" --recursive >/dev/null \
    || fail "a survivor gate stopped serving while host $FROZEN_HOST was frozen"
log "survivors still serving after ${FREEZE_SECONDS}s frozen"

# --- Thaw ---
#
# The catch-up target is a survivor's applied index at the moment of thaw, so
# the assertion is that the replica reached what the cluster had committed
# without it, rather than merely that it started answering again.

TARGET="$(applied_index "${SURVIVOR_META[0]}")"
[ -n "$TARGET" ] || fail "no survivor reported an applied index to catch up to"
[ -n "$FROZEN_BEFORE" ] || fail "the frozen replica reported no applied index before the freeze"

# A replica that was never behind rejoins trivially, so a run where the log
# did not move is reported as inconclusive rather than passed.
[ "$TARGET" -gt "$FROZEN_BEFORE" ] \
    || fail "the cluster committed nothing while host $FROZEN_HOST was frozen (applied stayed at $TARGET), so catching up proves nothing"

log "SIGCONT host $FROZEN_HOST, catch-up target applied=$TARGET (was $FROZEN_BEFORE)"
kill -CONT "$FROZEN_PID"
THAW_START="$(date +%s)"

rejoined=false
deadline=$(( THAW_START + REJOIN_SECONDS ))
while [ "$(date +%s)" -lt "$deadline" ]; do
    line="$(meta_status "$FROZEN_META" | grep "^node=$FROZEN_META " || true)"
    applied="$(echo "$line" | awk '{for (i = 1; i <= NF; i++) if ($i ~ /^applied=/) { sub(/^applied=/, "", $i); print $i }}')"
    if [ -n "$applied" ] && [ -n "$TARGET" ] && [ "$applied" -ge "$TARGET" ] \
        && ! echo "$line" | grep -q 'leader=""'; then
        rejoined=true
        REJOIN_SECS=$(( $(date +%s) - THAW_START ))
        log "rejoined after ${REJOIN_SECS}s: $line"
        break
    fi
    sleep 2
done
[ "$rejoined" = true ] || fail "host $FROZEN_HOST did not rejoin within ${REJOIN_SECONDS}s: $(meta_status "$FROZEN_META")"

# Writes are the proof the whole cluster is back: they need every shard node,
# so one still-absent host fails this where a read would not.
log "round trip through the thawed gate"
round_trip "https://$FROZEN_GATE" rejoined || fail "thawed host does not take writes"

log "final raft state"
meta_status "${META_ALL[@]}" | tee -a "$EVENTS"

# --- Load result ---

set +e
wait "$WARP_PID"
warp_status=$?
set -e
WARP_PID=""
if [ "$warp_status" -ne 0 ] || grep -q 'warp: <ERROR>' "$WARP_LOG"; then
    fail "Warp reported errors under load; see $WARP_LOG"
fi
log "Warp completed with no errors"

"$WARP" analyze --no-color --analyze.v \
    "$(find "$RUN_DIR" -maxdepth 1 -type f \( -name 'get.json.zst' -o -name 'get.csv.zst' \) -print -quit)" \
    > "$RUN_DIR/get-latency.txt" 2>/dev/null || true

{
    echo "Predastore end-to-end stress run"
    echo "==============================="
    echo
    echo "date_utc=$STAMP"
    echo "predastore_sha=$(git -C "$REPO_DIR" rev-parse HEAD)"
    echo "go_version=$(go version)"
    echo "warp_version=$($WARP --version 2>&1 | head -n 1)"
    echo "host=$(hostname)"
    echo
    echo "config=$CONFIG_NAME"
    echo "frozen_host=$FROZEN_HOST"
    echo "frozen_meta_node=$FROZEN_META"
    echo "survivor_gates=$SURVIVOR_LIST"
    echo "freeze_seconds=$FREEZE_SECONDS"
    echo "rejoin_seconds=${REJOIN_SECS:-unknown}"
    echo "rejoin_deadline=$REJOIN_SECONDS"
    echo "applied_before_freeze=$FROZEN_BEFORE"
    echo "applied_catch_up_target=$TARGET"
    echo "objects=$OBJECTS"
    echo "object_size=$OBJ_SIZE"
    echo "concurrent=$CONCURRENT"
    echo "port_offset=$PORT_OFFSET"
    echo
    echo "Assertions"
    echo "----------"
    echo "survivors_elected_leader=pass"
    echo "survivors_served_while_frozen=pass"
    echo "meta_writes_while_frozen=$frozen_writes"
    echo "frozen_replica_caught_up=pass"
    echo "thawed_host_took_writes=pass"
    echo "warp_error_free=pass"
    if [ "$REPAIR_CASES" -eq 0 ]; then
        echo "repair=skipped"
    elif [ "$REPAIR_FAILURES" -eq 0 ]; then
        echo "repair=pass"
    else
        echo "repair=fail ($REPAIR_FAILURES of $REPAIR_CASES)"
    fi
    if [ "$HANDOFF_CASES" -eq 0 ]; then
        echo "handoff=skipped"
    elif [ "$HANDOFF_FAILURES" -eq 0 ]; then
        echo "handoff=pass"
    else
        echo "handoff=fail ($HANDOFF_FAILURES of $HANDOFF_CASES)"
    fi
    if [ "$ACKED_CASES" -eq 0 ]; then
        echo "acked_readback=skipped"
    elif [ "$ACKED_FAILURES" -eq 0 ]; then
        echo "acked_readback=pass"
    else
        echo "acked_readback=fail ($ACKED_FAILURES of $ACKED_CASES)"
    fi
    if [ "$TORN_CASES" -eq 0 ]; then
        echo "torn_overwrite=skipped"
    elif [ "$TORN_FAILURES" -eq 0 ]; then
        echo "torn_overwrite=pass"
    else
        echo "torn_overwrite=fail ($TORN_FAILURES of $TORN_CASES)"
    fi
    if [ "$CPUT_CASES" -eq 0 ]; then
        echo "concurrent_put=skipped"
    elif [ "$CPUT_FAILURES" -eq 0 ]; then
        echo "concurrent_put=pass"
    else
        echo "concurrent_put=fail ($CPUT_FAILURES of $CPUT_CASES)"
    fi
    if [ "$RECLAIM_CASES" -eq 0 ]; then
        echo "retained_reclaim=skipped"
    elif [ "$RECLAIM_FAILURES" -eq 0 ]; then
        echo "retained_reclaim=pass"
    else
        echo "retained_reclaim=fail ($RECLAIM_FAILURES of $RECLAIM_CASES)"
    fi
    if [ "$STALE_CASES" -eq 0 ]; then
        echo "stale_shard=skipped"
    elif [ "$STALE_FAILURES" -eq 0 ]; then
        echo "stale_shard=pass"
    else
        echo "stale_shard=fail ($STALE_FAILURES of $STALE_CASES)"
    fi
    if [ "$LM_CASES" -eq 0 ]; then
        echo "last_modified=skipped"
    elif [ "$LM_FAILURES" -eq 0 ]; then
        echo "last_modified=pass"
    else
        echo "last_modified=fail ($LM_FAILURES of $LM_CASES)"
    fi
    if [ "$NODE_CASES" -eq 0 ]; then
        echo "node_recovery=skipped"
    elif [ "$NODE_FAILURES" -eq 0 ]; then
        echo "node_recovery=pass"
    else
        echo "node_recovery=fail ($NODE_FAILURES of $NODE_CASES)"
    fi
    if [ "$MP_CASES" -eq 0 ]; then
        echo "multipart_upload=skipped"
    elif [ "$MP_FAILURES" -eq 0 ]; then
        if [ "$MP_SKIPPED" -gt 0 ]; then
            echo "multipart_upload=pass ($MP_SKIPPED size(s) skipped for disk)"
        else
            echo "multipart_upload=pass"
        fi
    else
        echo "multipart_upload=fail ($MP_FAILURES of $MP_CASES)"
    fi
    if [ "$PARTIAL_CASES" -eq 0 ]; then
        echo "partial_put=skipped"
    elif [ "$PARTIAL_FAILURES" -eq 0 ]; then
        echo "partial_put=pass"
    else
        echo "partial_put=fail ($PARTIAL_FAILURES of $PARTIAL_CASES)"
    fi
    if [ "$LARGE_CASES" -eq 0 ]; then
        echo "large_object=skipped"
    elif [ "$LARGE_FAILURES" -eq 0 ]; then
        if [ "$LARGE_SKIPPED" -gt 0 ]; then
            echo "large_object=pass ($LARGE_SKIPPED size(s) skipped for disk)"
        else
            echo "large_object=pass"
        fi
    else
        echo "large_object=fail ($LARGE_FAILURES of $LARGE_CASES)"
    fi
    echo
    echo "Timeline"
    echo "--------"
    cat "$EVENTS"
} > "$RUN_DIR/run-info.txt"

echo "Stress results: $RUN_DIR"

# Held to the end so the freeze test ran and reported. The run is red either
# way: an overwrite that failed and did not leave the object alone is data loss
# on the ordinary write path, which is not a lesser result than a host that did
# not rejoin.
[ "$TORN_FAILURES" -eq 0 ] \
    || fail "torn-overwrite failed $TORN_FAILURES of $TORN_CASES assertions"
[ "$STALE_FAILURES" -eq 0 ] \
    || fail "stale-shard failed $STALE_FAILURES of $STALE_CASES assertions"
[ "$ACKED_FAILURES" -eq 0 ] \
    || fail "acked-readback failed $ACKED_FAILURES of $ACKED_CASES assertions"
[ "$REPAIR_FAILURES" -eq 0 ] \
    || fail "repair failed $REPAIR_FAILURES of $REPAIR_CASES assertions"
[ "$HANDOFF_FAILURES" -eq 0 ] \
    || fail "handoff failed $HANDOFF_FAILURES of $HANDOFF_CASES assertions"
[ "$LARGE_FAILURES" -eq 0 ] \
    || fail "large-object failed $LARGE_FAILURES of $LARGE_CASES assertions"
[ "$LM_FAILURES" -eq 0 ] \
    || fail "last-modified failed $LM_FAILURES of $LM_CASES assertions"
[ "$CPUT_FAILURES" -eq 0 ] \
    || fail "concurrent-put failed $CPUT_FAILURES of $CPUT_CASES assertions"
[ "$RECLAIM_FAILURES" -eq 0 ] \
    || fail "retained-reclaim failed $RECLAIM_FAILURES of $RECLAIM_CASES assertions"
[ "$NODE_FAILURES" -eq 0 ] \
    || fail "node recovery failed $NODE_FAILURES of $NODE_CASES assertions"
[ "$MP_FAILURES" -eq 0 ] \
    || fail "multipart-upload failed $MP_FAILURES of $MP_CASES assertions"
[ "$PARTIAL_FAILURES" -eq 0 ] \
    || fail "partial-put failed $PARTIAL_FAILURES of $PARTIAL_CASES assertions"
