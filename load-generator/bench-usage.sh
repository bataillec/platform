#!/usr/bin/env bash
# Benchmark of data-stream-normalizer (M6). Runs in its own compose project (dsnbench), so the volumes of the normal
# stack are left alone, but it needs the same ports: stop the normal stack first.
#
#   NORMALIZER_TAG=bench ./bench-usage.sh up            # fresh stack (deletes the previous dsnbench volumes)
#   NORMALIZER_TAG=bench ./bench-usage.sh drain         # pre-fill with the service stopped, restart it (cold dedup filter)
#   NORMALIZER_TAG=bench ./bench-usage.sh warm-drain    # pre-fill with the service paused (the filter is kept)
#   NORMALIZER_TAG=bench ./bench-usage.sh feed -Dphases=4000:60,20000:60,4000:60
#   NORMALIZER_TAG=bench ./bench-usage.sh down
#
# NORMALIZER_TAG names the image (default of the compose file: main). Other arguments go to run-usage.sh.
# After each run: the output of the feed, then the heap seen in the GC log, the peak memory of the process and the
# warnings of the service during the run. The dedup filter is warm 10 minutes after the first record of a partition.
set -euo pipefail
cd "$(dirname "$0")"
# decimal points in the numbers, whatever the locale of the machine
export LC_ALL=C PODMAN_COMPOSE_WARNING_LOGS=false

engine=$(command -v podman || command -v docker)
compose=("$engine" compose -p dsnbench -f ../docker-compose.yml -f normalizer-bench.compose.yml --profile streaming)
export NORMALIZER_CSV_DIR=$PWD/target/bench-csv
records=${RECORDS:-1000000}

container() { "${compose[@]}" ps -a -q normalizer 2>/dev/null; }

summary() {
  local since=$1 log
  log=$("$engine" logs --since "$since" "$(container)" 2>&1)
  # GC lines look like: [12.3s] GC(4) Pause Young (...) 120M->45M(256M) 3.2ms
  grep -E 'GC\([0-9]+\) Pause' <<<"$log" | awk '
    match($0, /[0-9]+M->[0-9]+M\([0-9]+M\) [0-9.]+ms/) {
      split(substr($0, RSTART, RLENGTH), v, /M->|M\(|M\) |ms/)
      if (v[1] > before) before = v[1]; if (v[2] > after) after = v[2]; if (v[3] > heap) heap = v[3]
      if (v[4] > pause) pause = v[4]; total += v[4]; n++
      if (/Pause Full/) full++
    }
    END { printf "gc: %d pauses (%d full), heap used up to %d MB, up to %d MB after a collection, committed up to %d MB, longest pause %.0f ms, total %.1f s\n", n, full, before, after, heap, pause, total / 1000 }'
  local pid
  pid=$("$engine" inspect -f '{{.State.Pid}}' "$(container)")
  echo "process: $(grep -E 'VmHWM' "/proc/$pid/status" | awk '{printf "peak resident memory %d MB", $2 / 1024}') (since its last start)"
  echo "service warnings and errors: $(grep -cE 'level=(WARN|ERROR)|OutOfMemoryError' <<<"$log" || true)"
}

run() {
  local since
  since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  ./run-usage.sh -DdrainTimeoutSeconds=600 "$@"
  summary "$since"
}

case ${1:?scenario: up, drain, warm-drain, feed or down} in
  up)
    "${compose[@]}" down -v
    mkdir -p "$NORMALIZER_CSV_DIR"
    "${compose[@]}" up -d postgres kafka kafka-init postgres-init normalizer-init normalizer
    ;;
  drain)
    shift
    "${compose[@]}" stop normalizer
    run -Drecords="$records" -Drate=0 -DafterSend="$engine start $(container)" "$@"
    ;;
  warm-drain)
    shift
    "$engine" pause "$(container)"
    run -Drecords="$records" -Drate=0 -DafterSend="$engine unpause $(container)" "$@"
    ;;
  feed)
    shift
    run "$@"
    ;;
  down)
    "${compose[@]}" down -v
    ;;
  *)
    echo "unknown scenario $1" >&2
    exit 2
    ;;
esac
