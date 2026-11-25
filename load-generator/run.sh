#!/usr/bin/env bash
# Runs one load scenario against the platform stack, then reports what the Gatling output does not show:
# the event-loop-blocked warnings of the services, and the setup of the run.
#
#   ./run.sh spread                              # many PRO customers (default)
#   ./run.sh hot -Drate=5000 -DdurationSeconds=180
#   ./run.sh refusal
#
# Scenarios: spread | hot | refusal. Every other argument goes to Maven as is (see src/test/java/.../Settings.java).
# The stack must be running: docker compose --profile apis up -d --build   (from the repository root)
set -euo pipefail

cd "$(dirname "$0")"
ROOT=$(cd .. && pwd)

SCENARIO=${1:-spread}
[ $# -gt 0 ] && shift
case "$SCENARIO" in
  spread) CLASS=SpreadSimulation ;;
  hot) CLASS=HotCustomerSimulation ;;
  refusal) CLASS=RefusalSimulation ;;
  *) echo "Unknown scenario '$SCENARIO': spread, hot or refusal" >&2; exit 2 ;;
esac

# The engine that runs the stack. Override with COMPOSE="docker compose"
if [ -z "${COMPOSE:-}" ]; then
  if command -v podman >/dev/null 2>&1; then COMPOSE="podman compose"; else COMPOSE="docker compose"; fi
fi

mkdir -p target
INFO=target/run-info-$SCENARIO.txt
{
  echo "date:        $(date -u +%FT%TZ)"
  echo "scenario:    $SCENARIO"
  echo "args:        $*"
  echo "machine:     $(nproc) CPU, $(awk '/MemTotal/ {printf "%.0f GB", $2/1048576}' /proc/meminfo), $(uname -sr)"
  echo "cpu model:   $(awk -F: '/model name/ {print $2; exit}' /proc/cpuinfo | sed 's/^ //')"
  echo "java:        $(java -version 2>&1 | head -1)"
  echo "engine:      $($COMPOSE version 2>/dev/null | head -1 || true)"
  echo "service:     customer-api-vertx $(git -C "$ROOT/customer-api-vertx" rev-parse --short HEAD 2>/dev/null || echo '?')"
  echo "platform:    $(git -C "$ROOT" rev-parse --short HEAD)"
} | tee "$INFO"

START=$(date -u +%FT%TZ)
set +e
mvn -B gatling:test -Dgatling.simulationClass="dev.portfolio.loadgen.$CLASS" "$@"
STATUS=$?
set -e

echo
echo "== Event-loop-blocked warnings since $START"
# Vert.x logs "Thread ... has been blocked for N ms, time limit is M ms" when a handler blocks an event loop
BLOCKED=$( (cd "$ROOT" && $COMPOSE --profile apis logs --since "$START" 2>&1) | grep -ci "has been blocked" || true)
echo "blocked warnings: $BLOCKED (target: 0)" | tee -a "$INFO"

echo
echo "Setup:    $INFO"
echo "Report:   $(ls -dt target/gatling/*/ 2>/dev/null | head -1)index.html"
exit $STATUS
