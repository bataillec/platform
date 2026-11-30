#!/usr/bin/env bash
# Feeds usage.raw.v1 with a known mix of valid, duplicate and malformed records, then checks what data-stream-normalizer
# wrote to usage.recorded.v1 and the dead-letter topic. Exit code 1 when the counts differ from the expected ones.
#
#   ./run-usage.sh                                  # 100 000 records at 5000/s
#   ./run-usage.sh -Drate=20000 -Drecords=1000000
#
# The stack must be running: docker compose --profile streaming up -d   (from the repository root)
# Every other argument goes to Maven as a system property (see src/test/java/.../usage/UsageFeed.java).
set -euo pipefail
cd "$(dirname "$0")"
mvn -B -q test-compile
mvn -B -q exec:java -Dexec.classpathScope=test -Dexec.mainClass=dev.portfolio.loadgen.usage.UsageFeed "$@"
