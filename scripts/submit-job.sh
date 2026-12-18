#!/usr/bin/env bash
# Submit fat-jar lên Flink standalone trong Docker (detached). In ra JobID.
# Restore từ savepoint/checkpoint: RESTORE_FROM=s3://flink/savepoints/savepoint-... ./scripts/submit-job.sh
set -euo pipefail
cd "$(dirname "$0")/.."

JAR=/opt/jobs/flink-poc-job.jar
[[ -f build/libs/flink-poc-job.jar ]] || ./gradlew -q shadowJar

RUN_OPTS=(-d)
[[ -n "${RESTORE_FROM:-}" ]] && RUN_OPTS+=(-s "$RESTORE_FROM")

docker compose exec -T jobmanager flink run "${RUN_OPTS[@]}" "$JAR" \
  --bootstrap-servers redpanda:9092 "$@"
