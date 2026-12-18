#!/usr/bin/env bash
# Submit Flink CDC pipeline YAML lên Flink trong Docker (chạy flink-cdc.sh trong container jobmanager).
# Dùng:   ./scripts/submit-pipeline.sh pipelines/oracle-sync.yaml
# Restore: RESTORE_FROM=s3://flink/savepoints/savepoint-... ./scripts/submit-pipeline.sh pipelines/oracle-sync.yaml
set -euo pipefail
cd "$(dirname "$0")/.."

PIPELINE=${1:?usage: $0 pipelines/<file>.yaml}
shift
[[ -f build/cdc-lib/flink-cdc-pipeline-connector-oracle-sync.jar ]] || ./gradlew -q cdcConnectorJar

# Pipeline CDC dùng custom partitioner (theo bảng/khoá): không tương thích unaligned checkpoint của cluster.
ARGS=(--flink-home /opt/flink -Dexecution.checkpointing.unaligned.enabled=false)
[[ -n "${RESTORE_FROM:-}" ]] && ARGS+=(--from-savepoint "$RESTORE_FROM")

docker compose exec -T jobmanager /opt/flink-cdc/bin/flink-cdc.sh \
  "/opt/flink-cdc/pipelines/$(basename "$PIPELINE")" "${ARGS[@]}" "$@"
