#!/usr/bin/env bash
# End-to-end: Redpanda + Flink standalone (Docker) -> submit job -> produce -> assert output.
# Dùng: ./gradlew integrationTest   (hoặc chạy trực tiếp sau khi ./gradlew shadowJar)
# KEEP_UP=1 để giữ cluster sau khi test xong.
set -euo pipefail
cd "$(dirname "$0")/.."

RUN_ID=$(date +%s)
IN="it-input-$RUN_ID"
OUT="it-output-$RUN_ID"
rpk() { docker compose exec -T redpanda rpk "$@"; }

cleanup() {
  [[ -n "${JOB_ID:-}" ]] && docker compose exec -T jobmanager flink cancel "$JOB_ID" >/dev/null 2>&1 || true
  rpk topic delete "$IN" "$OUT" >/dev/null 2>&1 || true
  [[ "${KEEP_UP:-0}" == "1" ]] || docker compose --profile flink down
}
trap cleanup EXIT

echo "==> Starting Redpanda + Flink"
docker compose --profile flink up -d --wait redpanda jobmanager taskmanager

echo "==> Waiting for TaskManager to register"
for _ in $(seq 1 30); do
  slots=$(curl -sf "localhost:${FLINK_UI_PORT:-8081}/overview" | grep -oE '"slots-total":[0-9]+' | cut -d: -f2 || true)
  [[ "${slots:-0}" -gt 0 ]] && break
  sleep 2
done
[[ "${slots:-0}" -gt 0 ]] || { echo "TaskManager not ready"; exit 1; }

rpk topic create "$IN" "$OUT" -p 1 >/dev/null

echo "==> Submitting job"
JOB_ID=$(./scripts/submit-job.sh --input-topic "$IN" --output-topic "$OUT" --group-id "it-$RUN_ID" \
  | grep -oE 'JobID [0-9a-f]{32}' | awk '{print $2}')
echo "    JobID=$JOB_ID"

printf '%s\n' "hello flink" "Hello Redpanda" "hello, FLINK!" | rpk topic produce "$IN" >/dev/null

echo "==> Waiting for output"
expected="flink=2 hello=3 redpanda=1"
for _ in $(seq 1 30); do
  # Giữ count mới nhất cho mỗi word (running count)
  actual=$(rpk topic consume "$OUT" -o :end -f '%k=%v\n' 2>/dev/null \
             | awk -F= '{last[$1]=$2} END {for (k in last) print k"="last[k]}' | sort | xargs)
  [[ "$actual" == "$expected" ]] && { echo "PASS: $actual"; exit 0; }
  sleep 2
done
echo "FAIL: expected [$expected] got [$actual]"
exit 1
