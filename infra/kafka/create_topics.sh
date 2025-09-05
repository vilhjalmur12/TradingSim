#!/usr/bin/env bash
set -euo pipefail

# Resolve paths so we can call docker compose with -f from anywhere
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/infra/docker-compose.yaml"
DC="docker compose -f ${COMPOSE_FILE}"

BROKERS_IN_CONTAINER="localhost:9092"
ADMIN_READY_URL="http://localhost:9644/v1/status/ready"

echo "Waiting for Redpanda admin API to be ready..."
for i in $(seq 1 90); do
  if ${DC} exec -T redpanda sh -lc "curl -fsS ${ADMIN_READY_URL} >/dev/null 2>&1 || wget -qO- ${ADMIN_READY_URL} >/dev/null 2>&1"; then
    echo "Admin API is ready."
    break
  fi
  echo "  ... not ready yet (${i})"
  sleep 1
done

echo "Verifying broker via rpk..."
${DC} exec -T redpanda rpk cluster info --brokers "${BROKERS_IN_CONTAINER}" >/dev/null
echo "Broker OK."

TOPICS_COMPACT=("positions")
TOPICS_STD=("md.trades" "md.quotes" "md.bars-1s" "orders.in" "exec.reports" "pnl.stream" "risk.events")

topic_exists () {
  local name="$1"
  # rpk prints a table; first column is topic name. Extract and exact-match.
  ${DC} exec -T redpanda sh -lc "rpk topic list --brokers ${BROKERS_IN_CONTAINER} | awk 'NR>1{print \$1}' | grep -xq ${name}" >/dev/null 2>&1
}

create_topic () {
  local name="$1"; shift
  if topic_exists "$name"; then
    echo "Topic already exists: $name"
    return 0
  fi
  echo "Creating topic: $name"
  ${DC} exec -T redpanda rpk topic create "$name" \
    --brokers "${BROKERS_IN_CONTAINER}" --partitions 3 --replicas 1 "$@" >/dev/null
}

# compaction for positions
for t in "${TOPICS_COMPACT[@]}"; do
  create_topic "$t" -c cleanup.policy=compact
done

# standard policy for the rest
for t in "${TOPICS_STD[@]}"; do
  create_topic "$t"
done

echo "Current topics:"
${DC} exec -T redpanda rpk topic list --brokers "${BROKERS_IN_CONTAINER}" || true





