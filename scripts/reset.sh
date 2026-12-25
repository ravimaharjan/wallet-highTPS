#!/usr/bin/env bash
# Clean slate between runs: stop the apps, drop and recreate topics, flush Redis, re-seed the DB.
# Usage: scripts/reset.sh [ACCOUNTS] [BALANCE]
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile app stop transfer-api ledger-worker outbox-relay >/dev/null
for t in wallet.account-events wallet.commands wallet.credits wallet.txn-lifecycle wallet.commands.retry wallet.commands.dlq wallet.balances; do
  docker exec wallet-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --delete --topic "$t" 2>/dev/null || true
done
for g in "${WORKER_GROUP:-ledger-workers}" status-projector; do
  docker exec wallet-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --delete --group "$g" 2>/dev/null || true
done
sleep 3
docker compose up kafka-init --force-recreate
docker exec wallet-redis redis-cli FLUSHALL >/dev/null
scripts/seed.sh "$@"
docker compose --profile app up -d transfer-api ledger-worker outbox-relay
