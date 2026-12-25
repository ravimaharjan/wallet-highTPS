#!/usr/bin/env bash
# Blocks until the ledger-workers have no lag on account events and the outbox is empty.
cd "$(dirname "$0")/.."
for i in $(seq 1 120); do
  LAG=$(docker exec wallet-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --group ledger-workers 2>/dev/null \
        | awk 'NR>2 && $6 ~ /^[0-9]+$/ {s+=$6} END{print s+0}')
  OUT=$(docker exec wallet-postgres psql -U wallet -d wallet -tAc "select count(*) from outbox where not published")
  echo "lag=$LAG unpublished_outbox=$OUT"
  [ "$LAG" = "0" ] && [ "$OUT" = "0" ] && { sleep 2; exit 0; }
  sleep 2
done
echo "did not drain in time"; exit 1
