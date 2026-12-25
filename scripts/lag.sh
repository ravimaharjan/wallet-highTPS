#!/usr/bin/env bash
# Per-partition lag of the ledger workers, worst first. Usage: scripts/lag.sh [top-n=5]
docker exec wallet-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --group ledger-workers 2>/dev/null \
 | awk 'NR>2 && $6 ~ /^[0-9]+$/ {t[$1" p"$3]=$6; s+=$6} END{for(k in t) print t[k], k; print s+0, "TOTAL"}' | sort -rn | head -${1:-5}
