#!/usr/bin/env bash
# sampler.sh - samples the pipeline every INTERVAL seconds into a CSV. Ctrl-C to stop.
KAFKA_C=wallet-kafka;   KAFKA_BIN=/opt/kafka/bin
PG_C=wallet-postgres;   PG_ARGS="-U wallet -d wallet"
BOOT=localhost:9092
GROUP=ledger-workers
TOPIC=wallet.account-events
INTERVAL=${INTERVAL:-5}                          # each describe starts a JVM, so don't go much lower
OUT=${OUT:-results/samples.csv}

pg() { docker exec "$PG_C" psql $PG_ARGS -At -F, -c "$1"; }

cpu_count=$(getconf _NPROCESSORS_ONLN) || exit 1
if [[ ! $cpu_count =~ ^[1-9][0-9]*$ ]]; then
    echo "Unable to determine the number of online logical CPUs" >&2
    exit 1
fi

wallet_cpu_pct() {
    local containers stats
    local -a ids
    if ! containers=$(docker ps --filter 'label=com.docker.compose.project=wallet' \
        --format '{{.ID}} {{.Label "com.docker.compose.service"}}'); then
        echo "Unable to list wallet containers for CPU sampling" >&2
        echo NA
        return
    fi
    mapfile -t ids < <(printf '%s\n' "$containers" | awk '
        $2 ~ /^(transfer-api|ledger-worker|outbox-relay|postgres|redis|kafka)$/ { print $1 }')
    if ((${#ids[@]} == 0)); then
        echo "No running wallet service containers found for CPU sampling" >&2
        echo NA
        return
    fi
    if ! stats=$(docker stats --no-stream --format '{{.CPUPerc}}' "${ids[@]}"); then
        echo "Unable to read wallet container CPU usage" >&2
        echo NA
        return
    fi
    if ! printf '%s\n' "$stats" | awk -v cpus="$cpu_count" -v expected="${#ids[@]}" '
        {
            sub(/%$/, "", $1)
            if ($1 !~ /^[0-9]+([.][0-9]+)?$/) { invalid = 1; exit }
            total += $1
            count++
        }
        END {
            if (invalid || count != expected) exit 1
            printf "%.2f\n", total / cpus
        }'; then
        echo "Incomplete or invalid wallet container CPU readings" >&2
        echo NA
    fi
}

OUTBOX_SQL="SELECT count(*), coalesce(extract(epoch FROM now()-min(created_at)),0)::int FROM outbox WHERE NOT published"
COMMIT_SQL="SELECT xact_commit FROM pg_stat_database WHERE datname=current_database()"
WAIT_SQL="SELECT coalesce(string_agg(w||'='||c,' '),'idle') FROM (
SELECT coalesce(wait_event_type||':'||wait_event,'on_cpu') w, count(*) c
FROM pg_stat_activity WHERE state='active' AND pid<>pg_backend_pid()
GROUP BY 1 ORDER BY 2 DESC LIMIT 4) t"

echo "ts,elapsed_s,events_lag,outbox_unpublished,outbox_oldest_age_s,xact_commits,pg_active_waits,wallet_host_cpu_pct,step" > "$OUT"

start=$(date +%s)
while true; do
    now=$(date +%s)
    desc=$(docker exec "$KAFKA_C" "$KAFKA_BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOT" --describe --group "$GROUP" 2>/dev/null)
    lag=$(echo "$desc" | awk -v t="$TOPIC" '$2==t && $6 ~ /^[0-9]+$/ {s+=$6} END{print s+0}')
    cpu=$(wallet_cpu_pct)

    label=$(cat /tmp/step_label 2>/dev/null || echo none)
    echo "$now,$((now-start)),$lag,$(pg "$OUTBOX_SQL"),$(pg "$COMMIT_SQL"),$(pg "$WAIT_SQL"),$cpu,$label" | tee -a "$OUT"
    sleep "$INTERVAL"
done