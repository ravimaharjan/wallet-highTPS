#!/usr/bin/env bash
# Live HikariCP pool metrics without Prometheus/Grafana.
# Usage: scripts/hikari-pool.sh [interval-seconds]
set -u

cd "$(dirname "$0")/.."
INTERVAL="${1:-5}"
declare -A PREVIOUS

discover_targets() {
    if [ -n "${HIKARI_TARGETS:-}" ]; then
        tr ',' '\n' <<< "$HIKARI_TARGETS"
        return
    fi

    local service port id address
    for service in transfer-api ledger-worker outbox-relay; do
        case "$service" in
            transfer-api) port=8080 ;;
            ledger-worker) port=8081 ;;
            outbox-relay) port=8082 ;;
        esac

        while read -r id; do
            [ -n "$id" ] || continue
            address=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id" 2>/dev/null)
            [ -n "$address" ] && printf '%s=%s\n' "$service:${id:0:12}" "http://$address:$port"
        done < <(docker compose ps -q "$service" 2>/dev/null)
    done
}

metric_value() {
    local text=$1 name=$2
    awk -v name="$name" '
        index($1, name "{") == 1 || $1 == name { total += $2; found = 1 }
        END { printf found ? "%.6f" : "0", total }
    ' <<< "$text"
}

mapfile -t TARGETS < <(discover_targets)
if [ "${#TARGETS[@]}" -eq 0 ]; then
    echo "No running wallet applications found." >&2
    echo "For local applications, set for example:" >&2
    echo 'HIKARI_TARGETS=api=http://localhost:8080,worker=http://localhost:8081,relay=http://localhost:8082 scripts/hikari-pool.sh' >&2
    exit 1
fi

printf '%-30s %8s %8s %14s %14s %s\n' \
    "TARGET" "ACTIVE" "PENDING" "ACQUIRE_AVG_MS" "USAGE_AVG_MS" "STATUS"

while true; do
    timestamp=$(date '+%H:%M:%S')
    for target in "${TARGETS[@]}"; do
        label=${target%%=*}
        url=${target#*=}
        metrics=$(curl -fsS --max-time 3 "$url/actuator/prometheus" 2>/dev/null) || {
            printf '%-30s %s\n' "$label" "$timestamp unavailable"
            continue
        }

        active=$(metric_value "$metrics" hikaricp_connections_active)
        pending=$(metric_value "$metrics" hikaricp_connections_pending)
        acquire_count=$(metric_value "$metrics" hikaricp_connections_acquire_seconds_count)
        acquire_sum=$(metric_value "$metrics" hikaricp_connections_acquire_seconds_sum)
        usage_count=$(metric_value "$metrics" hikaricp_connections_usage_seconds_count)
        usage_sum=$(metric_value "$metrics" hikaricp_connections_usage_seconds_sum)

        previous=${PREVIOUS[$label]-}
        read -r previous_acquire_count previous_acquire_sum previous_usage_count previous_usage_sum <<< "${previous:-$acquire_count $acquire_sum $usage_count $usage_sum}"
        timings=$(awk -v ac="$acquire_count" -v pc="$previous_acquire_count" \
            -v as="$acquire_sum" -v ps="$previous_acquire_sum" \
            -v uc="$usage_count" -v puc="$previous_usage_count" \
            -v us="$usage_sum" -v pus="$previous_usage_sum" '
            BEGIN {
                acquire_count = ac - pc
                usage_count = uc - puc
                acquire_ms = acquire_count > 0 ? (as - ps) / acquire_count * 1000 : 0
                usage_ms = usage_count > 0 ? (us - pus) / usage_count * 1000 : 0
                printf "%.3f %.3f", acquire_ms, usage_ms
            }')
        read -r acquire_ms usage_ms <<< "$timings"
        PREVIOUS[$label]="$acquire_count $acquire_sum $usage_count $usage_sum"

        status="$timestamp ok"
        awk -v pending="$pending" 'BEGIN { exit !(pending > 0) }' && status="$timestamp BOTTLENECK (pending > 0)"

        printf '%-30s %8.0f %8.0f %14.3f %14.3f %s\n' \
            "$label" "$active" "$pending" "$acquire_ms" "$usage_ms" "$status"
    done
    sleep "$INTERVAL"
done
