# High-TPS Digital Wallet & Ledger (Spring Boot)

## 1. Overview

This project is the core of a digital wallet ledger that moves money between accounts. Under peak load, every service, components (API, Database operation, Kakfa etc ) must perform optimally to support high Transaction Per Second (TPS) to the max supported by the host machine's hardware (CPU, memory). At the same time, guaranteeing that money is never created, lost, or moved twice — even when processes or brokers crash mid-transaction.

**Primary learning goals:** distributed correctness, high-throughput database design, advanced Kafka (partitioning, ordering, exactly-once)

> **Note on hardware:** The architecture is designed for High TPS on production-grade, horizontally scaled infrastructure. Local tests run on a single developer laptop (20 CPU cores, 16 GB RAM) with one instance per component. If local throughput falls short of 10K TPS because of hardware limits, that is **not a failure**. See Section 6 for the deployment profiles and local pass criteria.
> 
Implementation of `wallet-design.md`. Java 21, Spring Boot 3.3, Kafka, one PostgreSQL database, Redis.

## Modules
| Module | Role |
|---|---|
| `common` | events, `Topology` (account -> Kafka partition), database configuration, schema DDL |
| `transfer-api` | `POST /transfers` (idempotent, 202), `GET /transfers/{id}`, `GET /accounts/{id}`, freeze/unfreeze, rate limit, status projector |
| `ledger-worker` | Kafka consumer group; single-event or batch Postgres transactions; writes ledger + outbox + dedup |
| `outbox-relay` | polls the database outbox and publishes to Kafka (acks=all, idempotent) |
| `reconciliation` | proves money conservation (FR-7) |



## Run applications in Docker

```bash
scripts/mvn.sh clean package -DskipTests          # build all application JARs with JDK 21
docker compose up -d --wait kafka postgres redis
docker compose up kafka-init
```

For a fresh development database, optionally seed accounts before starting the applications.
**Seeding deletes existing wallet data**, including the outbox and partition-owner rows.
Stop all applications and resolve or discard pending work first:

```bash
scripts/seed.sh 1000 1000000
```

Start the applications:

```bash
docker compose --profile app up -d --build
```

## Try a single transfer

Amounts are in paisa. Account ids must be at least 1 and differ; seeded accounts are `1..N`.

The `idempotency_key` is a client-generated unique string, one per intended transfer. Generate a fresh UUID for each new transfer:

```bash
KEY=$(uuidgen)                    # or: cat /proc/sys/kernel/random/uuid
```

Retrying the same transfer (for example after a timeout) must reuse the same key. The API then returns the original `txn_id` with `Idempotent-Replay: true` instead of moving money twice.

Submit the transfer. It returns `202 Accepted` immediately; the money moves asynchronously:

```bash
curl -i -X POST http://localhost:8080/transfers \
  -H 'Content-Type: application/json' \
  -H 'X-User-Id: u1' \
  -d "{\"idempotency_key\":\"$KEY\",\"from\":101,\"to\":102,\"amount\":500}"
# {"txn_id":"3f6c...","status":"ACCEPTED"}
```

Poll the status with the returned `txn_id`:

```bash
curl http://localhost:8080/transfers/3f6c...
# {"txn_id":"3f6c...","status":"COMPLETED"}
```

Status moves `ACCEPTED` -> `DEBITED` -> `COMPLETED`. A transfer can instead end as `REJECTED` (for example `INSUFFICIENT_FUNDS`, with a `detail` field) or `CREDIT_FAILED` followed by `COMPENSATED` when the sender is refunded. `404` means the id is unknown or its status has expired. Check balances with `curl http://localhost:8080/accounts/101`.

## Load testing

### Transfer API load test

The k6 script defaults to 100,000 accounts. To prepare a clean test dataset, stop
any independently started applications and producers, and resolve or discard pending
work. **The reset deletes wallet data, Kafka topics, and Redis data.** It reseeds the
database and restarts the Docker applications:

```bash
scripts/reset.sh 100000 1000000
```

Warm the JVM first (~40s) before trusting the measurements:

```bash
k6 run -e RATE=2000 -e DURATION=60s loadtest/transfers.js
scripts/wait-drained.sh && scripts/reconcile.sh
```

Run the destructive reset again between runs when a clean slate is needed.

### Fixed Kafka backlog benchmark

This benchmark preloads a fixed number of transfer commands directly into Kafka while the
worker is stopped, then measures how long the worker and outbox relay take to complete
the debit and credit legs. It does not exercise the transfer API or its idempotency checks.

**Destructive:** each run deletes the development wallet data, Kafka topics and Redis
data, and reseeds 100,000 accounts. Stop any independently started applications and
other producers first; do not use it against data you need to keep. Docker Compose
infrastructure and built application images must already be available. The script
requires Python 3 and JDK 21 or newer (`javac`); it uses the Kafka container's runtime
and Kafka client.

```bash
python3 scripts/backlog-test.py --mode batch --confirm-reset
python3 scripts/backlog-test.py --mode single --events 50000 --confirm-reset
```

`--events` defaults to 50,000; use the same value for both modes. `--timeout` sets the
maximum drain time in seconds (default 1800). Runs use the same seeded balances and
deterministic command set. This benchmark requires 32 partitions and the default
`ledger-workers` group. It leaves the worker and relay running and the transfer API
stopped.

The report includes observed drain time, completed transfers/s, database commits, WAL
records and bytes, and average PostgreSQL container CPU. The timer starts before worker
startup and ends after the final debit, credit, unpublished outbox, and Kafka-lag checks;
polling therefore adds delay. Database statistics are system/database-wide and include
the relay and monitoring queries, not just worker transactions. Docker CPU can exceed
100% when PostgreSQL uses multiple cores. This test does not enable or require
`pg_stat_statements`. It checks ledger consistency after the measured interval. If
interrupted, the worker and relay may continue processing; stop them explicitly if needed.

## Observability

Optional observability: `docker compose --profile obs up -d` (Prometheus :9090, Grafana :3000).
`loadtest/metrics.sh` writes `wallet_host_cpu_pct`, the combined CPU use of the
running API, workers, relay, PostgreSQL, Redis, and Kafka containers as a percentage
of the host's online logical CPU capacity. It excludes monitoring containers and
host processes, assumes Docker runs locally, and reports `NA` if sampling fails.

The `obs` profile also starts cAdvisor for Grafana container CPU panels. Add a
Prometheus time-series panel using this query for the same wallet services, as a
percentage of the host's total logical CPU capacity:

```promql
100 * sum(rate(container_cpu_usage_seconds_total{job="cadvisor",container_label_com_docker_compose_project="wallet",container_label_com_docker_compose_service=~"transfer-api|ledger-worker|outbox-relay|postgres|redis|kafka"}[1m])) / scalar(machine_cpu_cores{job="cadvisor"})
```

Set the Grafana unit to **Percent (0-100)**. Unlike the sampler's Docker snapshot,
the query averages usage over one minute and needs at least two scrapes. If there is
no data, check that the `cadvisor` target is up in Prometheus. This configuration
assumes a local Linux Docker daemon with data in `/var/lib/docker`. cAdvisor mounts
the host filesystem, system information, and Docker socket; socket access can give
it control of Docker even when the socket mount is read-only. Use it only on a
trusted host.

The provisioned Prometheus data source can be used to add Grafana panels for pipeline
timings. After rebuilding and restarting the applications, batch-worker timings are
available in the default batch mode. The API and relay timers apply in either worker
mode; the single-event worker is unchanged.

The `wallet_stage_duration_seconds` histogram has bounded `component` and `stage` labels:

| Component | Stages |
|---|---|
| `transfer-api` | `kafka_publish_ack`: Kafka send through broker acknowledgement |
| `batch-worker` | `processing`, `db_connection`, `db_lock_owner`, `parse`, `db_deduplicate`, `db_load_accounts`, `apply_in_memory`, `db_flush_accounts`, `db_flush_ledger`, `db_flush_outbox`, `db_commit` |
| `outbox-relay` | `cycle_active`, `cycle_idle`, `cycle_failed`, `db_connection`, `db_read_and_enqueue`, `kafka_flush_ack`, `db_mark_published`, `db_commit` |

These are elapsed wall-clock durations, not CPU time or per-transfer traces. Batch
stages measure a partition batch, not a single event. The overall processing and cycle
timers overlap their stages and must not be added to them. Relay
`db_read_and_enqueue` includes enqueuing Kafka sends; `kafka_flush_ack` covers the
subsequent flush and acknowledgement wait, not the full send-to-ack latency.
The worker's `parse` stage includes any dead-letter publish. Each timer records
attempts even when they fail or the transaction later rolls back. Idle relay cycles
are separate from active cycles, and a flush timer may include a no-op flush.

For example, add this PromQL query to a Grafana time-series panel to compare p95
stage durations in seconds across application instances:

```promql
histogram_quantile(0.95, sum by (le, component, stage) (rate(wallet_stage_duration_seconds_bucket[5m])))
```

Stages appear after their timers are registered; a stage with no observations has no
meaningful percentile. Generating histogram metrics adds monitoring overhead.
For a minimal setup, keep that profile off and monitor HikariCP directly from the host:

```bash
scripts/hikari-pool.sh
```

The script refreshes active/pending connections and interval-average acquisition/usage
times every five seconds without starting another container. It prints
`BOTTLENECK (pending > 0)` when a request is waiting for a pool connection. Use
`scripts/hikari-pool.sh 1` for faster sampling. For applications started locally
instead of Docker, set `HIKARI_TARGETS` to their actuator base URLs:

```bash
HIKARI_TARGETS=api=http://localhost:8080,worker=http://localhost:8081,relay=http://localhost:8082 scripts/hikari-pool.sh
```

## Key design points in code
- `Topology`: `partition = account % P`. Accounts, ledger entries, deduplication records, and outbox rows live in one PostgreSQL schema.
- The topic partition count must match `WALLET_PARTITIONS`. Changing it on an existing ledger changes account routing and requires a coordinated data and event migration.
- Commands and credits share `wallet.account-events`, explicitly partitioned by account. Ledger consumers subscribe as one group; Kafka redistributes partitions on membership changes.
- Set `WORKER_CONCURRENCY` to consumer threads per container. For example, `WORKER_CONCURRENCY=8 docker compose --profile app up -d --scale ledger-worker=4` starts 32 consumers sharing 32 partitions. Extra consumers are idle. Container-level balance is not guaranteed.
- Batch mode is the default; set `WORKER_MODE=single` to process one event per transaction instead. Batch mode processes records from each partition together. `WORKER_BATCH_SIZE` controls the maximum records per poll in batch mode (default 500), not a guaranteed per-partition batch size.
- `WORKER_MAX_POLL_INTERVAL_MS` defaults to 300000; size it for worst-case processing time, including database and DLQ delays. An exited consumer makes the worker health check fail.
- A database owner row fences old group generations and serializes transactions for each partition during rebalances. Never run two ledger groups against the same ledger.
- Offsets are committed only after the DB commit; `processed_events` (same tx) makes replays no-ops.
- Account/seed id `0` is the treasury holding the negative seed counter-entry so `SUM(ledger) = 0` from the start.

[batchprocessor.md](ref_docs/batchprocessor.md) describes the earlier batch design.
