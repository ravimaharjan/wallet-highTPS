<h3 align="center">High-TPS Digital Wallet— Design Document</h3>

<p align="center">
  <img src="images/wallet-system-diagram.png" alt="Wallet Flow" width="700" />
</p>
---

## 1. High-Level Requirements

### 1.1 Functional Requirements

| ID | Requirement | Description |
|---|---|---|
| FR-1 | Accounts | Seed accounts in bulk (script), read a balance; some accounts are flagged as high-volume (merchant-like) |
| FR-2 | Transfer | Move money from account A to account B; reject when funds are insufficient. Covers P2P, merchant payment, and payout alike |
| FR-3 | Transaction status | Query a transfer's status by `txn_id` |
| FR-4 | Idempotent requests | Retrying a request with the same idempotency key never executes it twice |
| FR-5 | Reconciliation | Prove that total money in the system is conserved after every run |


### .2 Non-Functional Requirements

| ID | Category | Target |
|---|---|---|
| NFR-1 | Throughput | Designed to sustain 10,000 TPS for at least 1 minutes on production-profile hardware; burst to 15,000 TPS with graceful degradation. Local targets: see Section 6 |
| NFR-2 | Latency (API) | p99 < 100 ms for request acceptance (HTTP 202) |
| NFR-3 | Latency (end-to-end) | p99 < 2 s from request to final ledger state under normal load |
| NFR-4 | Correctness | Zero lost transactions, zero duplicate debits, zero negative balances |
| NFR-5 | Scalability | Kafka processing scales by adding partitions and workers; the single PostgreSQL database is the storage and write-capacity boundary |
| NFR-6 | Observability | Real-time dashboards for TPS, latency percentiles, error rates, and Kafka consumer lag |

## 2. Technical Solution

### 2.1 Architecture

```
Clients (mobile app / k6 load generator)
        |  POST /transfers  { idempotency_key, from, to, amount }
        v
API Gateway (Nginx / Envoy)
  - TLS termination, JWT auth
  - Per-user rate limiting (Redis token bucket)
        v
Transfer API Service (stateless, N replicas)
  - Schema validation
  - Idempotency check: Redis SETNX(key); if seen, return stored result
  - Publish transfer command -> Kafka "wallet.account-events" (key = from_account_id)
  - Return 202 Accepted + txn_id
        v
Kafka cluster (3 brokers, RF = 3, min.insync.replicas = 2)
        v
Ledger Workers (one active consumer per partition)
  - Poll records and group them by partition for batch processing
  - ONE Postgres transaction per batch:
      * load source balances (serialized by partition)
      * reject insufficient funds
      * INSERT debit ledger entries + outbox rows
      * UPDATE balances
      * INSERT processed_event_ids (dedup)
  - Commit DB, then commit Kafka offsets
        v
Single PostgreSQL database (one schema)
        v
Outbox Relay (Debezium CDC or poller)
  - Publishes CreditRequested -> "wallet.account-events" (key = to_account_id)
  - Destination partition's worker applies the credit
        v
Side consumers (optional): notifications, analytics
Reconciliation job: verifies SUM(all ledger entries) = 0
Observability: Prometheus + Grafana + OpenTelemetry
```


### 2.2 High-TPS Design Strategy

These concepts support concurrent, reliable processing; they do not by themselves
prove that a particular deployment can sustain 10,000 TPS. Measure completed
transfers, latency, errors, and backlog under the intended workload and hardware.

#### a. Asynchronous transfer processing

The API validates a request, checks its idempotency key in Redis, publishes the
sender's command to Kafka, and returns `202 Accepted` without waiting for the
debit and credit to finish. Workers process those steps separately, so a client
request does not occupy API resources for the full transfer lifetime and the
pipeline can absorb short bursts. Clients can query the transaction status later.


#### b. Batch database commits

In batch mode, a worker processes the available records for one Kafka partition
in a single PostgreSQL transaction. It deduplicates events, loads affected accounts,
applies events in order in memory, and flushes balance updates, ledger entries, and
outbox rows with multi-row statements before committing. One commit and fewer SQL
round trips are shared across multiple events, reducing per-event commit overhead.

`WORKER_BATCH_SIZE` defaults to 500 and limits records per Kafka poll across all
assigned partitions;

#### c. Single writer per account

All account-affecting events for an account are routed to one partition of
`wallet.account-events`. One consumer in the ledger group owns that partition at
a time, and the worker processes its records serially. This avoids application-level
concurrent writers for an account without a separate `SELECT ... FOR UPDATE` lock
on each account balance. Different partitions can be processed concurrently.

#### d. Kafka partitions and consumers

The account ID maps to `floorMod(accountId, partitionCount)`. Kafka assigns
partitions across the `ledger-workers` consumer group, so adding worker processes
or consumer threads allows different partitions to run in parallel. There can be
at most one active group consumer for a given partition;

The local configuration creates 32 partitions and defaults to 16 consumer
threads per worker container. A hot account or partition, the single PostgreSQL
database, Kafka, or other shared resources can still limit throughput.

### 2.3 Reliability/Robust Strategy


#### a. Distributed Transaction: Transactional outbox pattern

A separate
polling relay reads committed outbox rows, sends them to Kafka, waits for broker
acknowledgements, and marks them published. The relay can retry or republish after a crash, so delivery is at least once and
consumers must deduplicate. Their
primary benefit is reliable decoupling rather than guaranteed higher throughput.

#### b. Deduplication: End-to-end idempotency

Clients reuse an idempotency key when retrying a request. The API uses a Redis
`SETNX` operation with a TTL to associate the key with a transaction ID.
This reduces duplicate work and make retries safe within their intende.
scope, but they are not a blanket exactly-once guarantee.

#### c. Correct Ordering Per-account ordering

Commands, credits, and compensations for an account share the same topic and
explicit account-to-partition mapping. Kafka preserves their append order within
that partition, and the worker applies the records in that order. This prevents
independent processing of, for example, a freeze command and a credit for the same
account while still allowing different partitions to make progress concurrently.


### 3.3 Components

| Component | Responsibility | Technology |
|---|---|---|
| Transfer API | Validate, deduplicate, publish commands, return 202 | Go or Java (Spring Boot / WebFlux) |
| Kafka | Durable, ordered, partitioned event log | Apache Kafka or Redpanda |
| Ledger Workers | Apply debits/credits in batches, write outbox | Go or Java Kafka consumers |
| Outbox Relay | Reliably publish events written to the DB | Debezium (CDC) or a polling relay |
| Observability | Metrics, dashboards, tracing, lag monitoring | Prometheus, Grafana, OpenTelemetry, kafka-exporter |
| Load Testing | Generate 10K+ TPS with realistic mix | k6 or Gatling |

### 3.5 Transfer Flow (Saga)

1. Client calls `POST /transfers` with an idempotency key.
2. The API checks Redis for the key. A new key is stored, and a transfer command is published to `wallet.account-events`, keyed by `from_account_id`. The API waits for Kafka acknowledgement and returns `202 Accepted` with a `txn_id`.
3. The ledger worker owning the source account's partition debits the sender, writes a `CreditRequested` row to the outbox, and records the event ID, all in one DB transaction.
4. The outbox relay publishes `CreditRequested` to `wallet.account-events`, keyed by `to_account_id`.
5. The worker owning the destination partition credits the receiver and emits `TransferCompleted` to `wallet.txn-lifecycle`.
6. If the credit fails (for example, the receiver is frozen), a `CompensationRequested` event is sent back to the source account's partition.

Between steps 3 and 5 the money is "in flight". The reconciliation job accounts for in-flight amounts explicitly.

## 4. Topic Design


| Topic | Key | Events | Notes |
|---|---|---|---|
| wallet.account-events | affected account_id | Transfer, Freeze, Unfreeze, Compensate, CreditRequested | Commands and credits for an account share one partition and append order |
| wallet.txn-lifecycle | txn_id | Debited, CreditFailed, Completed, Rejected, Compensated | Drives status queries |
| wallet.balances | account_id | BalanceSnapshot | Log-compacted topic created locally; balance publishing is a stretch goal |
| wallet.commands.dlq | account_id | Invalid account events | Sent by the worker for manual inspection |


---

## 5. Testing & Demo Plan

| Test | Method | Pass criteria |
|---|---|---|
| Sustained load | k6 for 10 minutes; 80% regular transfers, 20% to high-volume receiver accounts | Production profile: 10K TPS, p99 API latency < 100 ms, error rate < 0.1%. Local profile: see Section 6.4 |
| Scaling curve | Repeat the load test with 1, 2, 4, 8, 16 partitions and consumer threads | Throughput rises with each step until a hardware resource saturates |
| Burst load | Ramp beyond the measured local maximum | Excess requests rate-limited (429); no crashes; lag recovers |
| No duplicates | Count ledger entries per `txn_id` | Exactly one debit and one credit per completed transfer |
| Worker failure | Kill ledger worker threads or the worker process mid-run | No lost or duplicate transactions; lag returns to normal |
| Network faults | Toxiproxy latency and connection drops | Ordering preserved per account; idempotency holds |

**Deliverables for the demo:** Grafana dashboard (TPS, p50/p99, error rate, consumer lag, CPU/memory/disk), a reconciliation report, the scaling curve, and a benchmark write-up showing throughput at each optimization stage (for example: naive → batching → partitioning).
