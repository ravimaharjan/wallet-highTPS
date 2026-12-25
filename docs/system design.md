# High-TPS Digital Wallet & Payment Ledger — Design Document


---

## 2. High-Level Requirements

### 2.1 Functional Requirements

| ID | Requirement | Description |
|---|---|---|
| FR-1 | Accounts | Seed accounts in bulk (script), read a balance; some accounts are flagged as high-volume (merchant-like) |
| FR-2 | Transfer | Move money from account A to account B; reject when funds are insufficient. Covers P2P, merchant payment, and payout alike |
| FR-3 | Transaction status | Query a transfer's status by `txn_id` |
| FR-4 | Idempotent requests | Retrying a request with the same idempotency key never executes it twice |
| FR-5 | Reconciliation | Prove that total money in the system is conserved after every run |


### 2.2 Non-Functional Requirements

| ID | Category | Target |
|---|---|---|
| NFR-1 | Throughput | Designed to sustain 10,000 TPS for at least 1 minutes on production-profile hardware; burst to 15,000 TPS with graceful degradation. Local targets: see Section 6 |
| NFR-2 | Latency (API) | p99 < 100 ms for request acceptance (HTTP 202) |
| NFR-3 | Latency (end-to-end) | p99 < 2 s from request to final ledger state under normal load |
| NFR-4 | Correctness | Zero lost transactions, zero duplicate debits, zero negative balances |
| NFR-5 | Scalability | Kafka processing scales by adding partitions and workers; the single PostgreSQL database is the storage and write-capacity boundary |
| NFR-6 | Observability | Real-time dashboards for TPS, latency percentiles, error rates, and Kafka consumer lag |

## 3. Technical Solution

### 3.1 Architecture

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


### 3.2 High-TPS Design Concepts

These concepts support concurrent, reliable processing; they do not by themselves
prove that a particular deployment can sustain 10,000 TPS. Measure completed
transfers, latency, errors, and backlog under the intended workload and hardware.

#### Asynchronous transfer processing

The API validates a request, checks its idempotency key in Redis, publishes the
sender's command to Kafka, and returns `202 Accepted` without waiting for the
debit and credit to finish. Workers process those steps separately, so a client
request does not occupy API resources for the full transfer lifetime and the
pipeline can absorb short bursts. Clients can query the transaction status later.


#### Batch database commits

In batch mode, a worker processes the available records for one Kafka partition
in a single PostgreSQL transaction. It deduplicates events, loads affected accounts,
applies events in order in memory, and flushes balance updates, ledger entries, and
outbox rows with multi-row statements before committing. One commit and fewer SQL
round trips are shared across multiple events, reducing per-event commit overhead.

`WORKER_BATCH_SIZE` defaults to 500 and limits records per Kafka poll across all
assigned partitions;

#### Single writer per account

All account-affecting events for an account are routed to one partition of
`wallet.account-events`. One consumer in the ledger group owns that partition at
a time, and the worker processes its records serially. This avoids application-level
concurrent writers for an account without a separate `SELECT ... FOR UPDATE` lock
on each account balance. Different partitions can be processed concurrently.

#### Transactional outbox

A separate
polling relay reads committed outbox rows, sends them to Kafka, waits for broker
acknowledgements, and marks them published. The relay can retry or republish after a crash, so delivery is at least once and
consumers must deduplicate. Their
primary benefit is reliable decoupling rather than guaranteed higher throughput.

#### End-to-end idempotency

Clients reuse an idempotency key when retrying a request. The API uses a Redis
`SETNX` operation with a TTL to associate the key with a transaction ID.
This reduces duplicate work and make retries safe within their intende.
scope, but they are not a blanket exactly-once guarantee.

#### Per-account ordering

Commands, credits, and compensations for an account share the same topic and
explicit account-to-partition mapping. Kafka preserves their append order within
that partition, and the worker applies the records in that order. This prevents
independent processing of, for example, a freeze command and a credit for the same
account while still allowing different partitions to make progress concurrently.

#### Kafka partitions and consumers

The account ID maps to `floorMod(accountId, partitionCount)`. Kafka assigns
partitions across the `ledger-workers` consumer group, so adding worker processes
or consumer threads allows different partitions to run in parallel. There can be
at most one active group consumer for a given partition; 

The local configuration creates 32 partitions and defaults to 16 consumer
threads per worker container. A hot account or partition, the single PostgreSQL
database, Kafka, or other shared resources can still limit throughput.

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

## 4. Advanced Kafka Use Cases

### 4.1 Where Ordering Matters

**Case 1 — Balance-dependent operations on one account.** Account A holds Rs 100 and submits *Transfer 80* then *Transfer 50*. In order, the first succeeds and the second is rejected. Processed in parallel, both succeed and the balance becomes −30. **Solution:** partition key = `account_id`.

**Case 2 — Transaction lifecycle events.** `Debited → CreditFailed → Compensated`. If status updates are projected out of order, a client can see an earlier status after a later one. Lifecycle events are keyed by `txn_id` so they share a Kafka partition; their Kafka order is their append order. The worker applies compensation through account events, not through the lifecycle topic.

**Case 3 — Account state vs transactions.** *AccountFrozen* followed by *Transfer 5000*. If the transfer is processed first, money leaves a frozen account. **Solution:** admin commands and money commands share one topic and the same key, because Kafka gives no ordering between separate topics.

**Case 4 — Out-of-order bank webhooks (stretch).** The mock bank sends *Pending* then *Success*, but HTTP delivery reverses them before they reach the producer. Kafka cannot restore order that was lost upstream. **Solution:** per-entity sequence numbers or versions; consumers reject or buffer stale events.

**Case 5 — Cross-account transfers.** The debit (account A) and credit (account B) live on different partitions with no global order. A global order is not needed: per-account order plus a saga is sufficient. Knowing what *not* to order is a key design skill.

### 4.2 Topic Design

| Topic | Key | Events | Notes |
|---|---|---|---|
| wallet.account-events | affected account_id | Transfer, Freeze, Unfreeze, Compensate, CreditRequested | Commands and credits for an account share one partition and append order |
| wallet.txn-lifecycle | txn_id | Debited, CreditFailed, Completed, Rejected, Compensated | Drives status queries |
| wallet.balances | account_id | BalanceSnapshot | Log-compacted topic created locally; balance publishing is a stretch goal |
| wallet.commands.dlq | account_id | Invalid account events | Sent by the worker for manual inspection |

A separate retry topic is an exercise, not part of the current worker retry path.
Processing failures are retried from the partition's Kafka offset.

### 4.3 Exercises: Break It, Then Fix It

For each exercise, first reproduce the bug with a test, then apply the fix and prove it with the same test. All exercises run on the local profile (Section 6) unless marked otherwise.

| # | Topic | Break it | Fix it |
|---|---|---|---|
| 1 | Partition key choice | Key commands by `txn_id`, run 2 consumers, and observe negative balances | Key by `account_id` |
| 2 | Producer retries reordering | `enable.idempotence=false`, `retries>0`, `max.in.flight.requests.per.connection=5`; inject network faults with Toxiproxy and watch e2 land before e1 | `enable.idempotence=true` (preserves order with up to 5 in flight) and `acks=all` |
| 3 | Adding partitions breaks key mapping | Grow from 8 to 16 partitions under load; an account's old and new events land on different partitions and are processed out of order | Over-provision partitions up front, or run a planned migration (drain, pause, switch) |
| 4 | Hot account | High-volume receiver accounts take 40% of traffic; one partition's lag grows while others idle | Keep all events for an account ordered on one partition; measure and document the single-account throughput limit rather than splitting account state |
| 5 | Parallelism inside a partition | Add a thread pool inside a consumer; per-account ordering breaks | Key-based parallelism: hash `account_id` to a fixed worker thread (see Confluent Parallel Consumer) |
| 6 | Rebalancing and duplicates | Kill a consumer thread after the DB write but before the offset commit; the new owner double-debits | Idempotent consumer (dedup in the same DB transaction) plus the cooperative-sticky assignor |
| 7 | Exactly-once read-process-write | Consume, produce downstream, then crash before committing offsets; duplicates appear downstream | Kafka transactions: `transactional.id`, `sendOffsetsToTransaction`, consumers with `isolation.level=read_committed` |
| 8 | Retry/DLQ breaking order | A failed event goes to a retry topic while later events for the same account are processed first | Pause the key (or partition) until its retry clears; park later events for that key |
| 9 | Log compaction | New services replay the full history just to learn current balances | Compacted `wallet.balances` topic as a bootstrap snapshot |
| 10 | Kafka Streams (optional stretch) | Rebuilding balances by replaying all events is slow | Kafka Streams aggregation (KTable) that maintains the compacted `wallet.balances` topic from ledger events |
| 11 | Consumer lag and backpressure | Slow down a consumer and watch lag grow unbounded | Lag monitoring and alerts (kafka-exporter / Burrow); scale consumer threads up to the partition count |
| 12 | Schema evolution | Add a required field; old consumers crash | Schema Registry with backward-compatibility rules (Avro/Protobuf) |

---

## 5. Testing & Demo Plan

| Test | Method | Pass criteria |
|---|---|---|
| Sustained load | k6 for 10 minutes; 80% regular transfers, 20% to high-volume receiver accounts | Production profile: 10K TPS, p99 API latency < 100 ms, error rate < 0.1%. Local profile: see Section 6.4 |
| Scaling curve | Repeat the load test with 1, 2, 4, 8, 16 partitions and consumer threads | Throughput rises with each step until a hardware resource saturates |
| Burst load | Ramp beyond the measured local maximum | Excess requests rate-limited (429); no crashes; lag recovers |
| Money conservation | Reconciliation job after every run | `SUM(ledger_entries.amount) = 0` (including in-flight); no negative balances |
| No duplicates | Count ledger entries per `txn_id` | Exactly one debit and one credit per completed transfer |
| Worker failure | Kill ledger worker threads or the worker process mid-run | No lost or duplicate transactions; lag returns to normal |
| Network faults | Toxiproxy latency and connection drops | Ordering preserved per account; idempotency holds |
| Broker failure (optional locally) | Stop one Kafka broker in a 3-broker setup | Producers continue (RF = 3, min ISR = 2); no acknowledged data lost |

**Deliverables for the demo:** Grafana dashboard (TPS, p50/p99, error rate, consumer lag, CPU/memory/disk), a reconciliation report, the scaling curve, and a benchmark write-up showing throughput at each optimization stage (for example: naive → batching → partitioning).

---

## 6. Hardware Constraints & Deployment Profiles

### 6.1 Deployment Profiles

The same code runs in both profiles. Kafka scaling is changed through partition count, consumer thread count, and replica count; PostgreSQL remains a single database.

| Component | Production profile (designed for 10K TPS) | Local profile (laptop) |
|---|---|---|
| Transfer API | N stateless replicas behind a load balancer | 1 process |
| Ledger workers | Several processes, one consumer per partition | 1 process running one consumer thread per partition (e.g. 16 threads) |
| Kafka | 3 brokers, RF = 3, `min.insync.replicas = 2` | 1 broker, RF = 1 (optional 3-broker KRaft setup with small heaps for the broker-failure test) |
| PostgreSQL | One primary with a replica for availability | 1 instance and one schema |
| Redis | Redis Cluster or primary + replica | 1 instance |
| Load generator | Separate machines | Same laptop (competes for CPU) |
| Observability | Full stack with tracing | Prometheus + Grafana only |

### 6.2 Design Rules That Keep the Architecture Scalable

- The API and workers are **stateless**; all state lives in Kafka, PostgreSQL, and Redis, so adding replicas needs no code change.
- Workers are written as **one consumer per partition**. Locally these are threads in one process; in production the same consumers are spread across processes.
- Account rows and ledger data live in one PostgreSQL database. Kafka partitions control event ordering and consumer parallelism; they do not split database storage.
- Partitions are **over-provisioned** (for example, 32) from day one, so production can scale out without repartitioning.

### 6.3 Suggested Local Resource Budget (16 GB)

| Component | Memory | CPU guidance |
|---|---|---|
| Kafka (1 broker) | ~2 GB heap (plus OS page cache) | Unrestricted |
| PostgreSQL | ~3 GB (`shared_buffers` ≈ 2 GB) | Unrestricted |
| Redis | ~512 MB | 1 core is enough |
| Application (API + workers) | 2–3 GB | Unrestricted |
| Prometheus + Grafana | ~1 GB | 1–2 cores |
| k6 load generator | 1–2 GB | Limit to ~4 cores so it does not starve the system under test |
| OS and Docker overhead | ~3 GB | — |

Do **not** disable durability settings (such as `synchronous_commit=off` or `acks=1`) to inflate local numbers. Throughput should come from batching and partitioning, so that the results remain meaningful.

