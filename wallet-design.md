# High-TPS Digital Wallet & Payment Ledger — Design Document


**Primary learning goals:** distributed correctness, high-throughput database design, advanced Kafka (partitioning, ordering, exactly-once)

> **Note on hardware:** The architecture is designed for 10K TPS on production-grade, horizontally scaled infrastructure. Local tests run on a single developer laptop (20 CPU cores, 16 GB RAM) with one instance per component. If local throughput falls short of 10K TPS because of hardware limits, that is **not a failure**. See Section 6 for the deployment profiles and local pass criteria.

**Target:** 10,000 transactions per second (TPS) by design, with zero money loss or duplication
---

## 1. Overview

This project is the core of a digital wallet ledger that moves money between accounts. Under peak load, every service, components (API, Database operation, Kakfa etc ) must perform optimally to support high Transaction Per Second (TPS) to the max supported by the host machine's hardware (CPU, memory). At the same time, guaranteeing that money is never created, lost, or moved twice — even when processes or brokers crash mid-transaction.

---

## 2. High-Level Requirements

### 2.1 Functional Requirements

| ID | Requirement | Description |
|---|---|---|
| FR-1 | Accounts | Seed accounts in bulk (script), read a balance; some accounts are flagged as high-volume (merchant-like) |
| FR-2 | Transfer | Move money from account A to account B; reject when funds are insufficient. Covers P2P, merchant payment, and payout alike |
| FR-3 | Automatic compensation | If the credit leg of a transfer fails (for example, the receiver is frozen), refund the sender automatically |
| FR-4 | Freeze / unfreeze | Admin command that blocks debits on an account; must be ordered relative to that account's transfers |
| FR-5 | Transaction status | Query a transfer's status by `txn_id` |
| FR-6 | Idempotent requests | Retrying a request with the same idempotency key never executes it twice |
| FR-7 | Reconciliation | Prove that total money in the system is conserved after every run |
| FR-8 | Top-up via mock bank (stretch) | Credit from a simulated bank webhook that can arrive out of order |

### 2.2 Scope Decisions

The scope is reduced to one generic transfer operation. Each cut feature was either a variation of a transfer or business logic with no new technical challenge. Every hard problem is still present.

| Feature | Decision | Why the technical challenge is preserved |
|---|---|---|
| P2P transfer | Kept as the single generic **transfer** | Drives partitioning by account, cross-partition saga, batching, idempotency |
| Merchant payment | Merged into transfer; kept as a **load pattern** (a few high-volume receiver accounts) | The hot-partition problem is a property of traffic, not of a feature |
| Withdrawal | Cut | It is a debit to an external account — no challenge beyond transfer |
| User-initiated refunds | Cut; only **automatic compensation** kept | Compensation is what the saga needs; manual refunds are business workflow |
| Freeze / unfreeze | Kept (tiny) | Required for the "admin command vs transaction" ordering case |
| Transaction history | Cut | Read-side pagination, unrelated to TPS |
| Fraud detection | Cut | Not needed for throughput or correctness; Kafka Streams moves to an optional stretch exercise |
| Top-up via mock bank | Optional stretch | Only needed for the "out-of-order upstream events" case |
| Reconciliation | Kept | It is the proof of correctness; without it, high TPS proves nothing |

### 2.3 Non-Functional Requirements

| ID | Category | Target |
|---|---|---|
| NFR-1 | Throughput | Designed to sustain 10,000 TPS for at least 1 minutes on production-profile hardware; burst to 15,000 TPS with graceful degradation. Local targets: see Section 6 |
| NFR-2 | Latency (API) | p99 < 100 ms for request acceptance (HTTP 202) |
| NFR-3 | Latency (end-to-end) | p99 < 2 s from request to final ledger state under normal load |
| NFR-4 | Correctness | Zero lost transactions, zero duplicate debits, zero negative balances |
| NFR-5 | Durability | No acknowledged transaction is lost on single broker, worker, or DB node failure |
| NFR-6 | Availability | 99.9% for the transfer API; survives loss of any single node |
| NFR-7 | Auditability | Full, immutable history of every money movement (append-only ledger) |
| NFR-8 | Scalability | Kafka processing scales by adding partitions and workers; the single PostgreSQL database is the storage and write-capacity boundary |
| NFR-9 | Observability | Real-time dashboards for TPS, latency percentiles, error rates, and Kafka consumer lag |
| NFR-10 | Security | Authenticated APIs (JWT), TLS everywhere, per-user rate limiting |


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
  - Publish TransferRequested -> Kafka "wallet.commands" (key = from_account_id)
  - Return 202 Accepted + txn_id
        v
Kafka cluster (3 brokers, RF = 3, min.insync.replicas = 2)
        v
Ledger Workers (one active consumer per partition)
  - Poll batch of ~500 events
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
  - Publishes CreditRequested -> "wallet.credits" (key = to_account_id)
  - Destination partition's worker applies the credit
        v
Side consumers (optional): notifications, analytics
Reconciliation job: verifies SUM(all ledger entries) = 0
Observability: Prometheus + Grafana + OpenTelemetry
```

### 3.2 Components

| Component | Responsibility | Technology |
|---|---|---|
| API Gateway | TLS, auth, rate limiting, routing | Nginx or Envoy, Redis |
| Transfer API | Validate, deduplicate, publish commands, return 202 | Go or Java (Spring Boot / WebFlux) |
| Kafka | Durable, ordered, partitioned event log | Apache Kafka or Redpanda |
| Schema Registry | Versioned event schemas, compatibility checks | Confluent Schema Registry, Avro/Protobuf |
| Ledger Workers | Apply debits/credits in batches, write outbox | Go or Java Kafka consumers |
| PostgreSQL | Source of truth for balances and ledger entries | One PostgreSQL 16+ database |
| Outbox Relay | Reliably publish events written to the DB | Debezium (CDC) or a polling relay |
| Mock Bank (stretch) | Simulates top-up webhooks, including out-of-order delivery | Any lightweight HTTP service |
| Reconciliation Job | Verifies money conservation and invariants | Scheduled job (SQL) |
| Observability | Metrics, dashboards, tracing, lag monitoring | Prometheus, Grafana, OpenTelemetry, kafka-exporter |
| Load Testing | Generate 10K+ TPS with realistic mix | k6 or Gatling |

### 3.3 Data Model

**accounts**

| Column | Type | Notes |
|---|---|---|
| id | BIGINT (PK) | Account identifier |
| balance | BIGINT | Stored in paisa/cents — never floats |
| status | VARCHAR | ACTIVE, FROZEN, CLOSED |
| version | BIGINT | Optimistic concurrency safety net |
| updated_at | TIMESTAMPTZ | |

**ledger_entries** (append-only)

| Column | Type | Notes |
|---|---|---|
| id | BIGINT (PK) | |
| txn_id | UUID | Groups the debit and credit of one transfer |
| account_id | BIGINT | |
| amount | BIGINT | Negative for debit, positive for credit |
| entry_type | VARCHAR | DEBIT, CREDIT, COMPENSATION, TOPUP (stretch) |
| created_at | TIMESTAMPTZ | |

**outbox**

| Column | Type | Notes |
|---|---|---|
| id | BIGINT (PK) | |
| aggregate_id | BIGINT | Used as the Kafka key |
| event_type | VARCHAR | e.g. CreditRequested |
| payload | JSONB / BYTEA | Serialized event |
| published | BOOLEAN | Set by the relay (not needed with CDC) |

**processed_events**

| Column | Type | Notes |
|---|---|---|
| event_id | UUID (PK) | Inserted in the same DB transaction as the effect; makes reprocessing a no-op |

### 3.4 Transfer Flow (Saga)

1. Client calls `POST /transfers` with an idempotency key.
2. The API checks Redis for the key. A new key is stored, and a `TransferRequested` event is published to `wallet.commands`, keyed by `from_account_id`. The API returns `202 Accepted` with a `txn_id`.
3. The ledger worker owning the source account's partition debits the sender, writes a `CreditRequested` row to the outbox, and records the event ID, all in one DB transaction.
4. The outbox relay publishes `CreditRequested` to `wallet.credits`, keyed by `to_account_id`.
5. The worker owning the destination partition credits the receiver and emits `TransferCompleted` to `wallet.txn-lifecycle`.
6. If the credit fails (for example, the receiver is frozen), a `CompensationRequested` event is sent back to the source account's partition.

Between steps 3 and 5 the money is "in flight". The reconciliation job accounts for in-flight amounts explicitly.

### 3.5 Key Techniques

1. **Single-writer per account via partitioning.** Keying Kafka messages by `account_id` guarantees that only one worker processes a given account, so balance updates are serial and race-free without row locks or distributed locks. Throughput scales by adding partitions.
2. **Cross-partition transfers as a saga.** Debit and credit happen in separate local transactions linked by events, with compensating refunds on failure. There is no distributed two-phase commit.
3. **Transactional outbox.** Events are written to an outbox table in the same DB transaction as the state change, then relayed to Kafka. This eliminates "DB committed but publish failed" and "published but DB rolled back" bugs.
4. **Idempotency end to end.** Client idempotency keys (Redis) stop duplicate requests; the `processed_events` table stops duplicate consumption. Together they give an exactly-once effect on top of at-least-once delivery.
5. **Batching and group commit.** Committing about 500 transfers per database transaction (multi-row INSERT or COPY) turns a ~1–3K TPS ceiling into 10K+ TPS. This is the largest single throughput win.
6. **Append-only double-entry ledger.** History is never updated. Every transfer is a debit plus a credit, so `SUM(amount) = 0` across all entries is a provable invariant. Balances are a cached projection.
7. **Per-account ordering.** Every account remains on one Kafka partition so its balance-changing events are processed in order. A busy account can therefore become a throughput bottleneck; this design accepts that tradeoff and does not split accounts.
8. **Integer money.** All amounts are stored as BIGINT in the smallest currency unit.
9. **Optimistic versioning.** `UPDATE ... WHERE version = ?` on accounts catches any bug that breaks the single-writer assumption.
10. **Backpressure and rate limiting.** Token-bucket limits at the gateway plus bounded consumer batches let the system degrade gracefully above capacity instead of collapsing.

### 3.6 Technology Stack

| Layer | Choice |
|---|---|
| Language | Go or Java 21 (Spring Boot) |
| Messaging | Apache Kafka 3.x (KRaft mode) or Redpanda |
| Stream processing | Kafka Streams (optional stretch only) |
| Database | PostgreSQL 16+ |
| Cache / idempotency / rate limit | Redis 7 |
| CDC | Debezium |
| Schemas | Avro or Protobuf with Schema Registry |
| Load testing | k6 or Gatling |
| Fault injection | Toxiproxy, Testcontainers |
| Observability | Prometheus, Grafana, OpenTelemetry, kafka-exporter / Burrow |
| Deployment | Docker Compose (local), Kubernetes (optional) |

---

## 4. Advanced Kafka Use Cases

### 4.1 Where Ordering Matters

**Case 1 — Balance-dependent operations on one account.** Account A holds Rs 100 and submits *Transfer 80* then *Transfer 50*. In order, the first succeeds and the second is rejected. Processed in parallel, both succeed and the balance becomes −30. **Solution:** partition key = `account_id`.

**Case 2 — Transaction lifecycle events.** `TransferInitiated → Debited → CreditFailed → Compensated`. Processing *Compensated* before *Debited* refunds money that was never taken. **Solution:** the lifecycle topic is keyed by `txn_id`, which shows that different topics need different keys.

**Case 3 — Account state vs transactions.** *AccountFrozen* followed by *Transfer 5000*. If the transfer is processed first, money leaves a frozen account. **Solution:** admin commands and money commands share one topic and the same key, because Kafka gives no ordering between separate topics.

**Case 4 — Out-of-order bank webhooks (stretch).** The mock bank sends *Pending* then *Success*, but HTTP delivery reverses them before they reach the producer. Kafka cannot restore order that was lost upstream. **Solution:** per-entity sequence numbers or versions; consumers reject or buffer stale events.

**Case 5 — Cross-account transfers.** The debit (account A) and credit (account B) live on different partitions with no global order. A global order is not needed: per-account order plus a saga is sufficient. Knowing what *not* to order is a key design skill.

### 4.2 Topic Design

| Topic | Key | Events | Notes |
|---|---|---|---|
| wallet.commands | account_id | Transfer, Freeze, Unfreeze | Ordering-critical; admin and money commands share it |
| wallet.credits | to_account_id | CreditRequested | Produced by the outbox relay |
| wallet.txn-lifecycle | txn_id | Initiated, Debited, Credited, Completed, Compensated | Drives status queries |
| wallet.balances | account_id | BalanceSnapshot | Log-compacted; latest balance per account |
| wallet.commands.retry | account_id | Failed commands awaiting retry | Must preserve per-key ordering |
| wallet.commands.dlq | account_id | Poison messages | Manual inspection |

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

### 4.4 Recommended Learning Path

1. **Fundamentals:** exercises 1, 2, and 6 (keys, idempotent producer, idempotent consumer)
2. **Guarantees:** exercises 7 and 9 (transactions, compaction)
3. **Scale problems:** exercises 4, 5, and 8 (hot keys, intra-partition parallelism, retry ordering)
4. **Operations:** exercises 11, 12, and 3 (lag, schemas, repartitioning)
5. **Optional:** exercise 10 (Kafka Streams)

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

> **Note:** The 10K TPS target applies to the architecture and design, not to the developer laptop. Local testing runs on a single machine (20 CPU cores, 16 GB RAM) that cannot run multiple replicas of the application containers. If local tests do not reach 10K TPS because of these hardware limits, **this is not considered a failure**, as long as the correctness criteria pass and the bottleneck is shown to be hardware rather than design (Section 6.4).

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

### 6.4 Local Pass Criteria

1. **Correctness is mandatory and hardware-independent.** Money conservation, no duplicates, no negative balances, and per-account ordering must pass 100% on every run.
2. **Throughput is reported, not required.** Report the maximum sustained TPS achieved locally together with CPU, memory, and disk utilization at that point.
3. **The bottleneck must be identified.** A shortfall is acceptable when the limit is hardware (CPU saturated, disk fsync, load generator saturated, memory pressure). It is a design issue only if the cause is a serial step, a global lock, a single hot partition, or similar.
4. **Scaling evidence.** The scaling curve (Section 5) must show throughput increasing as partitions and consumer threads are added, until a hardware resource saturates. This demonstrates that more hardware would yield more throughput.
5. **Multi-node tests are optional locally.** The broker-failure test and multi-replica API tests may be skipped or run in a reduced form; they are validated by design review.

---

## 7. Milestones

| Week | Goal |
|---|---|
| 1 | Docker Compose stack (Kafka, Postgres, Redis, Schema Registry, Grafana); account seeding and transfer API; naive synchronous version; baseline benchmark |
| 2 | Kafka-based async flow keyed by account; idempotent producer and consumer; exercises 1, 2, 6 |
| 3 | Batching and group commit; outbox relay; cross-partition saga with automatic compensation; scaling curve and maximum local TPS |
| 4 | Kafka transactions, compacted balances topic, key-based parallelism; exercises 5, 7, 9 |
| 5 | Retry ordering, lag monitoring, schema evolution, repartitioning, chaos tests, reconciliation, final benchmark report; exercises 8, 11, 12, 3 (exercise 10 optional) |

---

## 8. References

- Martin Kleppmann, *Designing Data-Intensive Applications* (chapters on partitioning, transactions, and stream processing)
- Apache Kafka documentation: idempotent producer, transactions, and log compaction
- Confluent Parallel Consumer (key-based parallelism within a partition)
- Debezium documentation: outbox event router
- TigerBeetle (a database purpose-built for financial ledgers) — design documentation
- Stripe engineering blog: designing robust APIs with idempotency
