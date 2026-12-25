# Runtime Workflow

The wallet uses Kafka for account-event ordering and one PostgreSQL database for account state, ledger entries, deduplication, and the transactional outbox.

```text
transfer-api --wallet.account-events--> ledger-worker
                                             |
                                             | account changes + outbox rows
                                             v
                                      PostgreSQL (public)
                                             |
                                             v
                                      outbox-relay
                                             |
                       wallet.account-events / wallet.txn-lifecycle
```

## Start the project

To run applications locally from the IDE or Maven without packaging application JARs, see [Run applications locally](README.md#run-applications-locally). To run the application containers instead, build with Java 21 in Docker:

```bash
scripts/mvn.sh clean package
docker compose up -d kafka postgres redis
docker compose up kafka-init
scripts/seed.sh 100000 1000000
docker compose --profile app up -d --build
```

`scripts/seed.sh` takes account count and starting balance (in the smallest currency unit). Seeding is destructive to wallet tables in the configured PostgreSQL schema. The application creates missing tables in the default `public` schema.

## transfer-api

The API accepts transfers and publishes commands to `wallet.account-events`. Commands are keyed and explicitly routed to the Kafka partition for the account. The API reads account balances from PostgreSQL; Redis is used by the current API for idempotency, rate limits, and projected transfer status.

| Endpoint | Purpose |
|---|---|
| `POST /transfers` | Accept a transfer and return its transaction ID |
| `GET /transfers/{id}` | Return the latest projected transaction status |
| `GET /accounts/{id}` | Read an account balance and status |
| `POST /admin/accounts/{id}/freeze` | Queue an account freeze command |
| `POST /admin/accounts/{id}/unfreeze` | Queue an account unfreeze command |

The API listens on `localhost:8080`. `StatusProjector` consumes `wallet.txn-lifecycle` and stores status updates in Redis.

## ledger-worker

`WorkerSupervisor` starts `WORKER_CONCURRENCY` Kafka consumers in the configured group. Kafka's group coordinator dynamically assigns the topic partitions across all worker processes. For example, two containers with 16 consumers each share the topic's 32 partitions.

Each consumer processes its assigned records serially. `EventProcessor` checks the database ownership fence and event deduplication ID, then applies the account change, ledger entry, and any outbox/lifecycle records in one PostgreSQL transaction. The Kafka offset is committed after that transaction succeeds.

Run more worker containers with:

```bash
docker compose --profile app up -d --scale ledger-worker=2
```

The worker's management endpoints are exposed on port `8081` inside the container.

## outbox-relay

The relay polls unpublished rows from the single PostgreSQL outbox, publishes each message to its recorded Kafka topic and partition, waits for broker acknowledgements, then marks those rows published. A crash after Kafka acknowledges but before the database commit can cause a message to be published again; consumers deduplicate using event IDs.

Run one relay instance:

```bash
docker compose --profile app up -d --build outbox-relay
```

Its management endpoints are exposed on port `8082` inside the container.

## Reconciliation and cleanup

After processing has drained, verify that Kafka has no consumer lag and the `outbox` table has no unpublished rows, then run:

```bash
scripts/wait-drained.sh
scripts/reconcile.sh
```

`scripts/reset.sh [ACCOUNTS] [BALANCE]` stops the applications, recreates the Kafka topics, flushes Redis, and reseeds the wallet tables. It is destructive.

The application uses the default `public` schema. Existing database data is not migrated automatically; migrate any data that must be retained before running the new version.
