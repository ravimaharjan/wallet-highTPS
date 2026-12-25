<h3 align="center">Fixed Kafka backlog benchmark</h3>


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