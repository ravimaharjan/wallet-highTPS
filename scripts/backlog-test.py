#!/usr/bin/env python3
"""Destructive fixed-backlog benchmark for the local Docker Compose setup."""

import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parent.parent
TOPIC = "wallet.account-events"
GROUP = "ledger-workers"
PARTITIONS = 32


def run(*args, capture=True, env=None):
    return subprocess.run(
        args, cwd=ROOT, env=env, check=True, text=True,
        stdout=subprocess.PIPE if capture else None,
    ).stdout


def sql(query):
    return run("docker", "exec", "wallet-postgres", "psql", "-X", "-A", "-t",
               "-v", "ON_ERROR_STOP=1", "-U", "wallet", "-d", "wallet", "-c", query).strip()


def snapshot():
    # Flush pending PostgreSQL statistics before reading cumulative DB and WAL counters.
    sql("SELECT pg_stat_force_next_flush()")
    db = json.loads(sql("SELECT row_to_json(s) FROM (SELECT xact_commit, stats_reset "
                        "FROM pg_stat_database WHERE datname=current_database()) s"))
    wal = json.loads(sql("SELECT row_to_json(s) FROM (SELECT wal_records, wal_bytes, stats_reset "
                         "FROM pg_stat_wal) s"))
    return db, wal


def lag():
    # Missing partitions or unknown offsets cannot safely be treated as zero lag.
    output = run("docker", "exec", "wallet-kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                 "--bootstrap-server", "localhost:19092", "--describe", "--group", GROUP)
    rows = [line.split() for line in output.splitlines() if TOPIC in line.split()]
    if len(rows) != PARTITIONS:
        raise RuntimeError(f"Expected {PARTITIONS} consumer partitions, found {len(rows)}")
    total = 0
    for row in rows:
        if len(row) < 6 or not row[5].isdigit():
            raise RuntimeError("Cannot determine consumer lag: " + " ".join(row))
        total += int(row[5])
    return total


def sample_cpu(stop, values, errors):
    while not stop.is_set():
        try:
            output = run("docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}", "wallet-postgres")
            values.append(float(output.strip().removesuffix("%")))
        except (subprocess.CalledProcessError, ValueError) as error:
            errors.append(str(error))
            return
        stop.wait(2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", required=True, choices=("batch", "single"))
    parser.add_argument("--events", type=int, default=50000, help="transfer commands (default: 50000)")
    parser.add_argument("--timeout", type=int, default=1800, help="maximum drain seconds (default: 1800)")
    parser.add_argument("--confirm-reset", action="store_true", help="acknowledge deletion of wallet data and topics")
    args = parser.parse_args()
    if not 1 <= args.events <= 999000:
        parser.error("--events must be between 1 and 9990000")
    if args.timeout < 1:
        parser.error("--timeout must be positive")
    if not args.confirm_reset:
        parser.error("--confirm-reset is required: this deletes wallet data, Kafka topics and Redis data")
    if os.environ.get("PARTITIONS", "32") != "32" or os.environ.get("WORKER_GROUP", GROUP) != GROUP:
        parser.error("this benchmark requires PARTITIONS=32 and WORKER_GROUP=ledger-workers")

    # Compile before the destructive reset so missing build prerequisites fail early.
    with tempfile.TemporaryDirectory(prefix="wallet-backlog-") as temp:
        jar = Path(temp) / "kafka-clients.jar"
        run("docker", "cp", "wallet-kafka:/opt/kafka/libs/kafka-clients-3.8.0.jar", str(jar))
        run("javac", "--release", "21", "-cp", str(jar), "-d", temp,
            str(ROOT / "loadtest" / "BacklogProducer.java"))
        execute(args, temp)


def execute(args, compiled_dir):
    env = dict(os.environ, WORKER_MODE=args.mode, PARTITIONS="32", WORKER_GROUP=GROUP)
    # Reset the seed and consumer group so each run starts with the same state.
    print("Resetting development data and preparing the fixed backlog...", flush=True)
    run("scripts/reset.sh", "100000", "1000000", env=env, capture=False)
    run("docker", "compose", "--profile", "app", "stop", "transfer-api", "ledger-worker", "outbox-relay",
        env=env, capture=False)
    groups = run("docker", "exec", "wallet-kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                 "--bootstrap-server", "localhost:19092", "--list").splitlines()
    if GROUP in groups:
        run("docker", "exec", "wallet-kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", "localhost:19092", "--delete", "--group", GROUP, capture=False)
    sql("TRUNCATE ledger_partition_owners")

    # Preload deterministic, explicitly partitioned commands while the worker is stopped.
    remote = f"/tmp/BacklogProducer-{uuid.uuid4().hex}/BacklogProducer.class"
    remote_dir = remote.rsplit("/", 1)[0]
    run("docker", "exec", "wallet-kafka", "mkdir", remote_dir)
    try:
        run("docker", "cp", str(Path(compiled_dir) / "BacklogProducer.class"), f"wallet-kafka:{remote}")
        run("docker", "exec", "wallet-kafka", "java", "-cp", f"/opt/kafka/libs/*:{remote_dir}",
            "BacklogProducer", str(args.events), str(PARTITIONS), capture=False)
    finally:
        run("docker", "exec", "wallet-kafka", "rm", "-f", remote)
        run("docker", "exec", "wallet-kafka", "rmdir", remote_dir)

    # Verify the full backlog exists before starting any processing.
    offsets = run("docker", "exec", "wallet-kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                  "--bootstrap-server", "localhost:19092", "--topic", TOPIC)
    lines = [line.rsplit(":", 2) for line in offsets.splitlines() if line.startswith(TOPIC + ":")]
    if len(lines) != PARTITIONS or sum(int(line[2]) for line in lines) != args.events:
        raise RuntimeError("Kafka topic does not contain exactly the requested backlog: " + offsets)

    # The relay must run to publish credit events generated by the debit transactions.
    run("docker", "compose", "--profile", "app", "up", "-d", "--no-deps", "outbox-relay", env=env)
    relay_id = run("docker", "compose", "ps", "-q", "outbox-relay", env=env).strip()
    started = run("docker", "inspect", "-f", "{{.State.StartedAt}}", relay_id).strip()
    for _ in range(60):
        logs = run("docker", "logs", "--since", started, relay_id)
        if "outbox relay started" in logs:
            break
        time.sleep(2)
    else:
        raise RuntimeError("Outbox relay did not become ready")

    # Measure PostgreSQL counters and CPU across the drain, including worker startup.
    before_db, before_wal = snapshot()
    stop, cpu, errors = threading.Event(), [], []
    sampler = threading.Thread(target=sample_cpu, args=(stop, cpu, errors))
    sampler.start()
    try:
        start = time.monotonic()
        run("docker", "compose", "--profile", "app", "up", "-d", "--no-deps", "ledger-worker", env=env)
        worker_id = run("docker", "compose", "ps", "-q", "ledger-worker", env=env).strip()
        configured = run("docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}",
                         worker_id).splitlines()
        if f"WORKER_MODE={args.mode}" not in configured:
            raise RuntimeError("Worker mode does not match requested mode")
        while True:
            state = sql("SELECT count(*) FILTER (WHERE entry_type='DEBIT'), "
                        "count(*) FILTER (WHERE entry_type='CREDIT'), "
                        "(SELECT count(*) FROM outbox WHERE NOT published) "
                        "FROM ledger_entries WHERE entry_type IN ('DEBIT','CREDIT')")
            debits, credits, pending = map(int, state.split("|"))
            elapsed = time.monotonic() - start
            print(f"{elapsed:.1f}s: debits={debits} credits={credits} unpublished={pending}", flush=True)
            if debits > args.events or credits > args.events:
                raise RuntimeError("More ledger entries than expected; another producer may be active")
            # Both ledger legs, the outbox, and Kafka offsets must be complete.
            if debits == credits == args.events and pending == 0 and lag() == 0:
                elapsed = time.monotonic() - start
                break
            if elapsed >= args.timeout:
                raise RuntimeError(f"Drain timed out after {elapsed:.1f}s")
            if run("docker", "inspect", "-f", "{{.State.Running}}", worker_id).strip() != "true":
                raise RuntimeError("Ledger worker stopped before the backlog drained")
            time.sleep(2)
    finally:
        stop.set()
        sampler.join()
    if errors or not cpu:
        raise RuntimeError("PostgreSQL CPU sampling failed: " + "; ".join(errors))
    after_db, after_wal = snapshot()
    if before_db["stats_reset"] != after_db["stats_reset"] or before_wal["stats_reset"] != after_wal["stats_reset"]:
        raise RuntimeError("PostgreSQL statistics were reset during the test")
    commits = after_db["xact_commit"] - before_db["xact_commit"]
    records = after_wal["wal_records"] - before_wal["wal_records"]
    wal_bytes = int(after_wal["wal_bytes"]) - int(before_wal["wal_bytes"])
    if min(commits, records, wal_bytes) < 0:
        raise RuntimeError("PostgreSQL statistics decreased during the test")
    # Reconcile after measuring so these expensive checks do not affect drain time.
    integrity = sql(
        "SELECT (SELECT count(*) FROM accounts WHERE balance < 0 AND id <> 0), "
        "(SELECT count(*) FROM accounts a LEFT JOIN "
        "(SELECT account_id, sum(amount) s FROM ledger_entries GROUP BY account_id) l "
        "ON l.account_id=a.id WHERE a.balance<>coalesce(l.s,0)), "
        "(SELECT count(*) FROM (SELECT txn_id FROM ledger_entries WHERE entry_type<>'SEED' "
        "GROUP BY txn_id HAVING count(*) FILTER (WHERE entry_type='DEBIT') <> 1 "
        "OR count(*) FILTER (WHERE entry_type='CREDIT') <> 1 OR sum(amount) <> 0) t), "
        "(SELECT coalesce(sum(amount),0) FROM ledger_entries), "
        "(SELECT coalesce(sum(balance),0) FROM accounts)"
    )
    if integrity != "0|0|0|0|0":
        raise RuntimeError(f"Ledger reconciliation failed: {integrity}")
    print(f"\nMode: {args.mode}\nTransfers committed: {credits}\n"
          f"Observed drain time: {elapsed:.2f} s\nTransfers/s: {credits / elapsed:.2f}\n"
          f"DB commits: {commits}\nWAL records: {records}\nWAL bytes: {wal_bytes}\n"
          f"Average DB CPU: {statistics.mean(cpu):.2f}% ({len(cpu)} samples)\n"
          "Time includes worker startup and drain polling. DB statistics include relay and monitoring activity.\n"
          "Ledger reconciliation: PASS")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, subprocess.CalledProcessError, OSError, ValueError) as error:
        print(f"Backlog benchmark failed: {error}", file=sys.stderr)
        sys.exit(1)
