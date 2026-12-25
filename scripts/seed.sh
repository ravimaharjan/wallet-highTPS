#!/usr/bin/env bash
# FR-1: bulk-seed accounts. DESTRUCTIVE: wipes account and ledger data in the configured schema.
# Usage: scripts/seed.sh [ACCOUNTS=1000000] [BALANCE=1000000]
# Balance is in paisa. Account 0 is the treasury: it holds the negative counter-entry so SUM(ledger)=0 from the start.
# Env: PG_CONTAINER (wallet-postgres)
set -euo pipefail
N=${1:-1000000}; B=${2:-1000000}
PG=${PG_CONTAINER:-wallet-postgres}
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DDL="$ROOT/common/src/main/resources/db/schema.sql"
psql() { docker exec -i "$PG" psql -q -v ON_ERROR_STOP=1 -U wallet -d wallet "$@"; }

echo "seeding $N accounts x balance $B in the wallet database"
{
  echo "SET client_min_messages=warning;"
  cat "$DDL"
  echo "TRUNCATE accounts, ledger_entries, outbox, processed_events, ledger_partition_owners RESTART IDENTITY;"
  echo "INSERT INTO accounts(id, balance)
          SELECT g, $B FROM generate_series(1, $N) g;"
  echo "INSERT INTO ledger_entries(txn_id, account_id, amount, entry_type)
          SELECT gen_random_uuid(), id, balance, 'SEED' FROM accounts;"
  echo "INSERT INTO accounts(id, balance) VALUES (0, -($N::bigint * $B));
        INSERT INTO ledger_entries(txn_id, account_id, amount, entry_type) VALUES (gen_random_uuid(), 0, -($N::bigint * $B), 'SEED');
        ANALYZE;"
} | psql
echo "seed complete"
