
## Data Model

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
