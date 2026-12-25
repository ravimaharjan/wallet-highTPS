-- Wallet schema. Money is stored in the smallest currency unit (paisa); never use floating point.

CREATE TABLE IF NOT EXISTS accounts (
    id          BIGINT PRIMARY KEY,
    balance     BIGINT      NOT NULL,
    status      VARCHAR(10) NOT NULL DEFAULT 'ACTIVE',        -- ACTIVE | FROZEN | CLOSED
    version     BIGINT      NOT NULL DEFAULT 0,               -- safety net for the single-writer assumption
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT balance_non_negative CHECK (balance >= 0 OR id = 0)   -- id 0 is the treasury / seed counter-party
);

-- Append-only double-entry ledger. Debit is negative, credit positive.
CREATE TABLE IF NOT EXISTS ledger_entries (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    txn_id     UUID        NOT NULL,
    account_id BIGINT      NOT NULL,
    amount     BIGINT      NOT NULL,
    entry_type VARCHAR(16) NOT NULL,                           -- DEBIT | CREDIT | COMPENSATION | SEED | TOPUP
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: written in the same DB transaction as the state change, relayed to Kafka.
CREATE TABLE IF NOT EXISTS outbox (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic        VARCHAR(64) NOT NULL,
    partition_no INT,                                          -- explicit partition for account-keyed topics, NULL = hash(key)
    msg_key      VARCHAR(64) NOT NULL,
    event_type   VARCHAR(32) NOT NULL,
    payload      TEXT        NOT NULL,
    published    BOOLEAN     NOT NULL DEFAULT FALSE,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE NOT published;

-- Inserted in the same transaction as the effect: reprocessing an event becomes a no-op.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID PRIMARY KEY
);

-- A newer Kafka group generation fences an older owner before it can modify this partition.
CREATE TABLE IF NOT EXISTS ledger_partition_owners (
    partition_no INT PRIMARY KEY,
    group_id TEXT NOT NULL,
    generation INT NOT NULL,
    member_id TEXT NOT NULL
);
