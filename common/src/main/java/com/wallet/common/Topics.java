package com.wallet.common;

/** Kafka topic names and the key each topic is partitioned by (design doc section 4.2). */
public final class Topics {
    private Topics() {}

    /** key = account_id; all account-affecting events use the same partition mapping. */
    public static final String ACCOUNT_EVENTS = "wallet.account-events";
    /** key = account_id. Transfer, Freeze, Unfreeze and Compensate share it so they stay ordered per account. */
    public static final String COMMANDS = "wallet.commands";
    /** key = to_account_id. Produced by the outbox relay. */
    public static final String CREDITS = "wallet.credits";
    /** key = txn_id. Drives status queries. */
    public static final String LIFECYCLE = "wallet.txn-lifecycle";
    /** key = account_id, log compacted. Latest balance per account. */
    public static final String BALANCES = "wallet.balances";
    public static final String COMMANDS_RETRY = "wallet.commands.retry";
    public static final String COMMANDS_DLQ = "wallet.commands.dlq";
}
