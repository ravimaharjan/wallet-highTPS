package com.wallet.common;

import java.util.UUID;

/**
 * Account event always keyed/partitioned by {@code account}.
 *
 * @param account      the account whose partition must process this command (sender for TRANSFER/COMPENSATE)
 * @param counterparty the other side of a transfer (receiver), 0 when not applicable
 * @param eventId      dedup id; deterministic where a command can be re-emitted
 */
public record WalletCommand(Type type, UUID eventId, UUID txnId, long account, long counterparty, long amount, long ts) {

    public enum Type { TRANSFER, FREEZE, UNFREEZE, COMPENSATE }

    public static WalletCommand transfer(UUID txnId, long from, long to, long amount) {
        return new WalletCommand(Type.TRANSFER, txnId, txnId, from, to, amount, System.currentTimeMillis());
    }

    public static WalletCommand admin(Type type, long account) {
        return new WalletCommand(type, UUID.randomUUID(), null, account, 0, 0, System.currentTimeMillis());
    }

    public static WalletCommand compensate(UUID txnId, long from, long to, long amount) {
        return new WalletCommand(Type.COMPENSATE, Ids.derive(txnId, "comp"), txnId, from, to, amount, System.currentTimeMillis());
    }
}
