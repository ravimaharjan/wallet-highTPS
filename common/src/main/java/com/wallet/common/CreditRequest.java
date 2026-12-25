package com.wallet.common;

import java.util.UUID;

/** Account event keyed by {@code to}. Written to the outbox by the debit transaction. */
public record CreditRequest(UUID eventId, UUID txnId, long from, long to, long amount, long ts) {

    public static CreditRequest of(UUID txnId, long from, long to, long amount) {
        return new CreditRequest(Ids.derive(txnId, "credit"), txnId, from, to, amount, System.currentTimeMillis());
    }
}
