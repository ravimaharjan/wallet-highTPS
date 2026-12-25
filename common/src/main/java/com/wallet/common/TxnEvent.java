package com.wallet.common;

import java.util.UUID;

/** Message on {@link Topics#LIFECYCLE}, keyed by txn_id so one transaction's events stay ordered. */
public record TxnEvent(UUID txnId, Status status, String detail, long ts) {

    /** Ordered roughly by progress; terminal states have rank 3. */
    public enum Status {
        ACCEPTED(0), DEBITED(1), CREDIT_FAILED(2), COMPLETED(3), REJECTED(3), COMPENSATED(3);

        public final int rank;
        Status(int rank) { this.rank = rank; }
        public boolean terminal() { return rank == 3; }
    }

    public static TxnEvent of(UUID txnId, Status status, String detail) {
        return new TxnEvent(txnId, status, detail, System.currentTimeMillis());
    }
}
