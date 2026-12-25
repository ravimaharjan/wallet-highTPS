package com.wallet.common;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

public final class Ids {
    private Ids() {}

    /** Deterministic id for a step of a transaction, so a re-emitted event carries the same dedup id. */
    public static UUID derive(UUID txnId, String step) {
        return UUID.nameUUIDFromBytes((txnId + ":" + step).getBytes(StandardCharsets.UTF_8));
    }
}
