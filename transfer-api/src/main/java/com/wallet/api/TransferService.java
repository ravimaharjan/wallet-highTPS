package com.wallet.api;

import com.wallet.common.TxnEvent;
import com.wallet.common.WalletCommand;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.UUID;

@Service
public class TransferService {

    public record Accepted(UUID txnId, boolean replay) {}

    private final StringRedisTemplate redis;
    private final CommandPublisher publisher;
    private final Duration ttl;

    public TransferService(StringRedisTemplate redis, CommandPublisher publisher, ApiProperties props) {
        this.redis = redis;
        this.publisher = publisher;
        this.ttl = Duration.ofSeconds(props.idempotencyTtlSeconds());
    }

    /**
     * FR-6: the first request with an idempotency key wins the SETNX and publishes; every retry gets the stored txn_id.
     * If publishing fails the key is released so the client can retry safely.
     */
    public Accepted submit(String idempotencyKey, long from, long to, long amount) {
        UUID txnId = UUID.randomUUID();
        String idemKey = "idem:" + idempotencyKey;
        Boolean won = redis.opsForValue().setIfAbsent(idemKey, txnId.toString(), ttl);
        if (!Boolean.TRUE.equals(won)) {
            String existing = redis.opsForValue().get(idemKey);
            if (existing != null) return new Accepted(UUID.fromString(existing), true);
            // key expired between the two calls: extremely unlikely, treat as a fresh request
            redis.opsForValue().setIfAbsent(idemKey, txnId.toString(), ttl);
        }
        try {
            publisher.publish(WalletCommand.transfer(txnId, from, to, amount));
        } catch (RuntimeException e) {
            redis.delete(idemKey);
            throw e;
        }
        // NX: never overwrite a later status the projector may already have written.
        redis.opsForValue().setIfAbsent(StatusProjector.statusKey(txnId), TxnEvent.Status.ACCEPTED.name(), ttl);
        return new Accepted(txnId, false);
    }
}
