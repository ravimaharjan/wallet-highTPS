package com.wallet.api;

import com.wallet.common.Json;
import com.wallet.common.KafkaProps;
import com.wallet.common.Topics;
import com.wallet.common.TxnEvent;
import com.wallet.common.WalletProperties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

/**
 * Consumes wallet.txn-lifecycle (keyed by txn_id, so one transaction's events arrive in order) and projects the
 * latest state into Redis for GET /transfers/{id} (FR-5). Writes are monotonic by rank, so redelivery is harmless.
 */
@Component
public class StatusProjector implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(StatusProjector.class);

    private final WalletProperties wallet;
    private final ApiProperties api;
    private final StringRedisTemplate redis;
    private Thread thread;
    private volatile boolean running;

    public StatusProjector(WalletProperties wallet, ApiProperties api, StringRedisTemplate redis) {
        this.wallet = wallet;
        this.api = api;
        this.redis = redis;
    }

    public static String statusKey(UUID txnId) { return "txn:" + txnId; }

    @Override
    public void start() {
        if (!api.statusProjector().enabled()) return;
        running = true;
        thread = Thread.ofPlatform().name("status-projector").start(this::loop);
    }

    private void loop() {
        try (KafkaConsumer<String, String> c =
                     new KafkaConsumer<>(KafkaProps.consumer(wallet.kafkaBootstrap(), api.statusProjector().groupId(), 1000))) {
            c.subscribe(List.of(Topics.LIFECYCLE));
            while (running) {
                try {
                    ConsumerRecords<String, String> recs = c.poll(Duration.ofMillis(200));
                    if (recs.isEmpty()) continue;
                    // pipeline all writes of this poll in one round trip
                    redis.executePipelined((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                        for (ConsumerRecord<String, String> r : recs) {
                            try {
                                TxnEvent e = Json.read(r.value(), TxnEvent.class);
                                String v = e.detail() == null ? e.status().name() : e.status().name() + ":" + e.detail();
                                conn.stringCommands().set(statusKey(e.txnId()).getBytes(), v.getBytes(),
                                        org.springframework.data.redis.core.types.Expiration.seconds(api.idempotencyTtlSeconds()),
                                        org.springframework.data.redis.connection.RedisStringCommands.SetOption.UPSERT);
                            } catch (Exception ex) {
                                log.warn("bad lifecycle event at offset {}", r.offset());
                            }
                        }
                        return null;
                    });
                    c.commitSync();
                } catch (Exception e) {
                    log.error("status projector cycle failed", e);
                    Thread.sleep(500);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void stop() {
        running = false;
        if (thread != null) {
            try { thread.join(5_000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }

    @Override
    public boolean isRunning() { return running; }
}
