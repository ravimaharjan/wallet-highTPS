package com.wallet.worker;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "worker")
public record WorkerProperties(
        @DefaultValue("16") int concurrency,
        @DefaultValue("ledger-workers") String groupId,
        @DefaultValue("300000") int maxPollIntervalMs,
        @DefaultValue("batch") String mode,
        @DefaultValue("500") int batchSize) {
    @ConstructorBinding
    public WorkerProperties {
        if (concurrency < 1 || maxPollIntervalMs < 1 || batchSize < 1 || groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("worker concurrency, max poll interval and batch size must be positive and group-id must be set");
        }
        if (!"single".equals(mode) && !"batch".equals(mode)) {
            throw new IllegalArgumentException("worker.mode must be 'single' or 'batch', got: " + mode);
        }
    }

    public WorkerProperties(int concurrency, String groupId, int maxPollIntervalMs) {
        this(concurrency, groupId, maxPollIntervalMs, "batch", 500);
    }

    /** Records fetched per poll: one in single mode so each event is committed on its own. */
    public int maxPollRecords() {
        return "batch".equals(mode) ? batchSize : 1;
    }
}
