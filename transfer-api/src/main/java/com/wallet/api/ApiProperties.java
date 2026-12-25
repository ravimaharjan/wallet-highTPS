package com.wallet.api;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "api")
public record ApiProperties(
        @DefaultValue("86400") long idempotencyTtlSeconds,
        @DefaultValue RateLimit rateLimit,
        @DefaultValue StatusProjector statusProjector) {

    public record RateLimit(@DefaultValue("true") boolean enabled, @DefaultValue("2000") int capacity,
                            @DefaultValue("2000") int refillPerSecond) {}

    public record StatusProjector(@DefaultValue("true") boolean enabled, @DefaultValue("status-projector") String groupId) {}
}
