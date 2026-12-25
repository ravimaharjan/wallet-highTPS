package com.wallet.common;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "wallet")
public record WalletProperties(
        @DefaultValue("32") int partitions,
        @DefaultValue("localhost:9092") String kafkaBootstrap,
        @DefaultValue Db db) {

    public record Db(
            @DefaultValue("jdbc:postgresql://localhost:5432/wallet?reWriteBatchedInserts=true") String url,
            @DefaultValue("wallet") String username,
            @DefaultValue("wallet") String password,
            @DefaultValue("8") int poolSize) {}
}
