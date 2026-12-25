package com.wallet.common;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

@AutoConfiguration
@EnableConfigurationProperties(WalletProperties.class)
public class WalletCommonConfig {

    @Bean
    public Topology topology(WalletProperties p) {
        return new Topology(p.partitions());
    }

    @Bean(destroyMethod = "close")
    public HikariDataSource dataSource(WalletProperties p) {
        HikariConfig config = new HikariConfig();
        config.setPoolName("wallet-db");
        config.setJdbcUrl(p.db().url());
        config.setUsername(p.db().username());
        config.setPassword(p.db().password());
        config.setMaximumPoolSize(p.db().poolSize());
        config.setMinimumIdle(1);
        config.setInitializationFailTimeout(-1);
        config.setAutoCommit(true);
        return new HikariDataSource(config);
    }
}
