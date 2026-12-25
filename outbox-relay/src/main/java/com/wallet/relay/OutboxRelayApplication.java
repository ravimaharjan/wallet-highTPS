package com.wallet.relay;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(RelayProperties.class)
public class OutboxRelayApplication {
    public static void main(String[] args) {
        SpringApplication.run(OutboxRelayApplication.class, args);
    }
}
