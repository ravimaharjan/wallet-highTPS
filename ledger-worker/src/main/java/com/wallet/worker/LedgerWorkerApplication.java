package com.wallet.worker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(WorkerProperties.class)
public class LedgerWorkerApplication {
    public static void main(String[] args) {
        SpringApplication.run(LedgerWorkerApplication.class, args);
    }
}
