package com.wallet.api;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(ApiProperties.class)
public class TransferApiApplication {
    public static void main(String[] args) {
        SpringApplication.run(TransferApiApplication.class, args);
    }
}
