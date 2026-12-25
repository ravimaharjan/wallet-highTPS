package com.wallet.relay;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "relay")
public record RelayProperties(@DefaultValue("1000") int batchSize) {}
