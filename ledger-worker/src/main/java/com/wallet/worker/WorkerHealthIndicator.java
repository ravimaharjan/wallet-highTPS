package com.wallet.worker;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component
class WorkerHealthIndicator implements HealthIndicator {
    private final WorkerSupervisor supervisor;

    WorkerHealthIndicator(WorkerSupervisor supervisor) {
        this.supervisor = supervisor;
    }

    @Override
    public Health health() {
        return supervisor.isRunning() ? Health.up().build() : Health.down().withDetail("consumers", "not running").build();
    }
}
