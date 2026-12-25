package com.wallet.common;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.concurrent.TimeUnit;

/** Timers for bounded pipeline stages, including unsuccessful attempts. */
public final class StageTimers {
    private StageTimers() {}

    public static Timer create(MeterRegistry registry, String component, String stage) {
        return Timer.builder("wallet.stage.duration")
                .tag("component", component)
                .tag("stage", stage)
                .publishPercentileHistogram()
                .register(registry);
    }

    @FunctionalInterface
    public interface Operation<T, E extends Exception> {
        T run() throws E;
    }

    @FunctionalInterface
    public interface Action<E extends Exception> {
        void run() throws E;
    }

    public static <T, E extends Exception> T call(Timer timer, Operation<T, E> operation) throws E {
        long start = System.nanoTime();
        try {
            return operation.run();
        } finally {
            timer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    public static <E extends Exception> void record(Timer timer, Action<E> action) throws E {
        call(timer, () -> {
            action.run();
            return null;
        });
    }
}
