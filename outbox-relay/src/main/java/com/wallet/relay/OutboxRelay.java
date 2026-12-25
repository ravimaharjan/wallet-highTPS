package com.wallet.relay;

import com.wallet.common.KafkaProps;
import com.wallet.common.SchemaInitializer;
import com.wallet.common.StageTimers;
import com.wallet.common.WalletProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import javax.sql.DataSource;

/**
 * Polling outbox relay for the single wallet database.
 *
 * Each cycle is one DB transaction: read unpublished rows in id order (FOR UPDATE SKIP LOCKED), publish them with an
 * idempotent acks=all producer, wait for every ack, then mark them published. A crash between "acked" and "commit"
 * republishes the rows; consumers dedupe by event id, so the effect is still exactly-once.
 */
@Component
public class OutboxRelay implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final DataSource dataSource;
    private final RelayProperties props;
    private final KafkaProducer<String, String> producer;
    private final Counter published;
    private final Timer activeCycleTimer;
    private final Timer idleCycleTimer;
    private final Timer failedCycleTimer;
    private final Timer connectionTimer;
    private final Timer readTimer;
    private final Timer publishTimer;
    private final Timer markTimer;
    private final Timer commitTimer;
    private final List<Thread> threads = new ArrayList<>();
    private volatile boolean running;

    public OutboxRelay(DataSource dataSource, RelayProperties props, WalletProperties wallet, MeterRegistry registry) {
        this.dataSource = dataSource;
        this.props = props;
        this.producer = new KafkaProducer<>(KafkaProps.producer(wallet.kafkaBootstrap()));
        this.published = Counter.builder("wallet.outbox.published").register(registry);
        this.activeCycleTimer = StageTimers.create(registry, "outbox-relay", "cycle_active");
        this.idleCycleTimer = StageTimers.create(registry, "outbox-relay", "cycle_idle");
        this.failedCycleTimer = StageTimers.create(registry, "outbox-relay", "cycle_failed");
        this.connectionTimer = StageTimers.create(registry, "outbox-relay", "db_connection");
        this.readTimer = StageTimers.create(registry, "outbox-relay", "db_read_and_enqueue");
        this.publishTimer = StageTimers.create(registry, "outbox-relay", "kafka_flush_ack");
        this.markTimer = StageTimers.create(registry, "outbox-relay", "db_mark_published");
        this.commitTimer = StageTimers.create(registry, "outbox-relay", "db_commit");
    }

    @Override
    public void start() {
        SchemaInitializer.ensure(dataSource);
        running = true;
        threads.add(Thread.ofPlatform().name("outbox-relay").start(this::loop));
        threads.add(Thread.ofPlatform().name("relay-cleaner").daemon(true).start(this::cleanLoop));
        log.info("outbox relay started");
    }

    private void loop() {
        long idleMs = 2;
        while (running) {
            try {
                int n = relayOnce();
                if (n == 0) {
                    idleMs = Math.min(idleMs * 2, 50);
                    Thread.sleep(idleMs);
                } else {
                    idleMs = 2;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log.error("relay cycle failed", e);
                try { Thread.sleep(500); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); return; }
            }
        }
    }

    private int relayOnce() throws Exception {
        long start = System.nanoTime();
        int result = -1;
        try {
            result = relayOnceInternal();
            return result;
        } finally {
            Timer timer = result < 0 ? failedCycleTimer : result == 0 ? idleCycleTimer : activeCycleTimer;
            timer.record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
        }
    }

    private int relayOnceInternal() throws Exception {
        try (Connection c = StageTimers.call(connectionTimer, dataSource::getConnection)) {
            c.setAutoCommit(false);
            try {
                List<Long> ids = new ArrayList<>();
                List<Future<RecordMetadata>> acks = new ArrayList<>();
                StageTimers.record(readTimer, () -> {
                    try (PreparedStatement ps = c.prepareStatement(
                            "SELECT id, topic, partition_no, msg_key, event_type, payload FROM outbox "
                                    + "WHERE NOT published ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED")) {
                        ps.setInt(1, props.batchSize());
                        try (ResultSet rs = ps.executeQuery()) {
                            while (rs.next()) {
                                ids.add(rs.getLong(1));
                                Integer partition = rs.getObject(3, Integer.class);
                                ProducerRecord<String, String> rec =
                                        new ProducerRecord<>(rs.getString(2), partition, rs.getString(4), rs.getString(6));
                                rec.headers().add("event_type", rs.getString(5).getBytes());
                                acks.add(producer.send(rec));
                            }
                        }
                    }
                });
                if (ids.isEmpty()) {
                    c.rollback();
                    return 0;
                }
                StageTimers.record(publishTimer, () -> {
                    producer.flush();
                    for (Future<RecordMetadata> f : acks) f.get();
                });
                StageTimers.record(markTimer, () -> markPublished(c, ids));
                StageTimers.record(commitTimer, c::commit);
                published.increment(ids.size());
                return ids.size();
            } catch (Throwable t) {
                c.rollback();
                throw t;
            }
        }
    }

    private void markPublished(Connection c, List<Long> ids) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE outbox SET published = true WHERE id = ANY(?)")) {
            ps.setArray(1, c.createArrayOf("bigint", ids.toArray(Long[]::new)));
            ps.executeUpdate();
        }
    }

    /** Published rows are only history; delete them in small chunks so the table stays small. */
    private void cleanLoop() {
        while (running) {
            try {
                Thread.sleep(10_000);
                try (Connection c = dataSource.getConnection(); PreparedStatement ps = c.prepareStatement(
                        "DELETE FROM outbox WHERE id IN (SELECT id FROM outbox WHERE published ORDER BY id LIMIT 20000)")) {
                    ps.executeUpdate();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log.warn("outbox cleanup failed", e);
            }
        }
    }

    @Override
    public void stop() {
        running = false;
        threads.forEach(t -> {
            try { t.join(5_000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        });
        producer.close();
    }

    @Override
    public boolean isRunning() { return running; }
}
