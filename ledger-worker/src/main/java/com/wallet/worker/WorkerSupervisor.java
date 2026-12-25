package com.wallet.worker;

import com.wallet.common.SchemaInitializer;
import com.wallet.common.WalletProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;

/**
 * Starts consumer group members; Kafka assigns partitions across all worker processes.
 */
@Component
public class WorkerSupervisor implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(WorkerSupervisor.class);

    private final WalletProperties wallet;
    private final WorkerProperties props;
    private final DataSource dataSource;
    private final LedgerProcessor processor;
    private final List<PartitionWorker> workers = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();
    private volatile boolean running;

    public WorkerSupervisor(WalletProperties wallet, WorkerProperties props, DataSource dataSource, LedgerProcessor processor) {
        this.wallet = wallet;
        this.props = props;
        this.dataSource = dataSource;
        this.processor = processor;
    }

    @Override
    public void start() {
        SchemaInitializer.ensure(dataSource);
        for (int i = 0; i < props.concurrency(); i++) {
            PartitionWorker w = new PartitionWorker(wallet, props, processor);
            Thread t = Thread.ofPlatform().name("ledger-consumer-" + i).daemon(false).unstarted(w);
            workers.add(w);
            threads.add(t);
        }
        threads.forEach(Thread::start);
        running = true;
        log.info("started {} consumers in group {} (mode={}, max poll records={})",
                workers.size(), props.groupId(), props.mode(), props.maxPollRecords());
    }

    @Override
    public void stop() {
        workers.forEach(PartitionWorker::shutdown);
        for (Thread t : threads) {
            try { t.join(10_000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        running = false;
    }

    @Override
    public boolean isRunning() { return running && threads.stream().allMatch(Thread::isAlive); }
}
