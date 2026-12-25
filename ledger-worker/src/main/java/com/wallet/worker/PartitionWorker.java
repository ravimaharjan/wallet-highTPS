package com.wallet.worker;

import com.wallet.common.KafkaProps;
import com.wallet.common.Topics;
import com.wallet.common.WalletProperties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/** One consumer-group member. Each assigned partition is processed serially. */
class PartitionWorker implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(PartitionWorker.class);

    private final WalletProperties wallet;
    private final WorkerProperties props;
    private final LedgerProcessor processor;
    private volatile boolean running = true;
    private volatile KafkaConsumer<String, String> consumer;

    PartitionWorker(WalletProperties wallet, WorkerProperties props, LedgerProcessor processor) {
        this.wallet = wallet;
        this.props = props;
        this.processor = processor;
    }

    void shutdown() {
        running = false;
        KafkaConsumer<String, String> current = consumer;
        if (current != null) current.wakeup();
    }

    @Override
    public void run() {
        Map<String, Object> cfg = KafkaProps.consumer(wallet.kafkaBootstrap(), props.groupId(), props.maxPollRecords());
        cfg.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, props.maxPollIntervalMs());
        // Eager rebalancing reclaims every partition with the new generation.
        cfg.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RangeAssignor.class.getName());
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(cfg)) {
            consumer = c;
            int actualPartitions = c.partitionsFor(Topics.ACCOUNT_EVENTS).size();
            if (actualPartitions != wallet.partitions()) {
                throw new IllegalStateException("account-events has " + actualPartitions
                        + " partitions, but wallet.partitions is " + wallet.partitions());
            }
            c.subscribe(List.of(Topics.ACCOUNT_EVENTS), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    log.info("revoked partitions {}", partitions);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    ConsumerGroupMetadata owner = c.groupMetadata();
                    for (TopicPartition tp : partitions) {
                        try {
                            processor.claimPartition(tp.partition(), owner.groupId(), owner.generationId(), owner.memberId());
                        } catch (SQLException e) {
                            throw new IllegalStateException("cannot claim " + tp, e);
                        }
                    }
                    log.info("assigned partitions {} in generation {}", partitions, owner.generationId());
                }
            });
            long backoffMs = 100;
            while (running) {
                ConsumerRecords<String, String> records = c.poll(Duration.ofMillis(200));
                if (records.isEmpty()) continue;
                ConsumerGroupMetadata owner = c.groupMetadata();
                for (TopicPartition tp : records.partitions()) {
                    if (!running) break;
                    List<ConsumerRecord<String, String>> batch = records.records(tp);
                    try {
                        processor.process(tp.partition(), owner.groupId(), owner.generationId(), owner.memberId(), batch);
                        c.commitSync(Map.of(tp, new OffsetAndMetadata(batch.get(batch.size() - 1).offset() + 1)));
                        backoffMs = 100;
                    } catch (WakeupException e) {
                        throw e;
                    } catch (InterruptedException e) {
                        throw e;
                    } catch (Exception e) {
                        long first = batch.get(0).offset();
                        log.error("processing or offset commit failed for {} at {}; retrying", tp, first, e);
                        c.seek(tp, first);
                        if (running) Thread.sleep(backoffMs);
                        backoffMs = Math.min(backoffMs * 2, 5_000);
                    }
                }
            }
        } catch (WakeupException e) {
            if (running) log.error("consumer unexpectedly interrupted", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.error("ledger consumer stopped unexpectedly", e);
        } finally {
            consumer = null;
        }
    }
}
