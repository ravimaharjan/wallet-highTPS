package com.wallet.api;

import com.wallet.common.AccountEvent;
import com.wallet.common.Json;
import com.wallet.common.KafkaProps;
import com.wallet.common.StageTimers;
import com.wallet.common.Topology;
import com.wallet.common.Topics;
import com.wallet.common.WalletCommand;
import com.wallet.common.WalletProperties;
import jakarta.annotation.PreDestroy;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Publishes commands to wallet.account-events with an EXPLICIT partition = account % partitions, so the partition
 * (and hence the single-writer worker) is a pure function of the account id.
 * The call blocks (cheaply, on a virtual thread) until the broker acked with acks=all: an HTTP 202 means durable.
 */
@Component
public class CommandPublisher {

    private final KafkaProducer<String, String> producer;
    private final Topology topology;
    private final Timer publishTimer;

    public CommandPublisher(WalletProperties props, Topology topology, MeterRegistry registry) {
        this.producer = new KafkaProducer<>(KafkaProps.producer(props.kafkaBootstrap()));
        this.topology = topology;
        this.publishTimer = StageTimers.create(registry, "transfer-api", "kafka_publish_ack");
    }

    public void publish(WalletCommand cmd) {
        String key = Long.toString(cmd.account());
        ProducerRecord<String, String> rec =
                new ProducerRecord<>(Topics.ACCOUNT_EVENTS, topology.partitionOf(cmd.account()), key,
                        Json.write(AccountEvent.command(cmd)));
        long start = System.nanoTime();
        try {
            producer.send(rec).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PublishException(e);
        } catch (ExecutionException e) {
            throw new PublishException(e.getCause());
        } finally {
            publishTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    @PreDestroy
    void close() { producer.close(); }

    public static class PublishException extends RuntimeException {
        public PublishException(Throwable cause) { super("kafka publish failed", cause); }
    }
}
