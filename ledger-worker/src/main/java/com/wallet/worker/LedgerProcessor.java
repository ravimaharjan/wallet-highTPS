package com.wallet.worker;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.sql.SQLException;
import java.util.List;

/** Applies polled account events to the database; selected with {@code worker.mode} (single or batch). */
interface LedgerProcessor {

    /** Records this consumer as the partition owner, rejecting stale or conflicting ownership. */
    void claimPartition(int partition, String groupId, int generation, String memberId) throws SQLException;

    /**
     * Applies the records of one partition. The caller commits the Kafka offsets only after this returns,
     * and replays the whole list if it throws.
     */
    void process(int partition, String groupId, int generation, String memberId,
                 List<ConsumerRecord<String, String>> records) throws Exception;
}
