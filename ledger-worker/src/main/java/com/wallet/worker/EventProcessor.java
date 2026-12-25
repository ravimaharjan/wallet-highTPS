package com.wallet.worker;

import com.wallet.common.AccountEvent;
import com.wallet.common.CreditRequest;
import com.wallet.common.Json;
import com.wallet.common.KafkaProps;
import com.wallet.common.Topics;
import com.wallet.common.Topology;
import com.wallet.common.TxnEvent;
import com.wallet.common.WalletCommand;
import com.wallet.common.WalletProperties;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import javax.sql.DataSource;

/** Applies one account event in one database transaction. */
@Component
@ConditionalOnProperty(name = "worker.mode", havingValue = "single")
public class EventProcessor implements LedgerProcessor {
    private static final Logger log = LoggerFactory.getLogger(EventProcessor.class);

    private final DataSource dataSource;
    private final Topology topology;
    private final Producer<String, String> dlqProducer;
    private final MeterRegistry metrics;

    /** Creates the processor and its dead-letter producer from the wallet Kafka settings. */
    @Autowired
    public EventProcessor(DataSource dataSource, Topology topology, WalletProperties wallet, MeterRegistry metrics) {
        this(dataSource, topology, new KafkaProducer<>(KafkaProps.producer(wallet.kafkaBootstrap())), metrics);
    }

    /** Creates the processor with an injected producer, primarily for tests. */
    EventProcessor(DataSource dataSource, Topology topology, Producer<String, String> dlqProducer, MeterRegistry metrics) {
        this.dataSource = dataSource;
        this.topology = topology;
        this.dlqProducer = dlqProducer;
        this.metrics = metrics;
    }

    /** Closes the producer when the application shuts down. */
    @PreDestroy
    void close() {
        dlqProducer.close();
    }

    /** Records this consumer as the partition owner, rejecting stale or conflicting ownership. */
    @Override
    public void claimPartition(int partition, String groupId, int generation, String memberId) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "INSERT INTO ledger_partition_owners(partition_no, group_id, generation, member_id) VALUES (?, ?, ?, ?) "
                             + "ON CONFLICT (partition_no) DO UPDATE SET generation = EXCLUDED.generation, member_id = EXCLUDED.member_id "
                             + "WHERE ledger_partition_owners.group_id = EXCLUDED.group_id AND "
                             + "(ledger_partition_owners.generation < EXCLUDED.generation OR "
                             + "(ledger_partition_owners.generation = EXCLUDED.generation AND ledger_partition_owners.member_id = EXCLUDED.member_id))")) {
            ps.setInt(1, partition);
            ps.setString(2, groupId);
            ps.setInt(3, generation);
            ps.setString(4, memberId);
            if (ps.executeUpdate() != 1) {
                throw new SQLException("partition " + partition + " is fenced by a different or newer consumer group generation");
            }
        }
    }

    /** Applies each record in its own transaction, in order. */
    @Override
    public void process(int partition, String groupId, int generation, String memberId,
                        List<ConsumerRecord<String, String>> records) throws Exception {
        for (ConsumerRecord<String, String> record : records) {
            process(record, groupId, generation, memberId);
        }
    }

    /** Validates and applies one Kafka record atomically, including deduplication and database changes. */
    void process(ConsumerRecord<String, String> record, String groupId, int generation, String memberId)
            throws SQLException, InterruptedException, ExecutionException {
        int partition = record.partition();
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                lockOwner(c, partition, groupId, generation, memberId);
                AccountEvent event;
                try {
                    event = decode(record.value(), partition, topology);
                } catch (IllegalArgumentException e) {
                    log.warn("invalid record {}-{}@{} -> DLQ", record.topic(), partition, record.offset(), e);
                    dlqProducer.send(new ProducerRecord<>(Topics.COMMANDS_DLQ, partition, record.key(), record.value())).get();
                    c.commit();
                    return;
                }

                UUID eventId = event.type() == AccountEvent.Type.COMMAND
                        ? event.command().eventId() : event.credit().eventId();
                if (claimEvent(c, eventId)) {
                    if (event.type() == AccountEvent.Type.COMMAND) {
                        applyCommand(c, event.command());
                    } else {
                        applyCredit(c, event.credit());
                    }
                }
                c.commit();
            } catch (SQLException | InterruptedException | ExecutionException | RuntimeException e) {
                c.rollback();
                throw e;
            }
        }
    }

    /** Locks and verifies the stored owner row before allowing this consumer to process the partition. */
    private void lockOwner(Connection c, int partition, String groupId, int generation, String memberId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT group_id, generation, member_id FROM ledger_partition_owners WHERE partition_no = ? FOR UPDATE")) {
            ps.setInt(1, partition);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next() || !groupId.equals(rs.getString(1)) || generation != rs.getInt(2)
                        || !memberId.equals(rs.getString(3))) {
                    throw new SQLException("consumer no longer owns partition " + partition);
                }
            }
        }
    }

    /** Deserializes an account event and verifies its payload and partition routing. */
    static AccountEvent decode(String payload, int partition, Topology topology) {
        AccountEvent event = Json.read(payload, AccountEvent.class);
        if (event != null && event.type() == AccountEvent.Type.COMMAND && event.command() != null && event.credit() == null) {
            WalletCommand command = event.command();
            if (command.eventId() == null || command.type() == null || topology.partitionOf(command.account()) != partition
                    || ((command.type() == WalletCommand.Type.TRANSFER || command.type() == WalletCommand.Type.COMPENSATE)
                    && command.txnId() == null)) {
                throw new IllegalArgumentException("invalid or misrouted command");
            }
            return event;
        }
        if (event != null && event.type() == AccountEvent.Type.CREDIT && event.credit() != null && event.command() == null) {
            CreditRequest credit = event.credit();
            if (credit.eventId() == null || credit.txnId() == null || topology.partitionOf(credit.to()) != partition) {
                throw new IllegalArgumentException("invalid or misrouted credit");
            }
            return event;
        }
        throw new IllegalArgumentException("invalid account event envelope");
    }

    /** Inserts the event ID once; returns false when this event was already processed. */
    private boolean claimEvent(Connection c, UUID eventId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO processed_events(event_id) VALUES (?) ON CONFLICT DO NOTHING")) {
            ps.setObject(1, eventId);
            return ps.executeUpdate() == 1;
        }
    }

    private record Account(long id, long balance, String status, long version) {
        /** Returns whether the account can currently send or receive funds. */
        boolean active() { return "ACTIVE".equals(status); }
    }

    /** Loads an account by ID, returning null when it does not exist. */
    private Account loadAccount(Connection c, long id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT id, balance, status, version FROM accounts WHERE id = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new Account(rs.getLong(1), rs.getLong(2), rs.getString(3).trim(), rs.getLong(4)) : null;
            }
        }
    }

    /** Updates an account balance and status using its version to detect concurrent changes. */
    private void updateAccount(Connection c, Account account, long balance, String status) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE accounts SET balance = ?, status = ?, version = version + 1, updated_at = now() WHERE id = ? AND version = ?")) {
            ps.setLong(1, balance);
            ps.setString(2, status);
            ps.setLong(3, account.id());
            ps.setLong(4, account.version());
            if (ps.executeUpdate() != 1) throw new SQLException("optimistic lock failed for account " + account.id());
        }
    }

    /** Applies a transfer, compensation, freeze, or unfreeze command to its target account. */
    private void applyCommand(Connection c, WalletCommand command) throws SQLException {
        Account account = loadAccount(c, command.account());
        switch (command.type()) {
            case TRANSFER -> {
                String rejection = null;
                if (account == null) rejection = "SENDER_NOT_FOUND";
                else if (command.amount() <= 0) rejection = "INVALID_AMOUNT";
                else if (command.account() == command.counterparty()) rejection = "SAME_ACCOUNT";
                else if (!account.active()) rejection = "SENDER_" + account.status();
                else if (account.balance() < command.amount()) rejection = "INSUFFICIENT_FUNDS";
                if (rejection != null) {
                    lifecycle(c, command.txnId(), TxnEvent.Status.REJECTED, rejection);
                    count("rejected");
                    return;
                }
                updateAccount(c, account, account.balance() - command.amount(), account.status());
                ledger(c, command.txnId(), account.id(), -command.amount(), "DEBIT");
                CreditRequest credit = CreditRequest.of(command.txnId(), command.account(), command.counterparty(), command.amount());
                // Store the recipient's credit request in the outbox in this same transaction.
                accountEvent(c, credit.to(), "CreditRequested", AccountEvent.credit(credit));
                lifecycle(c, command.txnId(), TxnEvent.Status.DEBITED, null);
                count("debited");
            }
            case COMPENSATE -> {
                if (account == null) {
                    log.error("compensation for unknown account {} txn {}", command.account(), command.txnId());
                    return;
                }
                updateAccount(c, account, account.balance() + command.amount(), account.status());
                ledger(c, command.txnId(), account.id(), command.amount(), "COMPENSATION");
                lifecycle(c, command.txnId(), TxnEvent.Status.COMPENSATED, null);
                count("compensated");
            }
            case FREEZE -> {
                if (account != null && !"CLOSED".equals(account.status())) {
                    updateAccount(c, account, account.balance(), "FROZEN");
                }
                count("freeze");
            }
            case UNFREEZE -> {
                if (account != null && "FROZEN".equals(account.status())) {
                    updateAccount(c, account, account.balance(), "ACTIVE");
                }
                count("unfreeze");
            }
        }
    }

    /** Credits the recipient, or schedules a sender compensation if the recipient cannot be credited. */
    private void applyCredit(Connection c, CreditRequest credit) throws SQLException {
        Account account = loadAccount(c, credit.to());
        if (account == null || !account.active()) {
            WalletCommand compensation = WalletCommand.compensate(credit.txnId(), credit.from(), credit.to(), credit.amount());
            accountEvent(c, credit.from(), "CompensationRequested", AccountEvent.command(compensation));
            lifecycle(c, credit.txnId(), TxnEvent.Status.CREDIT_FAILED,
                    account == null ? "RECEIVER_NOT_FOUND" : "RECEIVER_" + account.status());
            count("credit_failed");
            return;
        }
        updateAccount(c, account, account.balance() + credit.amount(), account.status());
        ledger(c, credit.txnId(), account.id(), credit.amount(), "CREDIT");
        lifecycle(c, credit.txnId(), TxnEvent.Status.COMPLETED, null);
        count("completed");
    }

    /** Records this transaction's balance change in the account ledger. */
    private void ledger(Connection c, UUID txn, long account, long amount, String type) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO ledger_entries(txn_id, account_id, amount, entry_type) VALUES (?, ?, ?, ?)")) {
            ps.setObject(1, txn);
            ps.setLong(2, account);
            ps.setLong(3, amount);
            ps.setString(4, type);
            ps.executeUpdate();
        }
    }

    /** Writes an account event to the outbox, routed to the Kafka partition for that account. */
    private void accountEvent(Connection c, long account, String type, AccountEvent event) throws SQLException {
        outbox(c, Topics.ACCOUNT_EVENTS, topology.partitionOf(account), Long.toString(account), type, event);
    }

    /** Writes a transaction lifecycle update to the outbox. */
    private void lifecycle(Connection c, UUID txn, TxnEvent.Status status, String detail) throws SQLException {
        outbox(c, Topics.LIFECYCLE, null, txn.toString(), status.name(), TxnEvent.of(txn, status, detail));
    }

    /** Persists a message in the outbox for later Kafka publication. */
    private void outbox(Connection c, String topic, Integer partition, String key, String type, Object payload) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO outbox(topic, partition_no, msg_key, event_type, payload) VALUES (?, ?, ?, ?, ?)")) {
            ps.setString(1, topic);
            if (partition == null) ps.setNull(2, java.sql.Types.INTEGER);
            else ps.setInt(2, partition);
            ps.setString(3, key);
            ps.setString(4, type);
            ps.setString(5, Json.write(payload));
            ps.executeUpdate();
        }
    }

    /** Increments the metric for the event processing outcome. */
    private void count(String outcome) {
        metrics.counter("wallet.worker.events", "outcome", outcome).increment();
    }
}
