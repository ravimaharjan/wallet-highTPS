package com.wallet.worker;

import com.wallet.common.*;
import com.wallet.common.TxnEvent.Status;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.sql.*;
import java.util.*;
import java.util.concurrent.ExecutionException;
import javax.sql.DataSource;

/**
 * Applies a polled batch inside ONE Postgres transaction (group commit):
 * <ol>
 *   <li>dedup against processed_events (same transaction as the effect)</li>
 *   <li>load the touched accounts, apply every event in order in memory (single writer, so no row locks)</li>
 *   <li>multi-row INSERT ledger entries + outbox rows, one UPDATE for all balances (version-checked)</li>
 * </ol>
 * The caller commits the Kafka offsets only after this method returns.
 */
@Component
@ConditionalOnProperty(name = "worker.mode", havingValue = "batch", matchIfMissing = true)
public class BatchProcessor implements LedgerProcessor {
    private static final Logger log = LoggerFactory.getLogger(BatchProcessor.class);

    private final DataSource dataSource;
    private final Topology topology;
    private final KafkaProducer<String, String> dlqProducer;
    private final Timer batchTimer;
    private final Timer processingTimer;
    private final Timer connectionTimer;
    private final Timer lockTimer;
    private final Timer parseTimer;
    private final Timer dedupTimer;
    private final Timer loadTimer;
    private final Timer applyTimer;
    private final Timer accountsTimer;
    private final Timer ledgerTimer;
    private final Timer outboxTimer;
    private final Timer commitTimer;
    private final Counter batches;
    private final Map<String, Counter> outcomes = new java.util.concurrent.ConcurrentHashMap<>();
    private final MeterRegistry registry;

    public BatchProcessor(DataSource dataSource, Topology topology, WalletProperties wallet, MeterRegistry registry) {
        this.dataSource = dataSource;
        this.topology = topology;
        this.registry = registry;
        this.dlqProducer = new KafkaProducer<>(KafkaProps.producer(wallet.kafkaBootstrap()));
        this.batchTimer = Timer.builder("wallet.batch.duration").publishPercentiles(0.5, 0.99).register(registry);
        this.processingTimer = StageTimers.create(registry, "batch-worker", "processing");
        this.connectionTimer = StageTimers.create(registry, "batch-worker", "db_connection");
        this.lockTimer = StageTimers.create(registry, "batch-worker", "db_lock_owner");
        this.parseTimer = StageTimers.create(registry, "batch-worker", "parse");
        this.dedupTimer = StageTimers.create(registry, "batch-worker", "db_deduplicate");
        this.loadTimer = StageTimers.create(registry, "batch-worker", "db_load_accounts");
        this.applyTimer = StageTimers.create(registry, "batch-worker", "apply_in_memory");
        this.accountsTimer = StageTimers.create(registry, "batch-worker", "db_flush_accounts");
        this.ledgerTimer = StageTimers.create(registry, "batch-worker", "db_flush_ledger");
        this.outboxTimer = StageTimers.create(registry, "batch-worker", "db_flush_outbox");
        this.commitTimer = StageTimers.create(registry, "batch-worker", "db_commit");
        this.batches = Counter.builder("wallet.batch.count").register(registry);
    }

    @PreDestroy
    void close() {
        dlqProducer.close();
    }

    // ---------------------------------------------------------------------------------------------------------

    /** Work item parsed from a Kafka record. */
    record Item(UUID eventId, WalletCommand cmd, CreditRequest credit) {}

    private static final class Acct {
        final long id;
        long balance;
        String status;
        final long version;
        boolean dirty;

        Acct(long id, long balance, String status, long version) {
            this.id = id;
            this.balance = balance;
            this.status = status;
            this.version = version;
        }

        boolean active() { return "ACTIVE".equals(status); }
    }

    /** Rows accumulated in memory and flushed with a handful of multi-row statements. */
    private static final class Out {
        final List<UUID> ledgerTxn = new ArrayList<>();
        final List<Long> ledgerAcct = new ArrayList<>();
        final List<Long> ledgerAmount = new ArrayList<>();
        final List<String> ledgerType = new ArrayList<>();

        final List<String> obTopic = new ArrayList<>();
        final List<Integer> obPartition = new ArrayList<>();
        final List<String> obKey = new ArrayList<>();
        final List<String> obType = new ArrayList<>();
        final List<String> obPayload = new ArrayList<>();

        void ledger(UUID txn, long acct, long amount, String type) {
            ledgerTxn.add(txn);
            ledgerAcct.add(acct);
            ledgerAmount.add(amount);
            ledgerType.add(type);
        }

        void outbox(String topic, Integer partition, String key, String type, Object payload) {
            obTopic.add(topic);
            obPartition.add(partition);
            obKey.add(key);
            obType.add(type);
            obPayload.add(Json.write(payload));
        }

        void lifecycle(UUID txn, Status status, String detail) {
            outbox(Topics.LIFECYCLE, null, txn.toString(), status.name(), TxnEvent.of(txn, status, detail));
        }
    }

    // ---------------------------------------------------------------------------------------------------------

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

    @Override
    public void process(int partition, String groupId, int generation, String memberId,
                        List<ConsumerRecord<String, String>> records) throws Exception {
        StageTimers.record(processingTimer, () -> processBatch(partition, groupId, generation, memberId, records));
    }

    private void processBatch(int partition, String groupId, int generation, String memberId,
                              List<ConsumerRecord<String, String>> records) throws Exception {
        long t0 = System.nanoTime();
        try (Connection c = StageTimers.call(connectionTimer, dataSource::getConnection)) {
            c.setAutoCommit(false);
            try {
                StageTimers.record(lockTimer, () -> lockOwner(c, partition, groupId, generation, memberId));
                List<Item> items = StageTimers.call(parseTimer, () -> parse(records, partition));
                if (!items.isEmpty()) {
                    apply(c, items);
                }
                StageTimers.record(commitTimer, c::commit);
            } catch (Throwable t) {
                c.rollback();
                throw t;
            }
        }
        batches.increment();
        batchTimer.record(System.nanoTime() - t0, java.util.concurrent.TimeUnit.NANOSECONDS);
    }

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

    private List<Item> parse(List<ConsumerRecord<String, String>> records, int partition)
            throws InterruptedException, ExecutionException {
        List<Item> items = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> r : records) {
            try {
                items.add(decode(r.value(), partition, topology));
            } catch (IllegalArgumentException e) {
                log.warn("invalid record {}-{}@{} -> DLQ", r.topic(), r.partition(), r.offset(), e);
                dlqProducer.send(new ProducerRecord<>(Topics.COMMANDS_DLQ, r.partition(), r.key(), r.value())).get();
            }
        }
        return items;
    }

    static Item decode(String payload, int partition, Topology topology) {
        AccountEvent event = Json.read(payload, AccountEvent.class);
        if (event != null && event.type() == AccountEvent.Type.COMMAND && event.command() != null && event.credit() == null) {
            WalletCommand cmd = event.command();
            if (cmd.eventId() == null || cmd.type() == null || topology.partitionOf(cmd.account()) != partition
                    || ((cmd.type() == WalletCommand.Type.TRANSFER || cmd.type() == WalletCommand.Type.COMPENSATE)
                    && cmd.txnId() == null)) {
                throw new IllegalArgumentException("invalid or misrouted command");
            }
            return new Item(cmd.eventId(), cmd, null);
        }
        if (event != null && event.type() == AccountEvent.Type.CREDIT && event.credit() != null && event.command() == null) {
            CreditRequest cr = event.credit();
            if (cr.eventId() == null || cr.txnId() == null || topology.partitionOf(cr.to()) != partition) {
                throw new IllegalArgumentException("invalid or misrouted credit");
            }
            return new Item(cr.eventId(), null, cr);
        }
        throw new IllegalArgumentException("invalid account event envelope");
    }

    private void apply(Connection c, List<Item> items) throws SQLException {
        // 1. dedup: only events that were not seen before get processed (replays become no-ops).
        Set<UUID> fresh = StageTimers.call(dedupTimer, () -> claimEvents(c, items));
        List<Item> todo = new ArrayList<>(items.size());
        for (Item it : items) {
            if (fresh.remove(it.eventId())) todo.add(it); // remove() also drops duplicates inside the same batch
        }
        if (todo.isEmpty()) return;

        // 2. load every account touched by this batch.
        Set<Long> ids = new HashSet<>();
        for (Item it : todo) ids.add(it.cmd() != null ? it.cmd().account() : it.credit().to());
        Map<Long, Acct> accts = StageTimers.call(loadTimer, () -> loadAccounts(c, ids));

        // 3. apply in arrival order, entirely in memory.
        Out out = new Out();
        StageTimers.record(applyTimer, () -> {
            for (Item it : todo) {
                if (it.cmd() != null) applyCommand(it.cmd(), accts, out);
                else applyCredit(it.credit(), accts, out);
            }
        });

        // 4. flush with a few multi-row statements.
        StageTimers.record(accountsTimer, () -> flushAccounts(c, accts));
        StageTimers.record(ledgerTimer, () -> flushLedger(c, out));
        StageTimers.record(outboxTimer, () -> flushOutbox(c, out));
    }

    // --- event handlers -------------------------------------------------------------------------------------

    private void applyCommand(WalletCommand cmd, Map<Long, Acct> accts, Out out) {
        Acct a = accts.get(cmd.account());
        switch (cmd.type()) {
            case TRANSFER -> {
                String reject = null;
                if (a == null) reject = "SENDER_NOT_FOUND";
                else if (cmd.amount() <= 0) reject = "INVALID_AMOUNT";
                else if (cmd.account() == cmd.counterparty()) reject = "SAME_ACCOUNT";
                else if (!a.active()) reject = "SENDER_" + a.status;
                else if (a.balance < cmd.amount()) reject = "INSUFFICIENT_FUNDS";
                if (reject != null) {
                    out.lifecycle(cmd.txnId(), Status.REJECTED, reject);
                    count("rejected");
                    return;
                }
                a.balance -= cmd.amount();
                a.dirty = true;
                out.ledger(cmd.txnId(), a.id, -cmd.amount(), "DEBIT");
                CreditRequest cr = CreditRequest.of(cmd.txnId(), cmd.account(), cmd.counterparty(), cmd.amount());
                out.outbox(Topics.ACCOUNT_EVENTS, topology.partitionOf(cr.to()), Long.toString(cr.to()),
                        "CreditRequested", AccountEvent.credit(cr));
                out.lifecycle(cmd.txnId(), Status.DEBITED, null);
                count("debited");
            }
            case COMPENSATE -> {
                // Refund unconditionally: a frozen sender must still get its money back.
                if (a == null) {
                    log.error("compensation for unknown account {} txn {}", cmd.account(), cmd.txnId());
                    return;
                }
                a.balance += cmd.amount();
                a.dirty = true;
                out.ledger(cmd.txnId(), a.id, cmd.amount(), "COMPENSATION");
                out.lifecycle(cmd.txnId(), Status.COMPENSATED, null);
                count("compensated");
            }
            case FREEZE -> {
                if (a != null && !"CLOSED".equals(a.status)) {
                    a.status = "FROZEN";
                    a.dirty = true;
                }
                count("freeze");
            }
            case UNFREEZE -> {
                if (a != null && "FROZEN".equals(a.status)) {
                    a.status = "ACTIVE";
                    a.dirty = true;
                }
                count("unfreeze");
            }
        }
    }

    private void applyCredit(CreditRequest cr, Map<Long, Acct> accts, Out out) {
        Acct to = accts.get(cr.to());
        if (to == null || !to.active()) {
            // Credit leg failed: ask the sender's partition to refund. Goes through the outbox like everything else.
            WalletCommand comp = WalletCommand.compensate(cr.txnId(), cr.from(), cr.to(), cr.amount());
            out.outbox(Topics.ACCOUNT_EVENTS, topology.partitionOf(cr.from()), Long.toString(cr.from()),
                    "CompensationRequested", AccountEvent.command(comp));
            out.lifecycle(cr.txnId(), Status.CREDIT_FAILED, to == null ? "RECEIVER_NOT_FOUND" : "RECEIVER_" + to.status);
            count("credit_failed");
            return;
        }
        to.balance += cr.amount();
        to.dirty = true;
        out.ledger(cr.txnId(), to.id, cr.amount(), "CREDIT");
        out.lifecycle(cr.txnId(), Status.COMPLETED, null);
        count("completed");
    }

    // --- SQL --------------------------------------------------------------------------------------------------

    private Set<UUID> claimEvents(Connection c, List<Item> items) throws SQLException {
        UUID[] ids = items.stream().map(Item::eventId).toArray(UUID[]::new);
        Set<UUID> fresh = new HashSet<>();
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO processed_events(event_id) SELECT unnest(?::uuid[]) ON CONFLICT DO NOTHING RETURNING event_id")) {
            ps.setArray(1, c.createArrayOf("uuid", ids));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) fresh.add(rs.getObject(1, UUID.class));
            }
        }
        return fresh;
    }

    private Map<Long, Acct> loadAccounts(Connection c, Set<Long> ids) throws SQLException {
        Map<Long, Acct> m = new HashMap<>();
        try (PreparedStatement ps = c.prepareStatement("SELECT id, balance, status, version FROM accounts WHERE id = ANY(?)")) {
            ps.setArray(1, c.createArrayOf("bigint", ids.toArray(Long[]::new)));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    m.put(rs.getLong(1), new Acct(rs.getLong(1), rs.getLong(2), rs.getString(3).trim(), rs.getLong(4)));
                }
            }
        }
        return m;
    }

    private void flushAccounts(Connection c, Map<Long, Acct> accts) throws SQLException {
        List<Acct> dirty = accts.values().stream().filter(a -> a.dirty).toList();
        if (dirty.isEmpty()) return;
        Long[] id = new Long[dirty.size()];
        Long[] bal = new Long[dirty.size()];
        String[] st = new String[dirty.size()];
        Long[] ver = new Long[dirty.size()];
        for (int i = 0; i < id.length; i++) {
            Acct a = dirty.get(i);
            id[i] = a.id;
            bal[i] = a.balance;
            st[i] = a.status;
            ver[i] = a.version;
        }
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE accounts a SET balance = v.balance, status = v.status, version = a.version + 1, updated_at = now() "
                        + "FROM unnest(?::bigint[], ?::bigint[], ?::varchar[], ?::bigint[]) AS v(id, balance, status, ver) "
                        + "WHERE a.id = v.id AND a.version = v.ver")) {
            ps.setArray(1, c.createArrayOf("bigint", id));
            ps.setArray(2, c.createArrayOf("bigint", bal));
            ps.setArray(3, c.createArrayOf("varchar", st));
            ps.setArray(4, c.createArrayOf("bigint", ver));
            int updated = ps.executeUpdate();
            if (updated != dirty.size()) {
                // The single-writer assumption was violated (or an account vanished). Abort the whole batch.
                throw new SQLException("optimistic lock failed: expected " + dirty.size() + " updates, got " + updated);
            }
        }
    }

    private void flushLedger(Connection c, Out o) throws SQLException {
        if (o.ledgerTxn.isEmpty()) return;
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO ledger_entries(txn_id, account_id, amount, entry_type) "
                        + "SELECT * FROM unnest(?::uuid[], ?::bigint[], ?::bigint[], ?::varchar[])")) {
            ps.setArray(1, c.createArrayOf("uuid", o.ledgerTxn.toArray(UUID[]::new)));
            ps.setArray(2, c.createArrayOf("bigint", o.ledgerAcct.toArray(Long[]::new)));
            ps.setArray(3, c.createArrayOf("bigint", o.ledgerAmount.toArray(Long[]::new)));
            ps.setArray(4, c.createArrayOf("varchar", o.ledgerType.toArray(String[]::new)));
            ps.executeUpdate();
        }
    }

    private void flushOutbox(Connection c, Out o) throws SQLException {
        if (o.obTopic.isEmpty()) return;
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO outbox(topic, partition_no, msg_key, event_type, payload) "
                        + "SELECT * FROM unnest(?::varchar[], ?::int[], ?::varchar[], ?::varchar[], ?::text[])")) {
            Array a1 = c.createArrayOf("varchar", o.obTopic.toArray(String[]::new));
            Array a2 = c.createArrayOf("int4", o.obPartition.toArray(Integer[]::new));
            Array a3 = c.createArrayOf("varchar", o.obKey.toArray(String[]::new));
            Array a4 = c.createArrayOf("varchar", o.obType.toArray(String[]::new));
            Array a5 = c.createArrayOf("text", o.obPayload.toArray(String[]::new));
            ps.setArray(1, a1);
            ps.setArray(2, a2);
            ps.setArray(3, a3);
            ps.setArray(4, a4);
            ps.setArray(5, a5);
            ps.executeUpdate();
        }
    }

    private void count(String outcome) {
        outcomes.computeIfAbsent(outcome, k -> Counter.builder("wallet.worker.events").tag("outcome", k).register(registry)).increment();
    }
}
