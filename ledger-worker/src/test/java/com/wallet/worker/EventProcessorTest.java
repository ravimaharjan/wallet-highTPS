package com.wallet.worker;

import com.wallet.common.AccountEvent;
import com.wallet.common.CreditRequest;
import com.wallet.common.Json;
import com.wallet.common.Topics;
import com.wallet.common.Topology;
import com.wallet.common.WalletCommand;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class EventProcessorTest {
    private final DataSource dataSource = mock(DataSource.class);
    private final Connection connection = mock(Connection.class);
    private final PreparedStatement owner = mock(PreparedStatement.class);
    private final PreparedStatement claim = mock(PreparedStatement.class);
    private final PreparedStatement account = mock(PreparedStatement.class);
    private final PreparedStatement update = mock(PreparedStatement.class);
    private final PreparedStatement ledger = mock(PreparedStatement.class);
    private final PreparedStatement outbox = mock(PreparedStatement.class);
    private final ResultSet ownerRows = mock(ResultSet.class);
    private final ResultSet accountRows = mock(ResultSet.class);
    private Producer<String, String> producer;
    private EventProcessor processor;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws SQLException {
        producer = mock(Producer.class);
        processor = new EventProcessor(dataSource, new Topology(1), producer, new SimpleMeterRegistry());
        when(dataSource.getConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenAnswer(invocation -> {
            String sql = invocation.getArgument(0);
            if (sql.startsWith("SELECT group_id")) return owner;
            if (sql.startsWith("INSERT INTO processed_events")) return claim;
            if (sql.startsWith("SELECT id, balance")) return account;
            if (sql.startsWith("UPDATE accounts")) return update;
            if (sql.startsWith("INSERT INTO ledger_entries")) return ledger;
            if (sql.startsWith("INSERT INTO outbox")) return outbox;
            throw new SQLException("unexpected SQL: " + sql);
        });
        when(owner.executeQuery()).thenReturn(ownerRows);
        when(ownerRows.next()).thenReturn(true);
        when(ownerRows.getString(1)).thenReturn("ledger-workers");
        when(ownerRows.getInt(2)).thenReturn(1);
        when(ownerRows.getString(3)).thenReturn("member");
    }

    private ConsumerRecord<String, String> transfer() {
        WalletCommand command = WalletCommand.transfer(UUID.randomUUID(), 1, 2, 25);
        return new ConsumerRecord<>(Topics.ACCOUNT_EVENTS, 0, 0, "1", Json.write(AccountEvent.command(command)));
    }

    @Test
    void duplicateIsCommittedWithoutRepeatingItsEffects() throws Exception {
        when(claim.executeUpdate()).thenReturn(0);
        processor.process(transfer(), "ledger-workers", 1, "member");
        verify(connection).commit();
        verify(account, never()).executeQuery();
        verify(ledger, never()).executeUpdate();
    }

    private void existingAccount() throws SQLException {
        when(claim.executeUpdate()).thenReturn(1);
        when(account.executeQuery()).thenReturn(accountRows);
        when(accountRows.next()).thenReturn(true);
        when(accountRows.getLong(1)).thenReturn(1L);
        when(accountRows.getLong(2)).thenReturn(100L);
        when(accountRows.getString(3)).thenReturn("ACTIVE");
        when(accountRows.getLong(4)).thenReturn(1L);
        when(update.executeUpdate()).thenReturn(1);
    }

    @Test
    void transferWritesDebitAndOutboxWithinOneTransaction() throws Exception {
        existingAccount();
        processor.process(transfer(), "ledger-workers", 1, "member");
        verify(update).setLong(1, 75L);
        verify(ledger).setLong(3, -25L);
        verify(ledger).executeUpdate();
        verify(outbox, times(2)).executeUpdate();
        verify(connection).commit();
    }

    @Test
    void creditWritesBalanceAndLedgerWithinOneTransaction() throws Exception {
        existingAccount();
        CreditRequest credit = CreditRequest.of(UUID.randomUUID(), 2, 1, 25);
        ConsumerRecord<String, String> record = new ConsumerRecord<>(Topics.ACCOUNT_EVENTS, 0, 0, "1",
                Json.write(AccountEvent.credit(credit)));
        processor.process(record, "ledger-workers", 1, "member");
        verify(update).setLong(1, 125L);
        verify(ledger).setLong(3, 25L);
        verify(outbox).executeUpdate();
        verify(connection).commit();
    }

    @Test
    void failureRollsBackDeduplicationAndAccountChanges() throws Exception {
        existingAccount();
        when(ledger.executeUpdate()).thenThrow(new SQLException("ledger unavailable"));

        assertThrows(SQLException.class, () -> processor.process(transfer(), "ledger-workers", 1, "member"));
        verify(connection).rollback();
        verify(connection, never()).commit();
        verify(outbox, never()).executeUpdate();
    }

    @Test
    void staleOwnerCannotClaimOrProcessEvent() throws Exception {
        assertThrows(SQLException.class, () -> processor.process(transfer(), "ledger-workers", 0, "old-member"));
        verify(connection).rollback();
        verify(claim, never()).executeUpdate();
    }

    @Test
    void failedDeadLetterSendRollsBack() throws Exception {
        CompletableFuture<org.apache.kafka.clients.producer.RecordMetadata> failure = new CompletableFuture<>();
        failure.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(producer.send(any(ProducerRecord.class))).thenReturn(failure);
        ConsumerRecord<String, String> record = new ConsumerRecord<>(Topics.ACCOUNT_EVENTS, 0, 0, "1", "invalid");
        assertThrows(ExecutionException.class, () -> processor.process(record, "ledger-workers", 1, "member"));
        verify(connection).rollback();
        verify(connection, never()).commit();
    }
}
