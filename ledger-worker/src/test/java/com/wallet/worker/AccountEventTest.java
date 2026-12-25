package com.wallet.worker;

import com.wallet.common.AccountEvent;
import com.wallet.common.CreditRequest;
import com.wallet.common.Json;
import com.wallet.common.Topology;
import com.wallet.common.WalletCommand;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AccountEventTest {
    private static final Topology TOPOLOGY = new Topology(32);

    @Test
    void decodesCommandsAndCreditsForTheSamePartition() {
        UUID txn = UUID.randomUUID();
        WalletCommand command = WalletCommand.transfer(txn, 6, 38, 25);
        CreditRequest credit = CreditRequest.of(txn, 38, 6, 25);
        AccountEvent commandItem = EventProcessor.decode(Json.write(AccountEvent.command(command)), 6, TOPOLOGY);
        AccountEvent creditItem = EventProcessor.decode(Json.write(AccountEvent.credit(credit)), 6, TOPOLOGY);
        assertEquals(command, commandItem.command());
        assertNull(commandItem.credit());
        assertEquals(credit, creditItem.credit());
        assertNull(creditItem.command());
    }

    @Test
    void rejectsMisroutedAndMalformedEvents() {
        WalletCommand command = WalletCommand.transfer(UUID.randomUUID(), 6, 38, 25);
        assertThrows(IllegalArgumentException.class,
                () -> EventProcessor.decode(Json.write(AccountEvent.command(command)), 7, TOPOLOGY));
        assertThrows(IllegalArgumentException.class, () -> EventProcessor.decode("null", 6, TOPOLOGY));
        assertThrows(IllegalArgumentException.class, () -> EventProcessor.decode("{}", 6, TOPOLOGY));
        assertThrows(IllegalArgumentException.class, () -> EventProcessor.decode("not json", 6, TOPOLOGY));
    }

    @Test
    void validatesConsumerConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new WorkerProperties(0, "ledger-workers", 300000));
        assertThrows(IllegalArgumentException.class, () -> new WorkerProperties(1, "", 300000));
        assertThrows(IllegalArgumentException.class, () -> new WorkerProperties(1, "ledger-workers", 0));
    }
}
