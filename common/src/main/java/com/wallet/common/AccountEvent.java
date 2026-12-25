package com.wallet.common;

/**
 * Envelope for events on the account-partitioned topic. Exactly one payload is populated:
 * a command for a transfer, freeze, unfreeze, or compensation; or a credit request
 * to add funds to the recipient after the sender has been debited.
 */
public record AccountEvent(Type type, WalletCommand command, CreditRequest credit) {
    public enum Type { COMMAND, CREDIT }

    /** Wraps an operation routed to the command's account. */
    public static AccountEvent command(WalletCommand command) {
        return new AccountEvent(Type.COMMAND, command, null);
    }

    /** Wraps the credit leg of a transfer, routed to the recipient's account. */
    public static AccountEvent credit(CreditRequest credit) {
        return new AccountEvent(Type.CREDIT, null, credit);
    }
}
