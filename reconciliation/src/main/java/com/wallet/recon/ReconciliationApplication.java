package com.wallet.recon;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;

/**
 * FR-7: proves that money is conserved. Run after a load test once consumers have drained (or with
 * RECON_EXPECT_QUIESCED=false while running, to see the current in-flight amount).
 *
 * Invariants checked (all must hold, hardware independent):
 *  1. no negative balance (excluding treasury account 0)
 *  2. every balance equals the sum of that account's ledger entries (balances are only a projection)
 *  3. at most one DEBIT and at most one CREDIT per txn_id (no duplicate money movement)
 *  4. SUM(all ledger entries) = 0 once in-flight amounts are added back; no txn has a net positive (money created)
 *  5. when quiesced, no transfer is left in flight
 */
@SpringBootApplication(scanBasePackages = "com.wallet.recon")
public class ReconciliationApplication {

    public static void main(String[] args) {
        ConfigurableApplicationContext ctx = SpringApplication.run(ReconciliationApplication.class, args);
        System.exit(SpringApplication.exit(ctx));
    }

    @Bean
    CommandLineRunner run(DataSource dataSource, @Value("${recon.expect-quiesced}") boolean quiesced,
                          ConfigurableApplicationContext ctx) {
        return args -> {
            long ledgerSum = 0, balanceSum = 0, accounts = 0, entries = 0;
            Map<UUID, Long> nets = new HashMap<>();
            List<String> problems = new ArrayList<>();

            try (Connection c = dataSource.getConnection()) {
                long neg = one(c, "SELECT count(*) FROM accounts WHERE balance < 0 AND id <> 0");
                long mismatch = one(c, "SELECT count(*) FROM accounts a LEFT JOIN (SELECT account_id, sum(amount) s FROM ledger_entries GROUP BY account_id) l "
                        + "ON l.account_id = a.id WHERE a.balance <> coalesce(l.s, 0)");
                long dupDebit = one(c, "SELECT count(*) FROM (SELECT txn_id FROM ledger_entries WHERE entry_type='DEBIT' GROUP BY txn_id HAVING count(*) > 1) x");
                long dupCredit = one(c, "SELECT count(*) FROM (SELECT txn_id FROM ledger_entries WHERE entry_type='CREDIT' GROUP BY txn_id HAVING count(*) > 1) x");
                long dupComp = one(c, "SELECT count(*) FROM (SELECT txn_id FROM ledger_entries WHERE entry_type='COMPENSATION' GROUP BY txn_id HAVING count(*) > 1) x");
                ledgerSum = one(c, "SELECT coalesce(sum(amount),0) FROM ledger_entries");
                balanceSum = one(c, "SELECT coalesce(sum(balance),0) FROM accounts");
                accounts = one(c, "SELECT count(*) FROM accounts");
                entries = one(c, "SELECT count(*) FROM ledger_entries");

                try (PreparedStatement ps = c.prepareStatement(
                        "SELECT txn_id, sum(amount) FROM ledger_entries WHERE entry_type <> 'SEED' GROUP BY txn_id HAVING sum(amount) <> 0");
                     ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) nets.merge(rs.getObject(1, UUID.class), rs.getLong(2), Long::sum);
                }
                if (neg > 0) problems.add(neg + " negative balances");
                if (mismatch > 0) problems.add(mismatch + " accounts where balance != sum(ledger)");
                if (dupDebit + dupCredit + dupComp > 0)
                    problems.add("duplicate movements debit=" + dupDebit + " credit=" + dupCredit + " compensation=" + dupComp);
            }

            long inFlightCount = 0, inFlightAmount = 0, created = 0;
            for (long net : nets.values()) {
                if (net == 0) continue;
                if (net < 0) { inFlightCount++; inFlightAmount += -net; }
                else created += net;
            }
            if (created > 0) problems.add("MONEY CREATED: " + created + " units credited without a matching debit");
            if (ledgerSum + inFlightAmount != 0 && created == 0)
                problems.add("ledger sum " + ledgerSum + " + in-flight " + inFlightAmount + " != 0");
            if (balanceSum != ledgerSum) problems.add("sum(balances)=" + balanceSum + " != sum(ledger)=" + ledgerSum);
            if (quiesced && inFlightCount > 0)
                problems.add(inFlightCount + " transfers still in flight (" + inFlightAmount + " units) but run is expected to be quiesced");

            boolean ok = problems.isEmpty();
            System.out.println("==================== RECONCILIATION REPORT ====================");
            System.out.printf("accounts=%d ledger_entries=%d%n", accounts, entries);
            System.out.printf("SUM(ledger_entries.amount)=%d  SUM(balances)=%d%n", ledgerSum, balanceSum);
            System.out.printf("in-flight transfers=%d amount=%d%n", inFlightCount, inFlightAmount);
            if (ok) System.out.println("RESULT: PASS  (money conserved, no duplicates, no negative balances)");
            else {
                System.out.println("RESULT: FAIL");
                problems.forEach(p -> System.out.println("  - " + p));
            }
            System.out.println("===============================================================");
            if (!ok) ctx.close();
            if (!ok) System.exit(1);
        };
    }

    private static long one(Connection c, String sql) throws Exception {
        try (PreparedStatement ps = c.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
