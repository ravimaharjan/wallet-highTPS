package com.wallet.api;

import com.wallet.common.WalletCommand;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import javax.sql.DataSource;

/** FR-1 (read a balance) and FR-4 (freeze / unfreeze, ordered with the account's transfers via the same topic+key). */
@RestController
public class AccountController {

    private final DataSource dataSource;
    private final CommandPublisher publisher;

    public AccountController(DataSource dataSource, CommandPublisher publisher) {
        this.dataSource = dataSource;
        this.publisher = publisher;
    }

    @GetMapping("/accounts/{id}")
    public ResponseEntity<Map<String, Object>> get(@PathVariable long id) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT balance, status, version FROM accounts WHERE id = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return ResponseEntity.notFound().build();
                return ResponseEntity.ok(Map.of("id", id, "balance", rs.getLong(1), "status", rs.getString(2).trim(),
                        "version", rs.getLong(3)));
            }
        }
    }

    @PostMapping("/admin/accounts/{id}/freeze")
    public ResponseEntity<Map<String, Object>> freeze(@PathVariable long id) {
        publisher.publish(WalletCommand.admin(WalletCommand.Type.FREEZE, id));
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("account", id, "command", "FREEZE"));
    }

    @PostMapping("/admin/accounts/{id}/unfreeze")
    public ResponseEntity<Map<String, Object>> unfreeze(@PathVariable long id) {
        publisher.publish(WalletCommand.admin(WalletCommand.Type.UNFREEZE, id));
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("account", id, "command", "UNFREEZE"));
    }
}
