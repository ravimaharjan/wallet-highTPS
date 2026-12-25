package com.wallet.common;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import javax.sql.DataSource;

/** Creates the wallet tables in the configured PostgreSQL schema (idempotently). */
public final class SchemaInitializer {
    private static final Logger log = LoggerFactory.getLogger(SchemaInitializer.class);

    private SchemaInitializer() {}

    public static void ensure(DataSource dataSource) {
        String ddl = loadDdl();
        try (Connection c = dataSource.getConnection(); Statement st = c.createStatement()) {
            st.execute("SELECT pg_advisory_lock(7001)");
            try {
                st.execute(ddl);
            } finally {
                st.execute("SELECT pg_advisory_unlock(7001)");
            }
        } catch (Exception e) {
            throw new IllegalStateException("schema initialization failed", e);
        }
        log.info("wallet schema ensured");
    }

    private static String loadDdl() {
        try (InputStream in = SchemaInitializer.class.getResourceAsStream("/db/schema.sql")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new IllegalStateException("cannot read db/schema.sql", e);
        }
    }
}
