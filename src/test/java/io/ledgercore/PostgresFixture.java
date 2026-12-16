package io.ledgercore;

import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

final class PostgresFixture implements AutoCloseable {
    private final PostgreSQLContainer<?> container;
    private final String url;
    final String user;
    final String password;

    PostgresFixture() {
        String external = System.getenv("LC_TEST_JDBC");
        if (external == null) {
            container = new PostgreSQLContainer<>("postgres:17-alpine");
            container.start();
            url = container.getJdbcUrl();
            user = container.getUsername();
            password = container.getPassword();
        } else {
            container = null;
            url = external;
            user = System.getenv().getOrDefault("LC_TEST_DB_USER", "ledgercore");
            password = System.getenv().getOrDefault("LC_TEST_DB_PASSWORD", "");
        }
    }

    String newSchema() {
        String schema = "lc_test_" + UUID.randomUUID().toString().replace("-", "");
        JdbcClient.create(new DriverManagerDataSource(url, user, password)).sql("CREATE SCHEMA " + schema).update();
        return schema;
    }

    String url(String schema) { return url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema; }

    void provisionLedgerRuntime() {
        JdbcClient.create(new DriverManagerDataSource(url,user,password)).sql("""
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='ledger_runtime') THEN
                    CREATE ROLE ledger_runtime NOLOGIN;
                END IF;
            END $$;
            """).update();
    }

    DriverManagerDataSource migrate(String schema, String role) {
        var source = new DriverManagerDataSource(url(schema), user, password);
        Flyway.configure().dataSource(source).defaultSchema(schema)
            .locations("classpath:db/common", "classpath:db/" + role).load().migrate();
        return source;
    }

    void drop(String schema) {
        JdbcClient.create(new DriverManagerDataSource(url,user,password)).sql("DROP SCHEMA " + schema + " CASCADE").update();
    }

    @Override public void close() { if (container != null) container.stop(); }
}
