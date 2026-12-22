package it.gov.pagopa.idpay.transactions.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.regex.Pattern;

@Testcontainers(disabledWithoutDocker = true)
class FlywayMigrationIntegrationTest {

    private static final String POSTGRES_SCHEMA = "idpay-rimborsi";
    private static final Pattern VERSIONED_MIGRATION_PATTERN = Pattern.compile("V(\\d+)__.*\\.sql");

    @Container
    private static final PostgreSQLContainer<?> postgresql = new PostgreSQLContainer<>("postgres:17-alpine")
            .withDatabaseName("idpay_transactions")
            .withUsername("idpay")
            .withPassword("idpay");

    @BeforeEach
    void resetSchema() {
        try (var connection = postgresql.createConnection("");
             var statement = connection.createStatement()) {
            statement.execute("DROP SCHEMA IF EXISTS \"" + POSTGRES_SCHEMA + "\" CASCADE");
        } catch (Exception exception) {
            throw new IllegalStateException("Unable to reset the PostgreSQL test schema", exception);
        }
    }

    @Test
    void shouldRunMigrationsAtApplicationStartupWithTheApplicationDatabaseUser() {
        flywayApplication().run(context -> {
            Flyway flyway = context.getBean(Flyway.class);

            assertEquals(
                    expectedMigrationVersions(),
                    java.util.Arrays.stream(flyway.info().applied())
                            .filter(migration -> migration.getVersion() != null)
                            .map(migration -> migration.getVersion().getVersion())
                            .collect(java.util.stream.Collectors.joining(","))
            );
            assertEquals(
                    "reports,reward_batches,reward_transaction_history,reward_transactions",
                    query(flyway, """
                            SELECT table_name
                            FROM information_schema.tables
                            WHERE table_schema = 'idpay-rimborsi'
                              AND table_name IN (
                                  'reports', 'reward_batches', 'reward_transaction_history', 'reward_transactions'
                              )
                            ORDER BY table_name
                            """)
            );
            assertEquals(
                    postgresql.getUsername(),
                    query(flyway, """
                            SELECT DISTINCT installed_by
                            FROM "idpay-rimborsi".flyway_schema_history
                            WHERE success
                              AND version IS NOT NULL
                            """)
            );
        });
    }

    @Test
    void shouldNotReapplyMigrationsOnLaterApplicationStartups() {
        flywayApplication().run(context -> context.getBean(Flyway.class));
        flywayApplication().run(context -> {
            Flyway flyway = context.getBean(Flyway.class);

            assertEquals(
                    String.valueOf(expectedMigrationCount()),
                    query(flyway, """
                            SELECT COUNT(*)
                            FROM "idpay-rimborsi".flyway_schema_history
                            WHERE success
                              AND version IS NOT NULL
                            """)
            );
        });
    }

    private ApplicationContextRunner flywayApplication() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(FlywayAutoConfiguration.class))
                .withPropertyValues(
                        "spring.flyway.url=" + postgresql.getJdbcUrl(),
                        "spring.flyway.user=" + postgresql.getUsername(),
                        "spring.flyway.default-schema=" + POSTGRES_SCHEMA,
                        "spring.flyway.schemas=" + POSTGRES_SCHEMA,
                        "spring.flyway.password=" + postgresql.getPassword()
                );
    }

    private String query(Flyway flyway, String sql) {
        try (var connection = flyway.getConfiguration().getDataSource().getConnection();
             var statement = connection.createStatement();
             var resultSet = statement.executeQuery(sql)) {
            StringBuilder values = new StringBuilder();
            while (resultSet.next()) {
                if (!values.isEmpty()) {
                    values.append(",");
                }
                values.append(resultSet.getString(1));
            }
            return values.toString();
        } catch (Exception exception) {
            throw new IllegalStateException("Unable to query the Flyway test database", exception);
        }
    }

    private String expectedMigrationVersions() {
        try (var migrations = Files.list(Path.of("src", "main", "resources", "db", "migration"))) {
            return migrations
                    .map(path -> VERSIONED_MIGRATION_PATTERN.matcher(path.getFileName().toString()))
                    .filter(java.util.regex.Matcher::matches)
                    .map(matcher -> matcher.group(1))
                    .sorted(Comparator.naturalOrder())
                    .collect(java.util.stream.Collectors.joining(","));
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to inspect Flyway migration files", exception);
        }
    }

    private long expectedMigrationCount() {
        try (var migrations = Files.list(Path.of("src", "main", "resources", "db", "migration"))) {
            return migrations
                    .map(path -> VERSIONED_MIGRATION_PATTERN.matcher(path.getFileName().toString()))
                    .filter(java.util.regex.Matcher::matches)
                    .count();
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to inspect Flyway migration files", exception);
        }
    }
}
