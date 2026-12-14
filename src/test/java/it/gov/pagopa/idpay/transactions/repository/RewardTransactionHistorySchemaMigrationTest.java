package it.gov.pagopa.idpay.transactions.repository;

import io.r2dbc.postgresql.codec.Json;
import it.gov.pagopa.idpay.transactions.support.PostgresqlMigrationTestSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.test.StepVerifier;

@Testcontainers(disabledWithoutDocker = true)
class RewardTransactionHistorySchemaMigrationTest extends PostgresqlMigrationTestSupport {

    @BeforeAll
    static void setUpDatabase() {
        applyRepositoryMigrations();
    }

    @AfterAll
    static void closeDatabase() {
        closeConnectionFactory();
    }

    @Test
    void shouldCreateHistoryTableWithBatchReferencesAndIndexes() {
        StepVerifier.create(databaseClient()
                        .sql("""
                                SELECT
                                    (SELECT COUNT(*)
                                     FROM information_schema.columns
                                     WHERE table_schema = 'idpay-rimborsi'
                                       AND table_name = 'reward_transaction_history') AS column_count,
                                    (SELECT COUNT(*)
                                     FROM information_schema.table_constraints
                                     WHERE table_schema = 'idpay-rimborsi'
                                       AND table_name = 'reward_transaction_history'
                                       AND constraint_type = 'FOREIGN KEY') AS foreign_key_count,
                                    (SELECT COUNT(*)
                                     FROM information_schema.columns
                                     WHERE table_schema = 'idpay-rimborsi'
                                       AND table_name = 'reward_transaction_history'
                                       AND column_name IN (
                                           'transaction_id', 'initiative_id', 'event_type', 'actor'
                                       )
                                       AND is_nullable = 'NO') AS required_audit_column_count,
                                    (SELECT COUNT(*)
                                     FROM information_schema.columns
                                     WHERE table_schema = 'idpay-rimborsi'
                                       AND table_name = 'reward_transaction_history'
                                       AND column_name = 'id'
                                       AND data_type = 'bigint'
                                       AND is_identity = 'YES'
                                       AND identity_generation = 'BY DEFAULT') AS identity_column_count,
                                    (SELECT COUNT(*)
                                     FROM information_schema.columns
                                     WHERE table_schema = 'idpay-rimborsi'
                                       AND table_name = 'reward_transaction_history'
                                       AND column_name = 'event_timestamp'
                                       AND data_type = 'timestamp with time zone'
                                       AND is_nullable = 'NO') AS timestamp_column_count,
                                    (SELECT COUNT(*)
                                     FROM pg_indexes
                                     WHERE schemaname = 'idpay-rimborsi'
                                       AND tablename = 'reward_transaction_history'
                                       AND (
                                           (
                                               indexname = 'idx_reward_transaction_history_transaction_time'
                                               AND indexdef LIKE
                                                   '%(transaction_id, event_timestamp DESC, id DESC)%'
                                           )
                                           OR (
                                               indexname = 'idx_reward_transaction_history_source_batch_time'
                                               AND indexdef LIKE
                                                   '%(source_reward_batch_id, event_timestamp DESC)%'
                                               AND indexdef LIKE '%source_reward_batch_id IS NOT NULL%'
                                           )
                                           OR (
                                               indexname = 'idx_reward_transaction_history_target_batch_time'
                                               AND indexdef LIKE
                                                   '%(target_reward_batch_id, event_timestamp DESC)%'
                                               AND indexdef LIKE '%target_reward_batch_id IS NOT NULL%'
                                           )
                                       )) AS index_count
                                """)
                        .map((row, metadata) -> new HistoryTableShape(
                                row.get("column_count", Long.class),
                                row.get("foreign_key_count", Long.class),
                                row.get("required_audit_column_count", Long.class),
                                row.get("identity_column_count", Long.class),
                                row.get("timestamp_column_count", Long.class),
                                row.get("index_count", Long.class)
                        ))
                        .one())
                .expectNext(new HistoryTableShape(10L, 0L, 4L, 0L, 1L, 3L))
                .verifyComplete();
    }

    @Test
    void shouldPersistTransactionMoveAndItsAuditContext() {
        StepVerifier.create(databaseClient()
                        .sql("""
                                INSERT INTO reward_transaction_history (
                                    transaction_id, initiative_id, source_reward_batch_id,
                                    target_reward_batch_id, event_type, previous_values,
                                    new_values, actor
                                )
                                VALUES (
                                    'history-transaction-1', 'initiative-1',
                                    'batch-previous', 'batch-current', 'BATCH_MOVED',
                                    :previousValues, :newValues, 'operator-1'
                                )
                                """)
                        .bind("previousValues", Json.of("""
                                {"reward_batch_id":"batch-previous","status":"SUSPENDED"}
                                """))
                        .bind("newValues", Json.of("""
                                {"reward_batch_id":"batch-current","status":"CONSULTABLE"}
                                """))
                        .fetch()
                        .rowsUpdated()
                        .then(databaseClient()
                                .sql("""
                                        SELECT
                                            transaction_id,
                                            initiative_id,
                                            source_reward_batch_id,
                                            target_reward_batch_id,
                                            event_type,
                                            previous_values ->> 'status' AS previous_status,
                                            new_values ->> 'status' AS new_status,
                                            event_timestamp IS NOT NULL
                                                AND event_timestamp <= CURRENT_TIMESTAMP
                                                AND event_timestamp >= CURRENT_TIMESTAMP - INTERVAL '1 minute'
                                                AS timestamp_is_recent,
                                            actor
                                        FROM reward_transaction_history
                                        WHERE transaction_id = 'history-transaction-1'
                                        """)
                                .map((row, metadata) -> new HistoryRecord(
                                        row.get("transaction_id", String.class),
                                        row.get("initiative_id", String.class),
                                        row.get("source_reward_batch_id", String.class),
                                        row.get("target_reward_batch_id", String.class),
                                        row.get("event_type", String.class),
                                        row.get("previous_status", String.class),
                                        row.get("new_status", String.class),
                                        row.get("timestamp_is_recent", Boolean.class),
                                        row.get("actor", String.class)
                                ))
                                .one()))
                .expectNext(new HistoryRecord(
                        "history-transaction-1",
                        "initiative-1",
                        "batch-previous",
                        "batch-current",
                        "BATCH_MOVED",
                        "SUSPENDED",
                        "CONSULTABLE",
                        true,
                        "operator-1"
                ))
                .verifyComplete();
    }

    @Test
    void shouldAllowRemovalEventsWithOnlyTheSourceBatchIdentifier() {
        StepVerifier.create(databaseClient()
                        .sql("""
                                INSERT INTO reward_transaction_history (
                                    transaction_id, initiative_id, source_reward_batch_id,
                                    event_type, previous_values, new_values, actor
                                )
                                VALUES (
                                    'history-transaction-removed', 'initiative-1',
                                    'batch-removed', 'TRANSACTION_REMOVED',
                                    '{"reward_batch_id":"batch-removed"}'::JSONB,
                                    '{"reward_batch_id":null}'::JSONB,
                                    'merchant-1'
                                )
                                """)
                        .fetch()
                        .rowsUpdated()
                        .then(databaseClient()
                                .sql("""
                                        SELECT source_reward_batch_id, target_reward_batch_id
                                        FROM reward_transaction_history
                                        WHERE transaction_id = 'history-transaction-removed'
                                        """)
                                .map((row, metadata) -> new BatchReferences(
                                        row.get("source_reward_batch_id", String.class),
                                        row.get("target_reward_batch_id", String.class)
                                ))
                                .one()))
                .expectNext(new BatchReferences("batch-removed", null))
                .verifyComplete();
    }

    @Test
    void shouldDefaultPreviousValuesAndRetainHistoryAfterBatchDeletion() {
        StepVerifier.create(databaseClient()
                        .sql("""
                                INSERT INTO reward_batches (
                                    id, initiative_id, merchant_id, month, pos_type,
                                    status, name, assignee_level
                                )
                                VALUES (
                                    'history-batch-to-delete', 'initiative-history',
                                    'merchant-history', '2026-07', 'PHYSICAL',
                                    'CREATED', 'July', 'L1'
                                )
                                """)
                        .fetch()
                        .rowsUpdated()
                        .then(databaseClient()
                                .sql("""
                                        INSERT INTO reward_transaction_history (
                                            transaction_id, initiative_id,
                                            target_reward_batch_id, event_type,
                                            new_values, actor
                                        )
                                        VALUES (
                                            'history-transaction-2', 'initiative-history',
                                            'history-batch-to-delete', 'TRANSACTION_ASSIGNED',
                                            '{"status":"INVOICED"}'::JSONB,
                                            'batch-worker'
                                        )
                                        """)
                                .fetch()
                                .rowsUpdated())
                        .then(databaseClient()
                                .sql("DELETE FROM reward_batches WHERE id = 'history-batch-to-delete'")
                                .fetch()
                                .rowsUpdated())
                        .then(databaseClient()
                                .sql("""
                                        SELECT
                                            previous_values = '{}'::JSONB AS previous_values_empty,
                                            new_values ->> 'status' AS new_status,
                                            EXISTS (
                                                SELECT 1
                                                FROM reward_batches
                                                WHERE id = 'history-batch-to-delete'
                                            ) AS batch_exists
                                        FROM reward_transaction_history
                                        WHERE transaction_id = 'history-transaction-2'
                                        """)
                                .map((row, metadata) -> new HistoryDefaults(
                                        row.get("previous_values_empty", Boolean.class),
                                        row.get("new_status", String.class),
                                        row.get("batch_exists", Boolean.class)
                                ))
                                .one()))
                .expectNext(new HistoryDefaults(true, "INVOICED", false))
                .verifyComplete();
    }

    @Test
    void shouldRejectHistoryRowsWithoutAnyBatchIdentifier() {
        StepVerifier.create(databaseClient()
                        .sql("""
                                INSERT INTO reward_transaction_history (
                                    transaction_id, initiative_id, event_type, actor
                                )
                                VALUES (
                                    'history-transaction-without-batch',
                                    'initiative-1', 'STATUS_CHANGED', 'operator-1'
                                )
                                """)
                        .fetch()
                        .rowsUpdated())
                .expectErrorMatches(throwable -> throwable.getMessage()
                        .contains("ck_reward_transaction_history_batch_reference"))
                .verify();
    }

    @Test
    void shouldAllowHistoryRowsWithoutChangedValuesWhenNewValuesAreNull() {
        StepVerifier.create(databaseClient()
                        .sql("""
                                INSERT INTO reward_transaction_history (
                                    transaction_id, initiative_id, target_reward_batch_id,
                                    event_type, actor
                                )
                                VALUES (
                                    'history-transaction-without-values',
                                    'initiative-1', 'batch-1',
                                    'STATUS_CHANGED', 'operator-1'
                                )
                                """)
                        .fetch()
                        .rowsUpdated())
                .expectNext(1L)
                .verifyComplete();
    }

    @Test
    void shouldRequirePreviousAndNewValuesToBeJsonObjects() {
        StepVerifier.create(databaseClient()
                        .sql("""
                                INSERT INTO reward_transaction_history (
                                    transaction_id, initiative_id, target_reward_batch_id,
                                    event_type, previous_values, new_values, actor
                                )
                                VALUES (
                                    'history-transaction-invalid-previous',
                                    'initiative-1', 'batch-1',
                                    'STATUS_CHANGED', '[]'::JSONB,
                                    '{"status":"APPROVED"}'::JSONB, 'operator-1'
                                )
                                """)
                        .fetch()
                        .rowsUpdated())
                .expectErrorMatches(throwable -> throwable.getMessage()
                        .contains("ck_reward_transaction_history_previous_values_object"))
                .verify();

        StepVerifier.create(databaseClient()
                        .sql("""
                                INSERT INTO reward_transaction_history (
                                    transaction_id, initiative_id, target_reward_batch_id,
                                    event_type, previous_values, new_values, actor
                                )
                                VALUES (
                                    'history-transaction-invalid-new',
                                    'initiative-1', 'batch-1',
                                    'STATUS_CHANGED', '{"status":"TO_CHECK"}'::JSONB,
                                    '[]'::JSONB, 'operator-1'
                                )
                                """)
                        .fetch()
                        .rowsUpdated())
                .expectErrorMatches(throwable -> throwable.getMessage()
                        .contains("ck_reward_transaction_history_new_values_object"))
                .verify();
    }

    @Test
    void shouldRejectHistoryRowsWhenBothChangedValuesAreEmpty() {
        StepVerifier.create(databaseClient()
                        .sql("""
                            INSERT INTO reward_transaction_history (
                                transaction_id,
                                initiative_id,
                                target_reward_batch_id,
                                event_type,
                                previous_values,
                                new_values,
                                actor
                            )
                            VALUES (
                                'history-transaction-empty-values',
                                'initiative-1',
                                'batch-1',
                                'STATUS_CHANGED',
                                '{}'::JSONB,
                                '{}'::JSONB,
                                'operator-1'
                            )
                            """)
                        .fetch()
                        .rowsUpdated())
                .expectErrorMatches(throwable -> throwable.getMessage()
                        .contains("ck_reward_transaction_history_has_changed_values"))
                .verify();
    }

    private record HistoryTableShape(
            Long columns,
            Long foreignKeys,
            Long requiredAuditColumns,
            Long identityColumns,
            Long timestampColumns,
            Long indexes
    ) {
    }

    private record BatchReferences(String sourceBatchId, String targetBatchId) {
    }

    private record HistoryRecord(
            String transactionId,
            String initiativeId,
            String sourceBatchId,
            String targetBatchId,
            String eventType,
            String previousStatus,
            String newStatus,
            Boolean timestampIsRecent,
            String actor
    ) {
    }

    private record HistoryDefaults(
            Boolean previousValuesEmpty,
            String newStatus,
            Boolean batchExists
    ) {
    }
}
