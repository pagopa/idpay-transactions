package it.gov.pagopa.idpay.transactions.persistence.sql;

import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import it.gov.pagopa.idpay.transactions.support.PostgresqlMigrationTestSupport;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.r2dbc.connection.TransactionAwareConnectionFactoryProxy;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.test.StepVerifier;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Testcontainers(disabledWithoutDocker = true)
class SqlFileProcessingRequestAdapterIntegrationTest extends PostgresqlMigrationTestSupport {

    private static SqlFileProcessingRequestAdapter adapter;

    @BeforeAll
    static void setUpDatabase() {
        applyRepositoryMigrations();
        adapter = new SqlFileProcessingRequestAdapter(
                DSL.using(new TransactionAwareConnectionFactoryProxy(connectionFactory()), SQLDialect.POSTGRES)
        );
    }

    @AfterAll
    static void closeDatabase() {
        closeConnectionFactory();
    }

    @BeforeEach
    void clearDatabase() {
        databaseClient().sql("DELETE FROM file_processing_requests").fetch().rowsUpdated().block();
    }

    @Test
    void readsUnpagedWithStableDefaultOrderAndExplicitSorting() {
        seed("""
                INSERT INTO file_processing_requests (
                    id, request_type, initiative_id, status, request_file_name, request_date,
                    requested_items_count, processed_items_count, merchant_id, business_name, original_file_name
                ) VALUES
                ('oldest', 'TRANSACTIONS_REVOKE', 'initiative-2', 'COMPLETE', 'old.csv', '2026-01-01 09:00:00', 1, 1, 'MRC9', 'B-oldest', 'orig-old.csv'),
                ('z-last', 'TRANSACTIONS_REVOKE', 'initiative-2', 'COMPLETE', 'z.csv',   '2026-01-01 10:00:00', 1, 1, 'MRC9', 'A-z-last', 'orig-z.csv'),
                ('a-first','TRANSACTIONS_REVOKE', 'initiative-2', 'COMPLETE', 'a.csv',   '2026-01-01 10:00:00', 1, 1, 'MRC9', 'C-a-first','orig-a.csv')
                """);

        StepVerifier.create(adapter.findFileProcessingRequests(
                        "initiative-2",
                        "TRANSACTIONS_REVOKE",
                        null,
                        null
                ).map(FileProcessingRequest::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("a-first", "z-last", "oldest"), ids))
                .verifyComplete();

        StepVerifier.create(adapter.findFileProcessingRequests(
                        "initiative-2",
                        "TRANSACTIONS_REVOKE",
                        null,
                        PageRequest.of(0, 10, Sort.by(Sort.Direction.ASC, "businessName"))
                ).map(FileProcessingRequest::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("z-last", "oldest", "a-first"), ids))
                .verifyComplete();
    }

    private void seed(String sql) {
        databaseClient().sql(sql).fetch().rowsUpdated().block();
    }
}

