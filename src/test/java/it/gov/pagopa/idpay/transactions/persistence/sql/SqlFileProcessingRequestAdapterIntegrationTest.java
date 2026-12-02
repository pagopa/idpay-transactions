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

import java.time.LocalDateTime;
import java.time.Month;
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
    void appliesMerchantAndOperatorScopesWithPaginationAndCounts() {
        seed("""
                INSERT INTO file_processing_requests (
                    id, request_type, initiative_id, status, request_file_name, request_date, elaboration_date,
                    merchant_id, business_name, requested_items_count, processed_items_count, operator_level,
                    report_file_name, original_file_name
                ) VALUES
                ('m-first',  'TRANSACTIONS_REVOKE', 'initiative-1', 'PARTIAL',   'req-1.csv', '2026-01-01 10:00:00', '2026-01-01 10:30:00', 'MRC1', 'Merchant 1', 10, 9,  NULL, 'rep-1.csv', 'orig-1.csv'),
                ('m-second', 'TRANSACTIONS_REVOKE', 'initiative-1', 'COMPLETE',  'req-2.csv', '2026-01-01 11:00:00', '2026-01-01 11:10:00', 'MRC1', 'Merchant 1', 11, 11, NULL, NULL,       'orig-2.csv'),
                ('m-other',  'TRANSACTIONS_REVOKE', 'initiative-1', 'PARTIAL',   'req-3.csv', '2026-01-01 12:00:00', '2026-01-01 12:15:00', 'MRC2', 'Merchant 2', 12, 8,  NULL, 'rep-3.csv', 'orig-3.csv'),
                ('op-only',  'TRANSACTIONS_REVOKE', 'initiative-1', 'IN_PROCESS','req-4.csv', '2026-01-01 13:00:00', NULL,                  NULL,   NULL,         2,  0,  'L2', NULL,       'orig-4.csv')
                """);

        StepVerifier.create(adapter.findFileProcessingRequests(
                        "MRC1",
                        null,
                        "initiative-1",
                        "TRANSACTIONS_REVOKE",
                        null,
                        PageRequest.of(0, 1, Sort.by(Sort.Direction.ASC, "requestDate"))
                ))
                .assertNext(row -> assertEquals("m-first", row.getId()))
                .verifyComplete();

        StepVerifier.create(adapter.countFileProcessingRequests(
                        "MRC1",
                        null,
                        "initiative-1",
                        "TRANSACTIONS_REVOKE",
                        null
                ))
                .expectNext(2L)
                .verifyComplete();

        StepVerifier.create(adapter.findFileProcessingRequests(
                        null,
                        "operator1",
                        "initiative-1",
                        "TRANSACTIONS_REVOKE",
                        null,
                        PageRequest.of(0, 10)
                ).map(FileProcessingRequest::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("op-only"), ids))
                .verifyComplete();

        StepVerifier.create(adapter.countFileProcessingRequests(
                        null,
                        "operator1",
                        "initiative-1",
                        "TRANSACTIONS_REVOKE",
                        null
                ))
                .expectNext(1L)
                .verifyComplete();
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
                        "MRC9",
                        null,
                        "initiative-2",
                        "TRANSACTIONS_REVOKE",
                        null,
                        null
                ).map(FileProcessingRequest::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("a-first", "z-last", "oldest"), ids))
                .verifyComplete();

        StepVerifier.create(adapter.findFileProcessingRequests(
                        "MRC9",
                        null,
                        "initiative-2",
                        "TRANSACTIONS_REVOKE",
                        null,
                        PageRequest.of(0, 10, Sort.by(Sort.Direction.ASC, "businessName"))
                ).map(FileProcessingRequest::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("z-last", "oldest", "a-first"), ids))
                .verifyComplete();
    }

    @Test
    void findsByIdForDownloadScopeAndMapsDateAndCounters() {
        seed("""
                INSERT INTO file_processing_requests (
                    id, request_type, initiative_id, status, request_file_name, request_date, elaboration_date,
                    merchant_id, business_name, requested_items_count, processed_items_count, operator_level,
                    report_file_name, original_file_name
                ) VALUES
                ('download-1', 'TRANSACTIONS_REVOKE', 'initiative-3', 'PARTIAL', 'request.csv', '2026-01-10 11:00:00', '2026-01-10 12:00:00',
                 'MRC-DL', 'Merchant Download', 120, 118, 'L2', 'report.csv', 'original.csv')
                """);

        StepVerifier.create(adapter.findFileProcessingRequestById(
                        "MRC-DL",
                        null,
                        "initiative-3",
                        "download-1"
                ))
                .assertNext(row -> {
                    assertEquals("download-1", row.getId());
                    assertEquals("request.csv", row.getRequestFileName());
                    assertEquals("report.csv", row.getReportFileName());
                    assertEquals("original.csv", row.getOriginalFileName());
                    assertEquals(120L, row.getRequestedItemsCount());
                    assertEquals(118L, row.getProcessedItemsCount());
                    assertEquals(LocalDateTime.of(2026, Month.JANUARY, 10, 11, 0), row.getRequestDate());
                    assertEquals(LocalDateTime.of(2026, Month.JANUARY, 10, 12, 0), row.getElaborationDate());
                })
                .verifyComplete();

        StepVerifier.create(adapter.findFileProcessingRequestById(
                        "OTHER-MERCHANT",
                        null,
                        "initiative-3",
                        "download-1"
                ))
                .verifyComplete();

        StepVerifier.create(adapter.findFileProcessingRequestById(
                        null,
                        "operator1",
                        "initiative-3",
                        "download-1"
                ))
                .assertNext(row -> assertEquals("download-1", row.getId()))
                .verifyComplete();
    }

    private void seed(String sql) {
        databaseClient().sql(sql).fetch().rowsUpdated().block();
    }
}

