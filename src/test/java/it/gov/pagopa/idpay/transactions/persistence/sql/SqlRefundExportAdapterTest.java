package it.gov.pagopa.idpay.transactions.persistence.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.support.PostgresqlMigrationTestSupport;
import java.time.LocalDateTime;
import java.util.List;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.r2dbc.repository.support.R2dbcRepositoryFactory;
import org.springframework.r2dbc.connection.TransactionAwareConnectionFactoryProxy;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

@Testcontainers(disabledWithoutDocker = true)
class SqlRefundExportAdapterTest extends PostgresqlMigrationTestSupport {

    private static SqlRefundExportAdapter adapter;

    @BeforeAll
    static void setUpDatabase() {
        applyRepositoryMigrations();
        adapter = new SqlRefundExportAdapter(
                transactionalOperator(),
                new R2dbcRepositoryFactory(r2dbcEntityTemplate()).getRepository(RefundExportSqlRepository.class),
                r2dbcEntityTemplate(),
                DSL.using(new TransactionAwareConnectionFactoryProxy(connectionFactory()), SQLDialect.POSTGRES),
                new RefundExportSqlMapper()
        );
    }

    @AfterAll
    static void closeDatabase() {
        closeConnectionFactory();
    }

    @BeforeEach
    void clearDatabase() {
        databaseClient().sql("DELETE FROM refund_exports").fetch().rowsUpdated().block();
    }

    @Test
    void insertsThenUpdatesAndMapsAllFields() {
        RefundExport export = export(null, "initiative", "121226-141226", 1, 0);

        StepVerifier.create(adapter.save(export)
                        .flatMap(saved -> adapter.findByIdAndInitiativeId(saved.getId(), "initiative")))
                .assertNext(loaded -> {
                    assertNotNull(export.getId());
                    assertEquals(export.getId(), loaded.getId());
                    assertEquals(RefundExportStatus.NOT_DOWNLOADED, loaded.getStatus());
                    assertEquals("121226-141226", loaded.getFileName());
                    assertEquals(export.getCreationDate(), loaded.getCreationDate());
                    assertNull(loaded.getFirstDownloadDate());
                    assertEquals(223L, loaded.getNumberOfBatches());
                    assertEquals(225078900L, loaded.getRefundAmountCents());
                    assertEquals("initiative", loaded.getInitiativeId());
                    assertEquals(0, loaded.getProgressive());
                    assertEquals(RewardBatchAssignee.L3, loaded.getOperatorLevel());
                })
                .verifyComplete();

        export.setStatus(RefundExportStatus.DOWNLOADED);
        export.setFirstDownloadDate(LocalDateTime.of(2026, 12, 16, 9, 0));
        StepVerifier.create(adapter.save(export)
                        .flatMap(updated -> adapter.findByIdAndInitiativeId(updated.getId(), "initiative")))
                .assertNext(loaded -> {
                    assertEquals(RefundExportStatus.DOWNLOADED, loaded.getStatus());
                    assertEquals(LocalDateTime.of(2026, 12, 16, 9, 0), loaded.getFirstDownloadDate());
                })
                .verifyComplete();

        StepVerifier.create(adapter.findByIdAndInitiativeId(export.getId(), "other"))
                .verifyComplete();
    }

    @Test
    void listsByInitiativeOrderedByCreationDateDescWithPaginationAndCount() {
        StepVerifier.create(Flux.concat(
                        adapter.save(export("old", "initiative", "old", 1, 0)),
                        adapter.save(export("new", "initiative", "new", 3, 2)),
                        adapter.save(export("mid", "initiative", "mid", 2, 1)),
                        adapter.save(export("foreign", "other", "foreign", 4, 0))).then())
                .verifyComplete();

        StepVerifier.create(adapter.findByInitiativeId("initiative", PageRequest.of(0, 2))
                        .map(RefundExport::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("new", "mid"), ids))
                .verifyComplete();

        StepVerifier.create(adapter.findByInitiativeId("initiative", PageRequest.of(1, 2))
                        .map(RefundExport::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("old"), ids))
                .verifyComplete();

        StepVerifier.create(adapter.countByInitiativeId("initiative"))
                .assertNext(count -> assertEquals(3L, count))
                .verifyComplete();
    }

    private static RefundExport export(String id, String initiativeId, String fileName, int day, int progressive) {
        return RefundExport.builder()
                .id(id)
                .status(RefundExportStatus.NOT_DOWNLOADED)
                .fileName(fileName)
                .creationDate(LocalDateTime.of(2026, 12, day, 15, 34))
                .numberOfBatches(223L)
                .refundAmountCents(225078900L)
                .initiativeId(initiativeId)
                .progressive(progressive)
                .operatorLevel(RewardBatchAssignee.L3)
                .build();
    }
}
