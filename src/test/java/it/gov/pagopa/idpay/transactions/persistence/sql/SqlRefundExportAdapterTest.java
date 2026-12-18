package it.gov.pagopa.idpay.transactions.persistence.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.support.PostgresqlMigrationTestSupport;
import java.time.LocalDateTime;
import java.time.Month;
import java.util.List;
import java.util.Map;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.r2dbc.repository.support.R2dbcRepositoryFactory;
import org.springframework.r2dbc.connection.TransactionAwareConnectionFactoryProxy;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

@Testcontainers(disabledWithoutDocker = true)
class SqlRefundExportAdapterTest extends PostgresqlMigrationTestSupport {

    private static final LocalDateTime FIRST_DOWNLOAD_DATE = LocalDateTime.of(2026, Month.DECEMBER, 16, 9, 0);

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
        export.setFirstDownloadDate(FIRST_DOWNLOAD_DATE);
        StepVerifier.create(adapter.save(export)
                        .flatMap(updated -> adapter.findByIdAndInitiativeId(updated.getId(), "initiative")))
                .assertNext(loaded -> {
                    assertEquals(RefundExportStatus.DOWNLOADED, loaded.getStatus());
                    assertEquals(FIRST_DOWNLOAD_DATE, loaded.getFirstDownloadDate());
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

    @Test
    void ordersByExplicitSortAndFallsBackToIdTieBreakerAcrossPages() {
        StepVerifier.create(Flux.concat(
                        adapter.save(export("b", "initiative", "zzz", 5, 1)),
                        adapter.save(export("c", "initiative", "aaa", 5, 2)),
                        adapter.save(export("a", "initiative", "mmm", 5, 3))).then())
                .verifyComplete();

        StepVerifier.create(Flux.concat(
                                adapter.findByInitiativeId("initiative", PageRequest.of(0, 2)),
                                adapter.findByInitiativeId("initiative", PageRequest.of(1, 2)))
                        .map(RefundExport::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("a", "b", "c"), ids))
                .verifyComplete();

        StepVerifier.create(adapter.findByInitiativeId("initiative",
                                PageRequest.of(0, 3, Sort.by(Sort.Direction.ASC, "fileName")))
                        .map(RefundExport::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("c", "a", "b"), ids))
                .verifyComplete();

        StepVerifier.create(adapter.findByInitiativeId("initiative",
                                PageRequest.of(0, 3, Sort.by(Sort.Direction.DESC, "progressive")))
                        .map(RefundExport::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("a", "c", "b"), ids))
                .verifyComplete();

        StepVerifier.create(adapter.findByInitiativeId("initiative",
                                PageRequest.of(0, 3, Sort.by("unknownProperty")))
                        .map(RefundExport::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("a", "b", "c"), ids))
                .verifyComplete();
    }

    @Test
    void returnsAllRowsOrderedByCreationDateDescForNullOrUnpagedRequests() {
        StepVerifier.create(Flux.concat(
                        adapter.save(export("old", "initiative", "old", 1, 0)),
                        adapter.save(export("new", "initiative", "new", 3, 1)),
                        adapter.save(export("mid", "initiative", "mid", 2, 2))).then())
                .verifyComplete();

        StepVerifier.create(adapter.findByInitiativeId("initiative", null)
                        .map(RefundExport::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("new", "mid", "old"), ids))
                .verifyComplete();

        StepVerifier.create(adapter.findByInitiativeId("initiative", Pageable.unpaged())
                        .map(RefundExport::getId).collectList())
                .assertNext(ids -> assertEquals(List.of("new", "mid", "old"), ids))
                .verifyComplete();
    }

    @Test
    void registerFirstDownloadOnlyTransitionsNotDownloadedExports() {
        RefundExport notDownloaded = export("e1", "initiative", "file", 1, 0);
        notDownloaded.setOperatorLevel(null);
        LocalDateTime firstDate = LocalDateTime.of(2026, Month.DECEMBER, 16, 9, 0);
        LocalDateTime laterDate = firstDate.plusHours(2);

        StepVerifier.create(adapter.save(notDownloaded)
                        .then(adapter.registerFirstDownload("e1", "initiative", RewardBatchAssignee.L1, firstDate)))
                .assertNext(result -> {
                    assertEquals(RefundExportStatus.DOWNLOADED, result.getStatus());
                    assertEquals(RewardBatchAssignee.L1, result.getOperatorLevel());
                    assertEquals(firstDate, result.getFirstDownloadDate());
                })
                .verifyComplete();

        StepVerifier.create(adapter.registerFirstDownload("e1", "initiative", RewardBatchAssignee.L2, laterDate))
                .assertNext(result -> {
                    assertEquals(RefundExportStatus.DOWNLOADED, result.getStatus());
                    assertEquals(RewardBatchAssignee.L1, result.getOperatorLevel());
                    assertEquals(firstDate, result.getFirstDownloadDate());
                })
                .verifyComplete();

        StepVerifier.create(adapter.registerFirstDownload("e1", "other", RewardBatchAssignee.L2, laterDate))
                .verifyComplete();
        StepVerifier.create(adapter.registerFirstDownload("missing", "initiative", RewardBatchAssignee.L2, laterDate))
                .verifyComplete();
    }

    @Test
    void concurrentFirstDownloadsKeepDateAndOperatorOfTheWinner() {
        RefundExport notDownloaded = export("e1", "initiative", "file", 1, 0);
        notDownloaded.setOperatorLevel(null);
        adapter.save(notDownloaded).block();

        LocalDateTime date1 = LocalDateTime.of(2026, Month.DECEMBER, 16, 9, 0);
        LocalDateTime date2 = date1.plusMinutes(5);
        LocalDateTime date3 = date1.plusMinutes(10);

        List<RefundExport> results = Flux.merge(
                        adapter.registerFirstDownload("e1", "initiative", RewardBatchAssignee.L1, date1)
                                .subscribeOn(Schedulers.parallel()),
                        adapter.registerFirstDownload("e1", "initiative", RewardBatchAssignee.L2, date2)
                                .subscribeOn(Schedulers.parallel()),
                        adapter.registerFirstDownload("e1", "initiative", RewardBatchAssignee.L3, date3)
                                .subscribeOn(Schedulers.parallel()))
                .collectList()
                .block();

        RefundExport persisted = adapter.findByIdAndInitiativeId("e1", "initiative").block();
        assertNotNull(persisted);
        assertEquals(RefundExportStatus.DOWNLOADED, persisted.getStatus());
        assertEquals(3, results.size());
        results.forEach(result -> {
            assertEquals(persisted.getOperatorLevel(), result.getOperatorLevel());
            assertEquals(persisted.getFirstDownloadDate(), result.getFirstDownloadDate());
        });
        // operator level and date must come from the same request
        assertEquals(
                Map.of(RewardBatchAssignee.L1, date1, RewardBatchAssignee.L2, date2, RewardBatchAssignee.L3, date3)
                        .get(persisted.getOperatorLevel()),
                persisted.getFirstDownloadDate());
    }

    private static RefundExport export(String id, String initiativeId, String fileName, int day, int progressive) {
        return RefundExport.builder()
                .id(id)
                .status(RefundExportStatus.NOT_DOWNLOADED)
                .fileName(fileName)
                .creationDate(LocalDateTime.of(2026, Month.DECEMBER, day, 15, 34))
                .numberOfBatches(223L)
                .refundAmountCents(225078900L)
                .initiativeId(initiativeId)
                .progressive(progressive)
                .operatorLevel(RewardBatchAssignee.L3)
                .build();
    }
}
