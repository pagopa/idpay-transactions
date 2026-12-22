package it.gov.pagopa.idpay.transactions.persistence.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchStatus;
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
                new RefundExportSqlMapper(),
                connectionFactory()
        );
    }

    @AfterAll
    static void closeDatabase() {
        closeConnectionFactory();
    }

    @BeforeEach
    void clearDatabase() {
        databaseClient().sql("DELETE FROM reward_transactions").fetch().rowsUpdated().block();
        databaseClient().sql("DELETE FROM reward_batches").fetch().rowsUpdated().block();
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

    @Test
    void nextDischargeNumberIncrementsMonotonically() {
        Integer first = adapter.nextDischargeNumber().block();
        Integer second = adapter.nextDischargeNumber().block();
        assertNotNull(first);
        assertNotNull(second);
        assertTrue(first >= 1);
        assertEquals(first + 1, second);
    }

    @Test
    void completeExportTransitionsApprovedBatchesAtomicallyAndIsIdempotent() {
        insertRewardBatch("b-1", "initiative", "m-1", "2026-11", RewardBatchStatus.APPROVED);
        insertRewardBatch("b-2", "initiative", "m-2", "2026-11", RewardBatchStatus.APPROVED);
        insertRewardTransaction("t-1", "b-1", "initiative", 100000000L);
        insertRewardTransaction("t-2", "b-2", "initiative", 125078900L);

        String explicitId = "8b4c29a6-139a-4f4b-9a9d-bd1f31924c19";
        RefundExport toSave = export(explicitId, "initiative", "E56_20261217_0000010.txt", 17, 10);

        StepVerifier.create(adapter.completeExportAndTransitionBatches(toSave, List.of("b-1", "b-2")))
                .assertNext(saved -> {
                    assertEquals(explicitId, saved.getId());
                    assertEquals(10, saved.getProgressive());
                    assertEquals(RefundExportStatus.NOT_DOWNLOADED, saved.getStatus());
                })
                .verifyComplete();

        assertEquals(RewardBatchStatus.PENDING_REFUND.name(), batchStatus("b-1"));
        assertEquals(RewardBatchStatus.PENDING_REFUND.name(), batchStatus("b-2"));

        // Idempotent retry with same initiativeId + progressive + exportId returns existing record
        StepVerifier.create(adapter.completeExportAndTransitionBatches(toSave, List.of("b-1", "b-2")))
                .assertNext(existing -> {
                    assertEquals(explicitId, existing.getId());
                    assertEquals(10, existing.getProgressive());
                })
                .verifyComplete();

        // Retry with same initiativeId + progressive but different exportId must fail with 409 Conflict
        RefundExport conflicting = export("99999999-139a-4f4b-9a9d-bd1f31924c19", "initiative", "E56_20261217_0000010.txt", 17, 10);
        StepVerifier.create(adapter.completeExportAndTransitionBatches(conflicting, List.of("b-1", "b-2")))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(409, ex.getHttpStatus().value());
                })
                .verify();

        // Retry with same exportId + progressive but different fileName must fail with 409 Conflict
        RefundExport conflictingFileName = export(explicitId, "initiative", "E56_20261217_9999999.txt", 17, 10);
        StepVerifier.create(adapter.completeExportAndTransitionBatches(conflictingFileName, List.of("b-1", "b-2")))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(409, ex.getHttpStatus().value());
                })
                .verify();

        // Retry with same exportId + progressive + fileName but different refundAmountCents must fail with 409 Conflict
        RefundExport conflictingAmount = export(explicitId, "initiative", "E56_20261217_0000010.txt", 17, 10);
        conflictingAmount.setRefundAmountCents(999L);
        StepVerifier.create(adapter.completeExportAndTransitionBatches(conflictingAmount, List.of("b-1", "b-2")))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(409, ex.getHttpStatus().value());
                })
                .verify();
    }

    @Test
    void completeExportRollsBackWhenAnyBatchIsNotApproved() {
        insertRewardBatch("b-ok", "initiative", "m-1", "2026-12", RewardBatchStatus.APPROVED);
        insertRewardBatch("b-sent", "initiative", "m-2", "2026-12", RewardBatchStatus.SENT);
        insertRewardTransaction("t-ok", "b-ok", "initiative", 225078900L);

        RefundExport toSave = export(null, "initiative", "E56_20261217_0000011.txt", 17, 11);

        StepVerifier.create(adapter.completeExportAndTransitionBatches(toSave, List.of("b-ok", "b-sent")))
                .expectErrorSatisfies(error -> assertInstanceOf(ClientExceptionWithBody.class, error))
                .verify();

        assertEquals(RewardBatchStatus.APPROVED.name(), batchStatus("b-ok"));
        assertEquals(0L, adapter.countByInitiativeId("initiative").block());
    }

    @Test
    void completeExportRollsBackBatchUpdateWhenInsertConflictsOnExportId() {
        String sharedExportId = "22222222-139a-4f4b-9a9d-bd1f31924c19";
        RefundExport existing = export(sharedExportId, "initiative", "E56_20261217_0000020.txt", 17, 20);
        adapter.save(existing).block();

        insertRewardBatch("b-rollback", "initiative", "m-1", "2026-12", RewardBatchStatus.APPROVED);
        insertRewardTransaction("t-rollback", "b-rollback", "initiative", 2000L);

        RefundExport conflicting = export(sharedExportId, "initiative", "E56_20261217_0000021.txt", 17, 21);
        conflicting.setNumberOfBatches(1L);
        conflicting.setRefundAmountCents(2000L);

        StepVerifier.create(adapter.completeExportAndTransitionBatches(conflicting, List.of("b-rollback")))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(409, ex.getHttpStatus().value());
                })
                .verify();

        assertEquals(RewardBatchStatus.APPROVED.name(), batchStatus("b-rollback"));
        assertEquals(1L, adapter.countByInitiativeId("initiative").block());
    }

    @Test
    void completeExportRejectsZeroAmountOrTotalMismatchAndSerializesConcurrentRetries() {
        insertRewardBatch("b-zero", "initiative", "m-1", "2026-12", RewardBatchStatus.APPROVED);
        RefundExport zeroExport = export("11111111-139a-4f4b-9a9d-bd1f31924c19", "initiative", "E56_20261217_0000012.txt", 17, 12);
        zeroExport.setNumberOfBatches(1L);
        zeroExport.setRefundAmountCents(1000L);

        StepVerifier.create(adapter.completeExportAndTransitionBatches(zeroExport, List.of("b-zero")))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(409, ex.getHttpStatus().value());
                })
                .verify();
        assertEquals(RewardBatchStatus.APPROVED.name(), batchStatus("b-zero"));

        insertRewardTransaction("t-zero", "b-zero", "initiative", 2000L);
        StepVerifier.create(adapter.completeExportAndTransitionBatches(zeroExport, List.of("b-zero")))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(409, ex.getHttpStatus().value());
                })
                .verify();
        assertEquals(RewardBatchStatus.APPROVED.name(), batchStatus("b-zero"));

        zeroExport.setRefundAmountCents(2000L);
        List<RefundExport> concurrentResults = Flux.merge(
                        adapter.completeExportAndTransitionBatches(zeroExport, List.of("b-zero"))
                                .subscribeOn(Schedulers.parallel()),
                        adapter.completeExportAndTransitionBatches(zeroExport, List.of("b-zero"))
                                .subscribeOn(Schedulers.parallel()))
                .collectList()
                .block();
        assertNotNull(concurrentResults);
        assertEquals(2, concurrentResults.size());
        assertEquals(1L, adapter.countByInitiativeId("initiative").block());
    }

    private void insertRewardTransaction(String id, String batchId, String initiativeId, long accruedRewardCents) {
        databaseClient().sql("""
                INSERT INTO reward_transactions (
                    transaction_id, initiative_id, reward_batch_id, reward_batch_trx_status, accrued_reward_cents
                ) VALUES (:id, :initiativeId, :batchId, 'APPROVED', :amount)
                """)
                .bind("id", id)
                .bind("initiativeId", initiativeId)
                .bind("batchId", batchId)
                .bind("amount", accruedRewardCents)
                .fetch()
                .rowsUpdated()
                .block();
    }

    private void insertRewardBatch(String id, String initiativeId, String merchantId, String month, RewardBatchStatus status) {
        databaseClient().sql("""
                INSERT INTO reward_batches (id, initiative_id, merchant_id, month, pos_type, status, name, assignee_level)
                VALUES (:id, :initiativeId, :merchantId, :month, 'PHYSICAL', :status, 'Batch', 'L3')
                """)
                .bind("id", id)
                .bind("initiativeId", initiativeId)
                .bind("merchantId", merchantId)
                .bind("month", month)
                .bind("status", status.name())
                .fetch()
                .rowsUpdated()
                .block();
    }

    private String batchStatus(String id) {
        return databaseClient().sql("SELECT status FROM reward_batches WHERE id = :id")
                .bind("id", id)
                .map(row -> row.get("status", String.class))
                .one()
                .block();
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
