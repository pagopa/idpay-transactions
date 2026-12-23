package it.gov.pagopa.idpay.transactions.persistence.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import it.gov.pagopa.common.reactive.kafka.exception.PermanentMessageException;
import it.gov.pagopa.idpay.transactions.dto.ReasonDTO;
import it.gov.pagopa.idpay.transactions.enums.PosType;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchTrxStatus;
import it.gov.pagopa.idpay.transactions.enums.SyncTrxStatus;
import it.gov.pagopa.idpay.transactions.model.ChecksError;
import it.gov.pagopa.idpay.transactions.model.Reward;
import it.gov.pagopa.idpay.transactions.model.RewardBatch;
import it.gov.pagopa.idpay.transactions.model.RewardBatchFactory;
import it.gov.pagopa.idpay.transactions.model.RewardTransaction;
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
import org.springframework.data.r2dbc.repository.support.R2dbcRepositoryFactory;
import org.springframework.r2dbc.connection.TransactionAwareConnectionFactoryProxy;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers(disabledWithoutDocker = true)
class SqlRewardTransactionAdapterTest extends PostgresqlMigrationTestSupport {

    private static SqlRewardTransactionAdapter adapter;
    private static SqlInvoicedTransactionAssignmentAdapter assignmentAdapter;
    private static SqlRewardBatchListAdapter batchListAdapter;

    @BeforeAll
    static void setUpDatabase() {
        applyRepositoryMigrations();
        var dslContext = DSL.using(
                new TransactionAwareConnectionFactoryProxy(connectionFactory()),
                SQLDialect.POSTGRES
        );
        var jsonMapper = JsonMapper.builder().build();
        var transactionMapper = new RewardTransactionSqlMapper(jsonMapper);
        var batchMapper = new RewardBatchSqlMapper(jsonMapper);
        adapter = new SqlRewardTransactionAdapter(
                transactionalOperator(),
                dslContext,
                transactionMapper
        );
        assignmentAdapter = new SqlInvoicedTransactionAssignmentAdapter(
                transactionalOperator(),
                dslContext,
                connectionFactory(),
                new SqlRewardBatchAdapter(
                        transactionalOperator(),
                        dslContext,
                        connectionFactory(),
                        new R2dbcRepositoryFactory(r2dbcEntityTemplate())
                                .getRepository(RewardBatchSqlRepository.class),
                        batchMapper
                ),
                adapter,
                batchMapper,
                transactionMapper
        );
        batchListAdapter = new SqlRewardBatchListAdapter(dslContext, batchMapper);
    }

    @AfterAll
    static void closeDatabase() {
        closeConnectionFactory();
    }

    @BeforeEach
    void clearDatabase() {
        databaseClient()
                .sql("DELETE FROM reward_transactions")
                .fetch()
                .rowsUpdated()
                .then(databaseClient()
                        .sql("DELETE FROM reward_batches")
                        .fetch()
                        .rowsUpdated())
                .block();
    }

    @Test
    void shouldRoundTripJsonAndDeriveAccruedRewardForTheTransactionInitiative() {
        RewardTransaction transaction = transaction("transaction-json", "initiative-1");
        RewardTransactionSqlMapper mapper = new RewardTransactionSqlMapper(JsonMapper.builder().build());

        RewardTransaction restored = mapper.fromEntity(mapper.toEntity(transaction));

        assertEquals(List.of("initiative-1"), restored.getInitiatives());
        assertEquals(transaction.getRewards(), restored.getRewards());
        assertEquals(transaction.getInitiativeRejectionReasons(), restored.getInitiativeRejectionReasons());
        assertEquals(transaction.getRewardBatchRejectionReason(), restored.getRewardBatchRejectionReason());
        assertEquals(750L, mapper.toEntity(transaction).accruedRewardCents());
    }

    @Test
    void shouldPreservePartialReversalAmountWhenLaterSnapshotOmitsIt() {
        RewardTransaction partial = transaction("transaction-partial", "initiative-1");
        partial.setTransactionRevision(2L);
        partial.setPartialReversalAmountCents(400L);
        RewardTransaction later = transaction("transaction-partial", "initiative-1");
        later.setTransactionRevision(3L);

        StepVerifier.create(adapter.upsert(partial).then(adapter.upsert(later)))
                .assertNext(saved -> {
                    assertEquals(400L, saved.getPartialReversalAmountCents());
                    assertEquals(3L, saved.getTransactionRevision());
                })
                .verifyComplete();
    }

    @Test
    void shouldPersistNegativeAccruedRewardThroughGenericUpsert() {
        RewardTransaction transaction = transactionWithAccruedReward(
                "transaction-negative-accrued-reward",
                "initiative-1",
                -6000L
        );
        transaction.setTransactionRevision(1L);

        StepVerifier.create(adapter.upsert(transaction))
                .assertNext(saved -> assertEquals(
                        -6000L,
                        saved.getRewards().get("initiative-1").getAccruedRewardCents()
                ))
                .verifyComplete();

        assertPersistedNegativeAccruedReward(transaction.getId());
    }

    @Test
    void shouldRejectTransactionsWithoutExactlyOneInitiative() {
        RewardTransaction transaction = transaction("transaction-invalid", "initiative-1");
        transaction.setInitiatives(List.of("initiative-1", "initiative-2"));
        RewardTransactionSqlMapper mapper = new RewardTransactionSqlMapper(JsonMapper.builder().build());

        assertThrows(PermanentMessageException.class, () -> mapper.toEntity(transaction));
    }

    @Test
    void shouldIdempotentlyUpdateTransactionWithinItsInitiative() {
        RewardTransaction first = transaction("transaction-upsert", "initiative-1");
        first.setTransactionRevision(1L);
        RewardTransaction retry = transaction("transaction-upsert", "initiative-1");
        retry.setTransactionRevision(2L);
        retry.setStatus("INVOICED");
        retry.setAmountCents(2_000L);
        retry.setRewards(Map.of("initiative-1", Reward.builder().accruedRewardCents(1_100L).build()));

        StepVerifier.create(adapter.upsert(first)
                        .then(adapter.upsert(retry)))
                .assertNext(saved -> {
                    assertEquals("INVOICED", saved.getStatus());
                    assertEquals(2_000L, saved.getAmountCents());
                    assertEquals(1_100L, saved.getRewards().get("initiative-1").getAccruedRewardCents());
                    assertEquals(2L, saved.getTransactionRevision());
                })
                .verifyComplete();

        StepVerifier.create(databaseClient()
                        .sql("SELECT COUNT(*) AS count FROM reward_transactions")
                        .map((row, metadata) -> row.get("count", Long.class))
                        .one())
                .expectNext(1L)
                .verifyComplete();
    }

    @Test
    void shouldApplyOnlyNewerGenericRevisionsWithoutOverwritingLocalMembership() {
        RewardTransaction original = transaction("transaction-revision", "initiative-1");
        original.setTransactionRevision(1L);
        RewardTransaction newer = transaction("transaction-revision", "initiative-1");
        newer.setTransactionRevision(2L);
        newer.setStatus("INVOICED");
        newer.setAmountCents(2_000L);
        newer.setRewards(Map.of(
                "initiative-1",
                Reward.builder().accruedRewardCents(1_100L).build()
        ));
        RewardTransaction sameRevision = transaction("transaction-revision", "initiative-1");
        sameRevision.setTransactionRevision(2L);
        sameRevision.setStatus("REFUNDED");
        RewardTransaction older = transaction("transaction-revision", "initiative-1");
        older.setTransactionRevision(1L);
        older.setStatus("CANCELLED");

        StepVerifier.create(adapter.upsert(original)
                        .then(databaseClient()
                                .sql("""
                                        INSERT INTO reward_batches (
                                            id, initiative_id, merchant_id, month, pos_type,
                                            status, name, assignee_level
                                        )
                                        VALUES (
                                            'revision-batch', 'initiative-1', 'merchant', '2026-07',
                                            'PHYSICAL', 'CREATED', 'July', 'L1'
                                        )
                                        """)
                                .fetch()
                                .rowsUpdated())
                        .then(databaseClient()
                                .sql("""
                                        UPDATE reward_transactions
                                        SET reward_batch_id = 'revision-batch',
                                            reward_batch_trx_status = 'CONSULTABLE',
                                            reward_batch_inclusion_date = TIMESTAMP '2026-07-01 10:00:00',
                                            sampling_key = 77
                                        WHERE transaction_id = 'transaction-revision'
                                        """)
                                .fetch()
                                .rowsUpdated())
                        .then(adapter.upsert(newer))
                        .then(adapter.upsert(sameRevision))
                        .then(adapter.upsert(older)))
                .assertNext(saved -> {
                    assertEquals("INVOICED", saved.getStatus());
                    assertEquals(2L, saved.getTransactionRevision());
                    assertEquals(2_000L, saved.getAmountCents());
                    assertEquals(
                            1_100L,
                            saved.getRewards().get("initiative-1").getAccruedRewardCents()
                    );
                    assertEquals("revision-batch", saved.getRewardBatchId());
                    assertEquals(RewardBatchTrxStatus.CONSULTABLE, saved.getRewardBatchTrxStatus());
                    assertEquals(77, saved.getSamplingKey());
                })
                .verifyComplete();
    }

    @Test
    void shouldAcquireAssignedBatchLockBeforeSynchronizingAccruedReward() {
        String batchId = "generic-lock-batch";
        String transactionId = "generic-lock-transaction";
        RewardTransaction assigned = invoicedTransaction(transactionId, "initiative-1", 1L);
        RewardBatch batch = batch(batchId);
        RewardTransaction newer = transactionWithAccruedReward(transactionId, "initiative-1", 1_100L);
        newer.setStatus(SyncTrxStatus.INVOICED.name());
        newer.setTransactionRevision(2L);
        newer.setAmountCents(2_000L);

        StepVerifier.create(assignmentAdapter.assignInvoicedTransaction(assigned, batch, 77)
                        .then(SqlBatchLockTestSupport.holdBatch(
                                connectionFactory(),
                                batchId,
                                "initiative-1"
                        ).flatMap(batchLock -> {
                            var pending = adapter.upsert(newer).toFuture();
                            return SqlBatchLockTestSupport.blockedByWithin(
                                            connectionFactory(),
                                            batchLock.backendPid()
                                    )
                                    .flatMap(blocked -> {
                                        Mono<Void> evidence = blocked
                                                ? persistedTransactionState(transactionId)
                                                        .doOnNext(state -> {
                                                            assertEquals(750L, state.accruedRewardCents());
                                                            assertEquals(batchId, state.batchId());
                                                        })
                                                        .then()
                                                : Mono.empty();
                                        return evidence
                                                .then(batchLock.release())
                                                .then(Mono.fromFuture(pending))
                                                .map(saved -> {
                                                    assertTrue(blocked,
                                                            "generic synchronization must wait for the batch row lock");
                                                    return saved;
                                                });
                                    })
                                    .onErrorResume(error -> batchLock.release().then(Mono.error(error)));
                        })))
                .assertNext(saved -> {
                    assertEquals(batchId, saved.getRewardBatchId());
                    assertEquals(1_100L,
                            saved.getRewards().get("initiative-1").getAccruedRewardCents());
                    assertEquals(2L, saved.getTransactionRevision());
                })
                .verifyComplete();
    }

    @Test
    void shouldRetryWhenMembershipChangesWhileWaitingForTheCurrentBatchLock() {
        String sourceBatchId = "generic-membership-source";
        String targetBatchId = "generic-membership-target";
        String transactionId = "generic-membership-transaction";
        RewardTransaction assigned = invoicedTransaction(transactionId, "initiative-1", 1L);
        RewardTransaction newer = transactionWithAccruedReward(transactionId, "initiative-1", 1_100L);
        newer.setStatus(SyncTrxStatus.INVOICED.name());
        newer.setTransactionRevision(2L);

        StepVerifier.create(assignmentAdapter.assignInvoicedTransaction(
                                assigned,
                                batch(sourceBatchId),
                                77
                        )
                        .then(databaseClient()
                                .sql("""
                                        INSERT INTO reward_batches (
                                            id, initiative_id, merchant_id, month, pos_type,
                                            status, name, assignee_level
                                        )
                                        VALUES (
                                            :targetBatchId, 'initiative-1', 'merchant', '2026-08',
                                            'PHYSICAL', 'CREATED', 'August', 'L1'
                                        )
                                        """)
                                .bind("targetBatchId", targetBatchId)
                                .fetch()
                                .rowsUpdated()
                                .then())
                        .then(SqlBatchLockTestSupport.holdBatchAndMoveTransaction(
                                connectionFactory(),
                                sourceBatchId,
                                targetBatchId,
                                "initiative-1",
                                transactionId
                        ).flatMap(batchLock -> {
                            var pending = adapter.upsert(newer).toFuture();
                            return SqlBatchLockTestSupport.blockedByWithin(
                                            connectionFactory(),
                                            batchLock.backendPid()
                                    )
                                    .flatMap(blocked -> batchLock.commit()
                                            .then(Mono.fromFuture(pending))
                                            .map(saved -> {
                                                assertTrue(blocked,
                                                        "synchronization must wait for the observed batch lock");
                                                return saved;
                                            }))
                                    .onErrorResume(error -> batchLock.release().then(Mono.error(error)));
                        })))
                .assertNext(saved -> {
                    assertEquals(targetBatchId, saved.getRewardBatchId());
                    assertEquals(
                            1_100L,
                            saved.getRewards().get("initiative-1").getAccruedRewardCents()
                    );
                    assertEquals(2L, saved.getTransactionRevision());
                })
                .verifyComplete();
    }

    @Test
    void shouldKeepGenericUpsertStatusAgnosticForANewerRefundedSnapshot() {
        RewardTransaction invoiced = invoicedTransaction(
                "transaction-generic-refunded",
                "initiative-1",
                1L
        );
        RewardTransaction refunded = transaction("transaction-generic-refunded", "initiative-1");
        refunded.setTransactionRevision(2L);
        refunded.setStatus(SyncTrxStatus.REFUNDED.name());

        StepVerifier.create(assignmentAdapter.assignInvoicedTransaction(
                                invoiced,
                                batch("generic-refunded-batch"),
                                77
                        )
                        .then(adapter.upsert(refunded)))
                .assertNext(saved -> {
                    assertEquals(SyncTrxStatus.REFUNDED.name(), saved.getStatus());
                    assertEquals("generic-refunded-batch", saved.getRewardBatchId());
                    assertEquals(RewardBatchTrxStatus.CONSULTABLE, saved.getRewardBatchTrxStatus());
                    assertEquals(77, saved.getSamplingKey());
                })
                .verifyComplete();
    }

    @Test
    void shouldAcquireCurrentBatchLockBeforeRefundedDetachAndKeepSnapshotsUnchanged() {
        String batchId = "refunded-lock-batch";
        String transactionId = "refunded-lock-transaction";
        RewardTransaction invoiced = invoicedTransaction(transactionId, "initiative-1", 1L);
        RewardTransaction refunded = transactionWithAccruedReward(transactionId, "initiative-1", 900L);
        refunded.setStatus(SyncTrxStatus.REFUNDED.name());
        refunded.setTransactionRevision(2L);

        StepVerifier.create(assignmentAdapter.assignInvoicedTransaction(
                                invoiced,
                                batch(batchId),
                                77
                        )
                        .then(databaseClient()
                                .sql("""
                                        UPDATE reward_batches
                                        SET initial_amount_cents_at_send = 321,
                                            suspended_amount_cents_at_approving = 654
                                        WHERE id = :batchId
                                        """)
                                .bind("batchId", batchId)
                                .fetch()
                                .rowsUpdated()
                                .then())
                        .then(SqlBatchLockTestSupport.holdBatch(
                                connectionFactory(),
                                batchId,
                                "initiative-1"
                        ).flatMap(batchLock -> {
                            var pending = adapter.upsertRefundedAndDetach(refunded).toFuture();
                            return SqlBatchLockTestSupport.blockedByWithin(
                                            connectionFactory(),
                                            batchLock.backendPid()
                                    )
                                    .flatMap(blocked -> {
                                        Mono<Void> evidence = blocked
                                                ? Mono.zip(
                                                                persistedTransactionState(transactionId),
                                                                lifecycleSnapshots(batchId)
                                                        )
                                                        .doOnNext(state -> {
                                                            assertEquals(batchId, state.getT1().batchId());
                                                            assertEquals(
                                                                    new LifecycleSnapshots(321L, 654L),
                                                                    state.getT2()
                                                            );
                                                        })
                                                        .then()
                                                : Mono.empty();
                                        return evidence
                                                .then(batchLock.release())
                                                .then(Mono.fromFuture(pending))
                                                .map(saved -> {
                                                    assertTrue(blocked,
                                                            "REFUNDED detach must wait for the current batch row lock");
                                                    return saved;
                                                });
                                    })
                                    .onErrorResume(error -> batchLock.release().then(Mono.error(error)));
                        })))
                .assertNext(saved -> {
                    assertNull(saved.getRewardBatchId());
                    assertNull(saved.getRewardBatchTrxStatus());
                    assertEquals(2L, saved.getTransactionRevision());
                })
                .verifyComplete();

        StepVerifier.create(lifecycleSnapshots(batchId))
                .expectNext(new LifecycleSnapshots(321L, 654L))
                .verifyComplete();
    }

    @Test
    void shouldDetachAssignedMembershipAndPersistNegativeRewardWhenPersistingANewerRefundedSnapshot() {
        RewardTransaction invoiced = invoicedTransaction("transaction-refunded-detach", "initiative-1", 1L);
        ChecksError checksError = new ChecksError(
                true, false, false, false, false, false, false, false
        );
        invoiced.setChecksError(checksError);
        RewardTransaction refunded = transactionWithAccruedReward(
                "transaction-refunded-detach",
                "initiative-1",
                -6000L
        );
        refunded.setTransactionRevision(2L);
        refunded.setStatus(SyncTrxStatus.REFUNDED.name());

        StepVerifier.create(assignmentAdapter.assignInvoicedTransaction(
                                invoiced,
                                batch("refunded-detach-batch"),
                                77
                        )
                        .then(adapter.upsertRefundedAndDetach(refunded)))
                .assertNext(saved -> {
                    assertEquals(SyncTrxStatus.REFUNDED.name(), saved.getStatus());
                    assertEquals(2L, saved.getTransactionRevision());
                    assertEquals(
                            -6000L,
                            saved.getRewards().get("initiative-1").getAccruedRewardCents()
                    );
                    assertNull(saved.getRewardBatchId());
                    assertNull(saved.getRewardBatchTrxStatus());
                    assertNull(saved.getRewardBatchInclusionDate());
                    assertEquals(0, saved.getSamplingKey());
                    assertEquals(checksError, saved.getChecksError());
                })
                .verifyComplete();

        assertPersistedNegativeAccruedReward(refunded.getId());
    }

    @Test
    void shouldPersistRefundedStatusForAnAlreadyUnassignedTransaction() {
        RewardTransaction original = transaction("transaction-refunded-unassigned", "initiative-1");
        original.setTransactionRevision(1L);
        original.setRewardBatchTrxStatus(null);
        original.setSamplingKey(0);
        RewardTransaction refunded = transaction("transaction-refunded-unassigned", "initiative-1");
        refunded.setTransactionRevision(2L);
        refunded.setStatus(SyncTrxStatus.REFUNDED.name());
        refunded.setRewardBatchTrxStatus(null);
        refunded.setSamplingKey(0);

        StepVerifier.create(adapter.upsert(original)
                        .then(adapter.upsertRefundedAndDetach(refunded)))
                .assertNext(saved -> {
                    assertEquals("REFUNDED", saved.getStatus());
                    assertNull(saved.getRewardBatchId());
                    assertNull(saved.getRewardBatchTrxStatus());
                    assertEquals(0, saved.getSamplingKey());
                })
                .verifyComplete();
    }

    @Test
    void shouldIgnoreARetryOfAnAlreadyAppliedRefundedSnapshot() {
        RewardTransaction invoiced = invoicedTransaction("transaction-refunded-retry", "initiative-1", 1L);
        RewardTransaction refunded = transaction("transaction-refunded-retry", "initiative-1");
        refunded.setTransactionRevision(2L);
        refunded.setStatus(SyncTrxStatus.REFUNDED.name());
        refunded.setAmountCents(2_000L);
        RewardTransaction retry = transaction("transaction-refunded-retry", "initiative-1");
        retry.setTransactionRevision(2L);
        retry.setStatus(SyncTrxStatus.REFUNDED.name());
        retry.setAmountCents(9_999L);

        StepVerifier.create(assignmentAdapter.assignInvoicedTransaction(
                                invoiced,
                                batch("refunded-retry-batch"),
                                77
                        )
                        .then(adapter.upsertRefundedAndDetach(refunded))
                        .then(adapter.upsertRefundedAndDetach(retry)))
                .assertNext(saved -> {
                    assertEquals(SyncTrxStatus.REFUNDED.name(), saved.getStatus());
                    assertEquals(2L, saved.getTransactionRevision());
                    assertEquals(2_000L, saved.getAmountCents());
                    assertNull(saved.getRewardBatchId());
                    assertNull(saved.getRewardBatchTrxStatus());
                    assertNull(saved.getRewardBatchInclusionDate());
                    assertEquals(0, saved.getSamplingKey());
                })
                .verifyComplete();
    }

    @Test
    void shouldIgnoreAStaleRefundedSnapshotAgainstANewerRevision() {
        RewardTransaction invoiced = invoicedTransaction("transaction-refunded-stale", "initiative-1", 1L);
        RewardTransaction newer = transaction("transaction-refunded-stale", "initiative-1");
        newer.setTransactionRevision(3L);
        newer.setStatus(SyncTrxStatus.INVOICED.name());
        newer.setAmountCents(2_000L);
        RewardTransaction staleRefunded = transaction("transaction-refunded-stale", "initiative-1");
        staleRefunded.setTransactionRevision(2L);
        staleRefunded.setStatus(SyncTrxStatus.REFUNDED.name());
        staleRefunded.setAmountCents(9_999L);

        StepVerifier.create(assignmentAdapter.assignInvoicedTransaction(
                                invoiced,
                                batch("refunded-stale-batch"),
                                77
                        )
                        .then(adapter.upsert(newer))
                        .then(adapter.upsertRefundedAndDetach(staleRefunded)))
                .assertNext(saved -> {
                    assertEquals(SyncTrxStatus.INVOICED.name(), saved.getStatus());
                    assertEquals(3L, saved.getTransactionRevision());
                    assertEquals(2_000L, saved.getAmountCents());
                    assertEquals("refunded-stale-batch", saved.getRewardBatchId());
                    assertEquals(RewardBatchTrxStatus.CONSULTABLE, saved.getRewardBatchTrxStatus());
                    assertEquals(77, saved.getSamplingKey());
                })
                .verifyComplete();
    }

    @Test
    void shouldRejectARefundedSnapshotThatChangesTheExistingTransactionInitiative() {
        String transactionId = "transaction-refunded-initiative";
        String batchId = "refunded-initiative-batch";
        RewardTransaction invoiced = invoicedTransaction(transactionId, "initiative-1", 1L);
        RewardTransaction conflicting = transaction(transactionId, "initiative-2");
        conflicting.setTransactionRevision(2L);
        conflicting.setStatus(SyncTrxStatus.REFUNDED.name());
        conflicting.setAmountCents(9_999L);
        conflicting.setRewards(Map.of(
                "initiative-2",
                Reward.builder().accruedRewardCents(9_000L).build()
        ));

        PersistedInvariant expected = assignedTransactionInvariant(batchId);

        StepVerifier.create(assignmentAdapter.assignInvoicedTransaction(
                                invoiced,
                                batch(batchId),
                                77
                        ).then(persistedInvariant(transactionId, batchId)))
                .expectNext(expected)
                .verifyComplete();

        StepVerifier.create(adapter.upsertRefundedAndDetach(conflicting))
                .expectErrorMatches(error -> error instanceof PermanentMessageException
                        && error.getMessage().contains("initiative-1"))
                .verify();

        StepVerifier.create(persistedInvariant(transactionId, batchId))
                .expectNext(expected)
                .verifyComplete();
    }

    @Test
    void shouldInsertAFirstSeenRefundedTransactionWithoutLocalBatchState() {
        RewardTransaction refunded = transaction("transaction-refunded-new", "initiative-1");
        refunded.setTransactionRevision(1L);
        refunded.setStatus(SyncTrxStatus.REFUNDED.name());
        refunded.setRewardBatchId("payload-batch");
        refunded.setRewardBatchTrxStatus(RewardBatchTrxStatus.SUSPENDED);
        refunded.setRewardBatchInclusionDate(LocalDateTime.of(2026, Month.JULY, 2, 10, 30));
        refunded.setRewardBatchLastMonthElaborated("2026-06");
        refunded.setSamplingKey(77);
        refunded.setChecksError(new ChecksError(
                true, false, false, false, false, false, false, false
        ));

        StepVerifier.create(adapter.upsertRefundedAndDetach(refunded))
                .assertNext(saved -> {
                    assertEquals(SyncTrxStatus.REFUNDED.name(), saved.getStatus());
                    assertNull(saved.getRewardBatchId());
                    assertNull(saved.getRewardBatchTrxStatus());
                    assertNull(saved.getRewardBatchInclusionDate());
                    assertNull(saved.getRewardBatchLastMonthElaborated());
                    assertNull(saved.getRewardBatchRejectionReason());
                    assertNull(saved.getChecksError());
                    assertEquals(0, saved.getSamplingKey());
                })
                .verifyComplete();
    }

    @Test
    void shouldRejectDetachOperationForANonRefundedTransaction() {
        RewardTransaction invoiced = invoicedTransaction(
                "transaction-invalid-detach",
                "initiative-1",
                1L
        );

        StepVerifier.create(adapter.upsertRefundedAndDetach(invoiced))
                .expectErrorMatches(error -> error instanceof IllegalArgumentException
                        && error.getMessage().contains("REFUNDED"))
                .verify();
    }

    @Test
    void shouldRejectAnUpsertThatChangesTheExistingTransactionInitiative() {
        String transactionId = "transaction-initiative";
        String batchId = "upsert-initiative-batch";
        RewardTransaction original = invoicedTransaction(transactionId, "initiative-1", 1L);
        RewardTransaction conflicting = transaction(transactionId, "initiative-2");
        conflicting.setTransactionRevision(2L);
        conflicting.setStatus("CANCELLED");
        conflicting.setAmountCents(9_999L);
        conflicting.setRewards(Map.of(
                "initiative-2",
                Reward.builder().accruedRewardCents(9_000L).build()
        ));

        PersistedInvariant expected = assignedTransactionInvariant(batchId);

        StepVerifier.create(assignmentAdapter.assignInvoicedTransaction(
                                original,
                                batch(batchId),
                                77
                        ).then(persistedInvariant(transactionId, batchId)))
                .expectNext(expected)
                .verifyComplete();

        StepVerifier.create(adapter.upsert(conflicting))
                .expectErrorMatches(error -> error instanceof PermanentMessageException
                        && error.getMessage().contains("initiative-1"))
                .verify();

        StepVerifier.create(persistedInvariant(transactionId, batchId))
                .expectNext(expected)
                .verifyComplete();
    }

    private static RewardBatch batch(String batchId) {
        RewardBatch batch = RewardBatchFactory.create(
                "initiative-1",
                "merchant",
                PosType.PHYSICAL,
                "2026-07",
                "Business"
        );
        batch.setId(batchId);
        return batch;
    }

    private static RewardTransaction invoicedTransaction(String id, String initiativeId, long revision) {
        RewardTransaction transaction = transaction(id, initiativeId);
        transaction.setStatus(SyncTrxStatus.INVOICED.name());
        transaction.setTransactionRevision(revision);
        return transaction;
    }

    private static RewardTransaction transactionWithAccruedReward(
            String id,
            String initiativeId,
            long accruedRewardCents
    ) {
        RewardTransaction transaction = transaction(id, initiativeId);
        transaction.setRewards(Map.of(
                initiativeId,
                Reward.builder().accruedRewardCents(accruedRewardCents).build()
        ));
        return transaction;
    }

    private static void assertPersistedNegativeAccruedReward(String transactionId) {
        StepVerifier.create(databaseClient()
                        .sql("""
                                SELECT accrued_reward_cents,
                                       rewards -> 'initiative-1' ->> 'accruedRewardCents'
                                           AS json_accrued_reward_cents
                                FROM reward_transactions
                                WHERE transaction_id = :transactionId
                                """)
                        .bind("transactionId", transactionId)
                        .map((row, metadata) -> new PersistedAccruedReward(
                                row.get("accrued_reward_cents", Long.class),
                                row.get("json_accrued_reward_cents", String.class)
                        ))
                        .one())
                .expectNext(new PersistedAccruedReward(-6000L, "-6000"))
                .verifyComplete();
    }

    private static Mono<TransactionState> persistedTransactionState(String transactionId) {
        return databaseClient()
                .sql("""
                        SELECT initiative_id,
                               status,
                               amount_cents,
                               accrued_reward_cents,
                               transaction_revision,
                               reward_batch_id,
                               reward_batch_trx_status,
                               sampling_key
                        FROM reward_transactions
                        WHERE transaction_id = :transactionId
                        """)
                .bind("transactionId", transactionId)
                .map((row, metadata) -> new TransactionState(
                        row.get("initiative_id", String.class),
                        row.get("status", String.class),
                        row.get("amount_cents", Long.class),
                        row.get("accrued_reward_cents", Long.class),
                        row.get("transaction_revision", Long.class),
                        row.get("reward_batch_id", String.class),
                        row.get("reward_batch_trx_status", String.class),
                        row.get("sampling_key", Integer.class)
                ))
                .one();
    }

    private static Mono<PersistedInvariant> persistedInvariant(String transactionId, String batchId) {
        return Mono.zip(persistedTransactionState(transactionId), batchCounters(batchId))
                .map(state -> new PersistedInvariant(state.getT1(), state.getT2()));
    }

    private static Mono<BatchCounters> batchCounters(String batchId) {
        return batchListAdapter.findBatch(batchId)
                .map(batch -> new BatchCounters(
                        batch.getNumberOfTransactions(),
                        batch.getInitialAmountCents(),
                        batch.getNumberOfTransactionsElaborated(),
                        batch.getNumberOfTransactionsSuspended(),
                        batch.getNumberOfTransactionsRejected(),
                        batch.getSuspendedAmountCents(),
                        batch.getApprovedAmountCents(),
                        batch.getCurrentAmountCents(),
                        batch.getExcludedAmountCents()
                ));
    }

    private static PersistedInvariant assignedTransactionInvariant(String batchId) {
        return new PersistedInvariant(
                new TransactionState(
                        "initiative-1",
                        SyncTrxStatus.INVOICED.name(),
                        1_000L,
                        750L,
                        1L,
                        batchId,
                        RewardBatchTrxStatus.CONSULTABLE.name(),
                        77
                ),
                new BatchCounters(1L, 750L, 0L, 0L, 0L, 0L, 0L, 750L, 0L)
        );
    }

    private static Mono<LifecycleSnapshots> lifecycleSnapshots(String batchId) {
        return databaseClient()
                .sql("""
                        SELECT initial_amount_cents_at_send, suspended_amount_cents_at_approving
                        FROM reward_batches
                        WHERE id = :batchId
                        """)
                .bind("batchId", batchId)
                .map((row, metadata) -> new LifecycleSnapshots(
                        row.get("initial_amount_cents_at_send", Long.class),
                        row.get("suspended_amount_cents_at_approving", Long.class)
                ))
                .one();
    }

    private static RewardTransaction transaction(String id, String initiativeId) {
        return RewardTransaction.builder()
                .id(id)
                .initiatives(List.of(initiativeId))
                .idTrxAcquirer("acquirer-transaction")
                .acquirerCode("acquirer-code")
                .trxDate(LocalDateTime.of(2026, Month.JULY, 1, 10, 30))
                .operationType("PAYMENT")
                .circuitType("VISA")
                .idTrxIssuer("issuer-transaction")
                .correlationId("correlation")
                .amountCents(1_000L)
                .amountCurrency("EUR")
                .acquirerId("acquirer")
                .merchantId("merchant")
                .pointOfSaleId("pos")
                .posType("PHYSICAL")
                .status("AUTHORIZED")
                .rejectionReasons(List.of("reason"))
                .initiativeRejectionReasons(Map.of(initiativeId, List.of("initiative-reason")))
                .rewards(Map.of(initiativeId, Reward.builder().accruedRewardCents(750L).build()))
                .userId("user")
                .additionalProperties(Map.of("property", "value"))
                .rewardBatchTrxStatus(RewardBatchTrxStatus.CONSULTABLE)
                .rewardBatchRejectionReason(List.of(new ReasonDTO(null, "batch-reason")))
                .pointOfSaleType(PosType.PHYSICAL)
                .samplingKey(123)
                .extendedAuthorization(true)
                .build();
    }

    private record PersistedAccruedReward(Long typedAccruedRewardCents, String jsonAccruedRewardCents) {
    }

    private record TransactionState(
            String initiativeId,
            String status,
            Long amountCents,
            Long accruedRewardCents,
            Long transactionRevision,
            String batchId,
            String batchTransactionStatus,
            Integer samplingKey
    ) {
    }

    private record PersistedInvariant(TransactionState transaction, BatchCounters batchCounters) {
    }

    private record BatchCounters(
            Long numberOfTransactions,
            Long initialAmountCents,
            Long numberOfTransactionsElaborated,
            Long numberOfTransactionsSuspended,
            Long numberOfTransactionsRejected,
            Long suspendedAmountCents,
            Long approvedAmountCents,
            Long currentAmountCents,
            Long excludedAmountCents
    ) {
    }

    private record LifecycleSnapshots(Long initialAmountCentsAtSend, Long suspendedAmountCentsAtApproving) {
    }
}
