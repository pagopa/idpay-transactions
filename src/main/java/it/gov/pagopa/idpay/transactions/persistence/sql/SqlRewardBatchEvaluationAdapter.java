package it.gov.pagopa.idpay.transactions.persistence.sql;

import static it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.RewardBatches.REWARD_BATCHES;
import static it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.RewardTransactions.REWARD_TRANSACTIONS;
import static it.gov.pagopa.idpay.transactions.utils.RewardBatchControlThreshold.requiredTransactions;
import static org.jooq.impl.DSL.currentLocalDateTime;

import io.r2dbc.spi.ConnectionFactory;
import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.dto.ReasonDTO;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchTrxStatus;
import it.gov.pagopa.idpay.transactions.enums.SyncTrxStatus;
import it.gov.pagopa.idpay.transactions.model.ChecksError;
import it.gov.pagopa.idpay.transactions.model.RewardBatch;
import it.gov.pagopa.idpay.transactions.model.RewardTransaction;
import it.gov.pagopa.idpay.transactions.model.TransactionNotes;
import it.gov.pagopa.idpay.transactions.persistence.port.RewardBatchTransactionDecisionPort;
import it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.RewardTransactions;
import it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.records.RewardBatchesRecord;
import it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.records.RewardTransactionsRecord;
import it.gov.pagopa.idpay.transactions.utils.ExceptionConstants;
import java.util.ArrayList;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.jooq.Condition;
import org.jooq.DSLContext;
import org.jooq.JSONB;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.springframework.r2dbc.connection.ConnectionFactoryUtils;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

/**
 * SQL mutation adapter for the evaluation phase. Batch counters stay derived
 * from transaction rows, so this adapter only changes lifecycle and row state.
 */
@RequiredArgsConstructor
@Component
public class SqlRewardBatchEvaluationAdapter implements RewardBatchTransactionDecisionPort {

    private final TransactionalOperator transactionalOperator;
    private final ConnectionFactory connectionFactory;
    private final RewardBatchSqlMapper batchMapper;
    private final RewardTransactionSqlMapper transactionMapper;

    @Override
    public Mono<RewardBatch> prepareEvaluation(
            String rewardBatchId,
            String initiativeId,
            int controlThresholdPercentage
    ) {
        return transactionalOperator.transactional(ConnectionFactoryUtils.getConnection(connectionFactory)
                .flatMap(connection -> prepareEvaluationWithinTransaction(
                        DSL.using(connection, SQLDialect.POSTGRES),
                        rewardBatchId,
                        initiativeId,
                        controlThresholdPercentage
                )));
    }

    @Override
    public Mono<RewardTransaction> updateStatusAndReturnOld(
            String initiativeId,
            String rewardBatchId,
            String transactionId,
            RewardBatchTrxStatus newStatus,
            TransactionNotes notes,
            String batchMonth,
            ChecksError checksError
    ) {
        DecisionMutation mutation = new DecisionMutation(
                initiativeId,
                rewardBatchId,
                transactionId,
                newStatus,
                notes.internal(),
                notes.official(),
                batchMonth,
                checksError
        );
        return transactionalOperator.transactional(ConnectionFactoryUtils.getConnection(connectionFactory)
                .flatMap(connection -> updateStatusWithinTransaction(
                        DSL.using(connection, SQLDialect.POSTGRES),
                        mutation
                )));
    }

    private Mono<RewardBatch> prepareEvaluationWithinTransaction(
            DSLContext transactionDslContext,
            String rewardBatchId,
            String initiativeId,
            int controlThresholdPercentage
    ) {
        return lockBatch(
                        transactionDslContext,
                        rewardBatchId,
                        initiativeId,
                        RewardBatchStatus.SENT
                )
                .flatMap(lockedBatch -> countBatchTransactions(
                                transactionDslContext,
                                rewardBatchId,
                                initiativeId
                        )
                        .flatMap(total -> markSampleTransactionsForCheck(
                                        transactionDslContext,
                                        rewardBatchId,
                                        initiativeId,
                                        numberOfTransactionsToCheck(total, controlThresholdPercentage)
                                )
                                .then(moveBatchToEvaluating(
                                        transactionDslContext,
                                        rewardBatchId,
                                        initiativeId
                                ))));
    }

    private Mono<RewardTransaction> updateStatusWithinTransaction(
            DSLContext transactionDslContext,
            DecisionMutation mutation
    ) {
        return lockBatch(
                        transactionDslContext,
                        mutation.rewardBatchId(),
                        mutation.initiativeId(),
                        RewardBatchStatus.EVALUATING
                )
                .flatMap(ignored -> lockTransaction(
                        transactionDslContext,
                        mutation.initiativeId(),
                        mutation.rewardBatchId(),
                        mutation.transactionId()
                ))
                .flatMap(current -> updateTransactionConditionally(
                        transactionDslContext,
                        mutation,
                        current
                ));
    }

    private Mono<RewardBatchesRecord> lockBatch(
            DSLContext transactionDslContext,
            String rewardBatchId,
            String initiativeId,
            RewardBatchStatus status
    ) {
        return Mono.from(transactionDslContext.selectFrom(REWARD_BATCHES)
                .where(REWARD_BATCHES.ID.eq(rewardBatchId)
                        .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId))
                        .and(REWARD_BATCHES.STATUS.eq(status.name())))
                .forUpdate());
    }

    private Mono<Long> countBatchTransactions(
            DSLContext transactionDslContext,
            String rewardBatchId,
            String initiativeId
    ) {
        return Mono.from(transactionDslContext.selectCount()
                        .from(REWARD_TRANSACTIONS)
                        .where(batchMembershipCondition(rewardBatchId, initiativeId)))
                .map(result -> result.value1().longValue());
    }

    private Mono<Void> markSampleTransactionsForCheck(
            DSLContext transactionDslContext,
            String rewardBatchId,
            String initiativeId,
            int sampleSize
    ) {
        if (sampleSize == 0) {
            return Mono.empty();
        }

        RewardTransactions sampledTransactions = REWARD_TRANSACTIONS.as("sampled_transactions");
        return Mono.from(transactionDslContext.update(REWARD_TRANSACTIONS)
                        .set(REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS,
                                RewardBatchTrxStatus.TO_CHECK.name())
                        .where(REWARD_TRANSACTIONS.TRANSACTION_ID.in(
                                transactionDslContext.select(sampledTransactions.TRANSACTION_ID)
                                        .from(sampledTransactions)
                                        .where(sampledTransactions.REWARD_BATCH_ID.eq(rewardBatchId)
                                                .and(sampledTransactions.INITIATIVE_ID.eq(initiativeId))
                                                .and(sampledTransactions.STATUS
                                                        .isDistinctFrom(SyncTrxStatus.REVOKED.name()))
                                                .and(sampledTransactions.REWARD_BATCH_TRX_STATUS.isNull()
                                                        .or(sampledTransactions.REWARD_BATCH_TRX_STATUS.notIn(
                                                                RewardBatchTrxStatus.SUSPENDED.name(),
                                                                RewardBatchTrxStatus.REVOKED.name()
                                                        ))))
                                        .orderBy(
                                                sampledTransactions.SAMPLING_KEY.asc(),
                                                sampledTransactions.TRANSACTION_ID.asc()
                                        )
                                        .limit(sampleSize)
                        )))
                .then();
    }

    private Mono<RewardBatch> moveBatchToEvaluating(
            DSLContext transactionDslContext,
            String rewardBatchId,
            String initiativeId
    ) {
        return Mono.from(transactionDslContext.update(REWARD_BATCHES)
                        .set(REWARD_BATCHES.STATUS, RewardBatchStatus.EVALUATING.name())
                        .set(REWARD_BATCHES.UPDATE_DATE, currentLocalDateTime())
                        .where(REWARD_BATCHES.ID.eq(rewardBatchId)
                                .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId))
                                .and(REWARD_BATCHES.STATUS.eq(RewardBatchStatus.SENT.name())))
                        .returning())
                .map(batchMapper::fromRecord)
                .switchIfEmpty(Mono.error(new IllegalStateException(
                        "Locked reward batch %s could not move to evaluation".formatted(rewardBatchId)
                )));
    }

    private Mono<RewardTransactionsRecord> lockTransaction(
            DSLContext transactionDslContext,
            String initiativeId,
            String rewardBatchId,
            String transactionId
    ) {
        return Mono.from(transactionDslContext.selectFrom(REWARD_TRANSACTIONS)
                .where(REWARD_TRANSACTIONS.TRANSACTION_ID.eq(transactionId)
                        .and(REWARD_TRANSACTIONS.REWARD_BATCH_ID.eq(rewardBatchId))
                        .and(REWARD_TRANSACTIONS.INITIATIVE_ID.eq(initiativeId)))
                .forUpdate());
    }

    private Mono<RewardTransaction> updateTransactionConditionally(
            DSLContext transactionDslContext,
            DecisionMutation mutation,
            RewardTransactionsRecord current
    ) {
        RewardTransaction oldTransaction = transactionMapper.fromRecord(current);
        if (oldTransaction.getRewardBatchTrxStatus() == RewardBatchTrxStatus.REVOKED
                || SyncTrxStatus.REVOKED.name().equals(oldTransaction.getStatus())) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    ExceptionConstants.ExceptionCode.TRANSACTION_STATUS_NOT_ALLOWED,
                    ExceptionConstants.ExceptionMessage.TRANSACTION_STATUS_REVOKED_NOT_ALLOWED
            ));
        }

        boolean statusChanged = oldTransaction.getRewardBatchTrxStatus() != mutation.newStatus();
        boolean exclusionOrReport = mutation.newStatus() == RewardBatchTrxStatus.REJECTED
                || mutation.newStatus() == RewardBatchTrxStatus.SUSPENDED;
        if (exclusionOrReport && mutation.internalNote() == null) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    ExceptionConstants.ExceptionCode.REASON_FIELD_IS_MANDATORY,
                    ExceptionConstants.ExceptionMessage.REASON_FIELD_IS_MANDATORY
            ));
        }
        if (exclusionOrReport && statusChanged && mutation.officialNote() == null) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    ExceptionConstants.ExceptionCode.OFFICIAL_NOTE_FIELD_IS_MANDATORY,
                    ExceptionConstants.ExceptionMessage.OFFICIAL_NOTE_FIELD_IS_MANDATORY
            ));
        }
        if (exclusionOrReport && !statusChanged && mutation.checksError() == null) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    ExceptionConstants.ExceptionCode.INVALID_CHECKS_ERROR,
                    "Checks error is mandatory when updating transaction controls"
            ));
        }

        JSONB internalNotes = transactionMapper.toJsonb(appendedNotes(
                oldTransaction.getRewardBatchRejectionReason(), mutation.internalNote()));
        JSONB officialNotes = transactionMapper.toJsonb(appendedNotes(
                oldTransaction.getRewardBatchOfficialNotes(), mutation.officialNote()));
        JSONB checksErrorJson = transactionMapper.toJsonb(mutation.checksError());

        return Mono.from(transactionDslContext.update(REWARD_TRANSACTIONS)
                        .set(REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS, mutation.newStatus().name())
                        .set(REWARD_TRANSACTIONS.REWARD_BATCH_LAST_MONTH_ELABORATED, mutation.batchMonth())
                        .set(REWARD_TRANSACTIONS.REWARD_BATCH_REJECTION_REASONS, internalNotes)
                        .set(REWARD_TRANSACTIONS.REWARD_BATCH_OFFICIAL_NOTES, officialNotes)
                        .set(REWARD_TRANSACTIONS.CHECKS_ERROR, checksErrorJson)
                        .where(REWARD_TRANSACTIONS.TRANSACTION_ID.eq(current.getTransactionId())
                                .and(REWARD_TRANSACTIONS.REWARD_BATCH_ID.eq(mutation.rewardBatchId()))
                                .and(REWARD_TRANSACTIONS.INITIATIVE_ID.eq(mutation.initiativeId()))
                                .and(currentStatusCondition(current.getRewardBatchTrxStatus())))
                        .returning())
                .map(ignored -> oldTransaction);
    }

    private static Condition batchMembershipCondition(String rewardBatchId, String initiativeId) {
        return REWARD_TRANSACTIONS.REWARD_BATCH_ID.eq(rewardBatchId)
                .and(REWARD_TRANSACTIONS.INITIATIVE_ID.eq(initiativeId));
    }

    private static Condition currentStatusCondition(String currentStatus) {
        return currentStatus == null
                ? REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS.isNull()
                : REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS.eq(currentStatus);
    }

    private static List<ReasonDTO> appendedNotes(List<ReasonDTO> currentNotes, ReasonDTO note) {
        List<ReasonDTO> history = new ArrayList<>();
        if (currentNotes != null) {
            history.addAll(currentNotes);
        }
        if (note != null) {
            history.add(note);
        }
        return history.isEmpty() ? null : history;
    }

    private static int numberOfTransactionsToCheck(long total, int controlThresholdPercentage) {
        return Math.toIntExact(requiredTransactions(total, controlThresholdPercentage));
    }

    private record DecisionMutation(
            String initiativeId,
            String rewardBatchId,
            String transactionId,
            RewardBatchTrxStatus newStatus,
            ReasonDTO internalNote,
            ReasonDTO officialNote,
            String batchMonth,
            ChecksError checksError
    ) {
    }
}
