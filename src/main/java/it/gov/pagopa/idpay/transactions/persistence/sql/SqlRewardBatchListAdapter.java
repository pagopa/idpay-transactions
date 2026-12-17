package it.gov.pagopa.idpay.transactions.persistence.sql;

import it.gov.pagopa.idpay.transactions.dto.RewardBatchMonthDTO;
import it.gov.pagopa.idpay.transactions.enums.PosType;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchTrxStatus;
import it.gov.pagopa.idpay.transactions.model.RewardBatch;
import it.gov.pagopa.idpay.transactions.persistence.port.RewardBatchListPort;
import lombok.RequiredArgsConstructor;
import org.jooq.Condition;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.Record;
import org.jooq.SelectHavingStep;
import org.jooq.SortField;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.RewardBatches.REWARD_BATCHES;
import static it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.RewardTransactions.REWARD_TRANSACTIONS;
import static org.jooq.impl.DSL.coalesce;
import static org.jooq.impl.DSL.case_;
import static org.jooq.impl.DSL.count;
import static org.jooq.impl.DSL.falseCondition;
import static org.jooq.impl.DSL.sum;
import static org.jooq.impl.DSL.trueCondition;
import static org.jooq.impl.DSL.val;

/**
 * SQL read model for batch queues. Every returned batch includes counters derived
 * from its currently assigned transaction rows.
 */
@RequiredArgsConstructor
@Component
public class SqlRewardBatchListAdapter implements RewardBatchListPort {

    private static final Field<Long> NUMBER_OF_TRANSACTIONS = count(REWARD_TRANSACTIONS.TRANSACTION_ID)
            .cast(Long.class)
            .as("number_of_transactions");
    private static final Field<Long> LIVE_AMOUNT_CENTS = coalesce(
            sum(REWARD_TRANSACTIONS.ACCRUED_REWARD_CENTS), val(0L)
    ).cast(Long.class);
    private static final Field<Long> EFFECTIVE_INITIAL_AMOUNT_CENTS = case_(REWARD_BATCHES.STATUS)
            .when(RewardBatchStatus.CREATED.name(), LIVE_AMOUNT_CENTS)
            .otherwise(REWARD_BATCHES.INITIAL_AMOUNT_CENTS_AT_SEND)
            .cast(Long.class);
    private static final Field<Long> INITIAL_AMOUNT_CENTS = EFFECTIVE_INITIAL_AMOUNT_CENTS
            .as("initial_amount_cents");
    private static final Field<Long> NUMBER_OF_TRANSACTIONS_ELABORATED = count()
            .filterWhere(REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS.in(
                    RewardBatchTrxStatus.SUSPENDED.name(),
                    RewardBatchTrxStatus.APPROVED.name(),
                    RewardBatchTrxStatus.REJECTED.name(),
                    RewardBatchTrxStatus.REVOKED.name()
            ))
            .cast(Long.class)
            .as("number_of_transactions_elaborated");
    private static final Field<Long> NUMBER_OF_TRANSACTIONS_SUSPENDED = count()
            .filterWhere(REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS.eq(RewardBatchTrxStatus.SUSPENDED.name()))
            .cast(Long.class)
            .as("number_of_transactions_suspended");
    private static final Field<Long> NUMBER_OF_TRANSACTIONS_REJECTED = count()
            .filterWhere(REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS.eq(RewardBatchTrxStatus.REJECTED.name()))
            .cast(Long.class)
            .as("number_of_transactions_rejected");
    private static final Field<Long> LIVE_SUSPENDED_AMOUNT_CENTS = coalesce(
            sum(REWARD_TRANSACTIONS.ACCRUED_REWARD_CENTS)
                    .filterWhere(REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS.eq(RewardBatchTrxStatus.SUSPENDED.name())),
            val(0L)
    ).cast(Long.class);
    private static final Field<Long> EFFECTIVE_SUSPENDED_AMOUNT_CENTS = case_(REWARD_BATCHES.STATUS)
            .when(RewardBatchStatus.CREATED.name(), LIVE_SUSPENDED_AMOUNT_CENTS)
            .when(RewardBatchStatus.SENT.name(), LIVE_SUSPENDED_AMOUNT_CENTS)
            .when(RewardBatchStatus.EVALUATING.name(), LIVE_SUSPENDED_AMOUNT_CENTS)
            .otherwise(REWARD_BATCHES.SUSPENDED_AMOUNT_CENTS_AT_APPROVING)
            .cast(Long.class);
    private static final Field<Long> SUSPENDED_AMOUNT_CENTS = EFFECTIVE_SUSPENDED_AMOUNT_CENTS
            .as("suspended_amount_cents");
    private static final Field<Long> LIVE_APPROVED_AMOUNT_CENTS = coalesce(
            sum(REWARD_TRANSACTIONS.ACCRUED_REWARD_CENTS)
                    .filterWhere(REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS.in(
                            RewardBatchTrxStatus.TO_CHECK.name(),
                            RewardBatchTrxStatus.CONSULTABLE.name(),
                            RewardBatchTrxStatus.APPROVED.name()
                    )),
            val(0L)
    ).cast(Long.class);
    private static final Field<Long> EFFECTIVE_APPROVED_AMOUNT_CENTS = case_(REWARD_BATCHES.STATUS)
            .when(RewardBatchStatus.CREATED.name(), val(0L))
            .when(RewardBatchStatus.SENT.name(), val(0L))
            .otherwise(LIVE_APPROVED_AMOUNT_CENTS)
            .cast(Long.class);
    private static final Field<Long> APPROVED_AMOUNT_CENTS = EFFECTIVE_APPROVED_AMOUNT_CENTS
            .as("approved_amount_cents");
    private static final Field<Long> CURRENT_AMOUNT_CENTS = LIVE_AMOUNT_CENTS
            .as("current_amount_cents");
    private static final Field<Long> LIVE_EXCLUDED_AMOUNT_CENTS = coalesce(
            sum(REWARD_TRANSACTIONS.ACCRUED_REWARD_CENTS)
                    .filterWhere(REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS.eq(RewardBatchTrxStatus.REJECTED.name())),
            val(0L)
    ).cast(Long.class);
    private static final Field<Long> EXCLUDED_AMOUNT_CENTS = LIVE_EXCLUDED_AMOUNT_CENTS
            .as("excluded_amount_cents");
    private static final RewardBatchSqlMapper.BatchAggregateProjection BATCH_AGGREGATE_PROJECTION =
                    new RewardBatchSqlMapper.BatchAggregateProjection(
                            NUMBER_OF_TRANSACTIONS,
                            INITIAL_AMOUNT_CENTS,
                            NUMBER_OF_TRANSACTIONS_ELABORATED,
                            NUMBER_OF_TRANSACTIONS_SUSPENDED,
                            NUMBER_OF_TRANSACTIONS_REJECTED,
                            SUSPENDED_AMOUNT_CENTS,
                            APPROVED_AMOUNT_CENTS,
                            CURRENT_AMOUNT_CENTS,
                            EXCLUDED_AMOUNT_CENTS
                    );
    private static final Map<String, Field<?>> SORTABLE_FIELDS = Map.ofEntries(
                    Map.entry("id", REWARD_BATCHES.ID),
                    Map.entry("merchantId", REWARD_BATCHES.MERCHANT_ID),
                    Map.entry("initiativeId", REWARD_BATCHES.INITIATIVE_ID),
                    Map.entry("businessName", REWARD_BATCHES.BUSINESS_NAME),
                    Map.entry("month", REWARD_BATCHES.MONTH),
                    Map.entry("posType", REWARD_BATCHES.POS_TYPE),
                    Map.entry("status", REWARD_BATCHES.STATUS),
                    Map.entry("partial", REWARD_BATCHES.PARTIAL),
                    Map.entry("name", REWARD_BATCHES.NAME),
                    Map.entry("startDate", REWARD_BATCHES.START_DATE),
                    Map.entry("endDate", REWARD_BATCHES.END_DATE),
                    Map.entry("assigneeLevel", REWARD_BATCHES.ASSIGNEE_LEVEL),
                    Map.entry("creationDate", REWARD_BATCHES.CREATION_DATE),
                    Map.entry("updateDate", REWARD_BATCHES.UPDATE_DATE),
                    Map.entry("merchantSendDate", REWARD_BATCHES.MERCHANT_SEND_DATE),
                    Map.entry("approvalDate", REWARD_BATCHES.APPROVAL_DATE),
                    Map.entry("deliveryDateRequest", REWARD_BATCHES.DELIVERY_DATE_REQUEST),
                    Map.entry("refundOutcomeTimestamp", REWARD_BATCHES.REFUND_OUTCOME_TIMESTAMP),
                    Map.entry("reportId", REWARD_BATCHES.REPORT_ID),
                    Map.entry("refundValutaDate", REWARD_BATCHES.REFUND_VALUTA_DATE),
                    Map.entry("refundErrorMessage", REWARD_BATCHES.REFUND_ERROR_MESSAGE),
                    Map.entry("numberOfTransactions", NUMBER_OF_TRANSACTIONS),
                    Map.entry("numberOfTransactionsElaborated", NUMBER_OF_TRANSACTIONS_ELABORATED),
                    Map.entry("numberOfTransactionsSuspended", NUMBER_OF_TRANSACTIONS_SUSPENDED),
                    Map.entry("numberOfTransactionsRejected", NUMBER_OF_TRANSACTIONS_REJECTED),
                    Map.entry("initialAmountCents", EFFECTIVE_INITIAL_AMOUNT_CENTS),
                    Map.entry("suspendedAmountCents", EFFECTIVE_SUSPENDED_AMOUNT_CENTS),
                    Map.entry("approvedAmountCents", EFFECTIVE_APPROVED_AMOUNT_CENTS),
                    Map.entry("currentAmountCents", LIVE_AMOUNT_CENTS),
                    Map.entry("excludedAmountCents", LIVE_EXCLUDED_AMOUNT_CENTS)
    );

    private final DSLContext dslContext;
    private final RewardBatchSqlMapper mapper;

    @Override
    public Flux<RewardBatch> findRewardBatches(
            String merchantId,
            String initiativeId,
            String status,
            String assigneeLevel,
            String month,
            boolean isOperator,
            Pageable pageable
    ) {
        Pageable effectivePageable = effectivePageable(pageable);
        return Flux.from(projectedBatches(combinedCondition(
                        merchantId, initiativeId, status, assigneeLevel, month, isOperator
                ))
                .orderBy(sortFields(effectivePageable.getSort()))
                .limit(effectivePageable.getPageSize())
                .offset(effectivePageable.getOffset()))
                .map(this::toBatch);
    }

    @Override
    public Mono<Long> countRewardBatches(
            String merchantId,
            String initiativeId,
            String status,
            String assigneeLevel,
            String month,
            boolean isOperator
    ) {
        return Mono.from(dslContext.select(count())
                        .from(REWARD_BATCHES)
                        .where(combinedCondition(
                                merchantId, initiativeId, status, assigneeLevel, month, isOperator
                        )))
                .map(result -> result.value1().longValue());
    }

    @Override
    public Flux<RewardBatch> findBatchesBeforeMonth(
            String merchantId,
            String initiativeId,
            PosType posType,
            String month
    ) {
        return Flux.from(projectedBatches(REWARD_BATCHES.MERCHANT_ID.eq(merchantId)
                        .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId))
                        .and(REWARD_BATCHES.POS_TYPE.eq(posType.name()))
                        .and(REWARD_BATCHES.MONTH.lt(month)))
                .orderBy(REWARD_BATCHES.MONTH.asc()))
                .map(this::toBatch);
    }

    @Override
    public Flux<RewardBatchMonthDTO> findAvailableMonths(String initiativeId) {
        return Flux.from(dslContext.selectDistinct(REWARD_BATCHES.MONTH, REWARD_BATCHES.NAME)
                        .from(REWARD_BATCHES)
                        .where(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId))
                        .and(REWARD_BATCHES.STATUS.ne(RewardBatchStatus.CREATED.name()))
                        .orderBy(REWARD_BATCHES.MONTH.asc()))
                .map(r -> RewardBatchMonthDTO.builder()
                        .value(r.value1())
                        .label(r.value2())
                        .build());
    }

    public Mono<RewardBatch> findBatch(String rewardBatchId) {
        return Mono.from(projectedBatches(REWARD_BATCHES.ID.eq(rewardBatchId)))
                .map(this::toBatch);
    }

    public Mono<RewardBatch> findBatch(String rewardBatchId, String initiativeId) {
        return Mono.from(projectedBatches(REWARD_BATCHES.ID.eq(rewardBatchId)
                        .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId))))
                .map(this::toBatch);
    }

    public Mono<RewardBatch> findBatchWithStatus(
            String rewardBatchId,
            String initiativeId,
            RewardBatchStatus status
    ) {
        return Mono.from(projectedBatches(REWARD_BATCHES.ID.eq(rewardBatchId)
                        .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId))
                        .and(REWARD_BATCHES.STATUS.eq(status.name()))))
                .map(this::toBatch);
    }

    public Flux<RewardBatch> findBatchesWithStatus(
            RewardBatchStatus status,
            String initiativeId,
            Pageable pageable
    ) {
        Pageable effectivePageable = effectivePageable(pageable);
        return Flux.from(projectedBatches(REWARD_BATCHES.STATUS.eq(status.name())
                        .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId)))
                .orderBy(sortFields(effectivePageable.getSort()))
                .limit(effectivePageable.getPageSize())
                .offset(effectivePageable.getOffset()))
                .map(this::toBatch);
    }

    public Flux<RewardBatch> findBatchesWithStatus(RewardBatchStatus status, String initiativeId) {
        return Flux.from(projectedBatches(REWARD_BATCHES.STATUS.eq(status.name())
                        .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId)))
                .orderBy(REWARD_BATCHES.MONTH.asc()))
                .map(this::toBatch);
    }

    public Flux<RewardBatch> findBatchesToProcessAfter(
            RewardBatchStatus status, String initiativeId, String afterId, int limit) {
        Condition condition = REWARD_BATCHES.STATUS.eq(status.name())
                .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId));
        if (afterId != null) {
            condition = condition.and(REWARD_BATCHES.ID.gt(afterId));
        }
        return Flux.from(projectedBatches(condition)
                        .having(status == RewardBatchStatus.APPROVED
                                        ? EFFECTIVE_APPROVED_AMOUNT_CENTS.gt(0L)
                                : org.jooq.impl.DSL.noCondition())
                        .orderBy(REWARD_BATCHES.ID.asc())
                        .limit(limit))
                .map(this::toBatch);
    }

    public Flux<RewardBatch> findDeliverableBatches(String initiativeId, Pageable pageable) {
        Pageable effectivePageable = effectivePageable(pageable);
        return Flux.from(projectedBatches(REWARD_BATCHES.STATUS.eq(RewardBatchStatus.APPROVED.name())
                        .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId)))
                .having(EFFECTIVE_APPROVED_AMOUNT_CENTS.gt(0L))
                .orderBy(sortFields(effectivePageable.getSort()))
                .limit(effectivePageable.getPageSize())
                .offset(effectivePageable.getOffset()))
                .map(this::toBatch);
    }

    public Flux<RewardBatch> findOutcomeBatches(String initiativeId, Pageable pageable) {
        return findBatchesWithStatus(RewardBatchStatus.PENDING_REFUND, initiativeId, pageable);
    }

    public Mono<RewardBatch> findMerchantBatch(
            String merchantId,
            String initiativeId,
            String rewardBatchId
    ) {
        return Mono.from(projectedBatches(REWARD_BATCHES.MERCHANT_ID.eq(merchantId)
                        .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId))
                        .and(REWARD_BATCHES.ID.eq(rewardBatchId))))
                .map(this::toBatch);
    }

    public Flux<RewardBatch> findMerchantBatches(
            String merchantId,
            String initiativeId,
            PosType posType
    ) {
        return Flux.from(projectedBatches(REWARD_BATCHES.MERCHANT_ID.eq(merchantId)
                        .and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId))
                        .and(REWARD_BATCHES.POS_TYPE.eq(posType.name())))
                .orderBy(REWARD_BATCHES.MONTH.asc()))
                .map(this::toBatch);
    }

    private SelectHavingStep<Record> projectedBatches(Condition condition) {
        return dslContext.select(REWARD_BATCHES.fields())
                .select(
                        NUMBER_OF_TRANSACTIONS,
                        INITIAL_AMOUNT_CENTS,
                        NUMBER_OF_TRANSACTIONS_ELABORATED,
                        NUMBER_OF_TRANSACTIONS_SUSPENDED,
                        NUMBER_OF_TRANSACTIONS_REJECTED,
                        SUSPENDED_AMOUNT_CENTS,
                        APPROVED_AMOUNT_CENTS,
                        CURRENT_AMOUNT_CENTS,
                        EXCLUDED_AMOUNT_CENTS
                )
                .from(REWARD_BATCHES)
                .leftJoin(REWARD_TRANSACTIONS)
                .on(REWARD_TRANSACTIONS.REWARD_BATCH_ID.eq(REWARD_BATCHES.ID)
                        .and(REWARD_TRANSACTIONS.INITIATIVE_ID.eq(REWARD_BATCHES.INITIATIVE_ID)))
                .where(condition)
                .groupBy(REWARD_BATCHES.fields());
    }

    private RewardBatch toBatch(Record result) {
        return mapper.fromAggregateRecord(result, BATCH_AGGREGATE_PROJECTION);
    }

    private static Condition combinedCondition(
            String merchantId,
            String initiativeId,
            String status,
            String assigneeLevel,
            String month,
            boolean isOperator
    ) {
        Condition condition = trueCondition();
        if (notBlank(merchantId)) {
            condition = condition.and(REWARD_BATCHES.MERCHANT_ID.eq(merchantId));
        }
        if (notBlank(initiativeId)) {
            condition = condition.and(REWARD_BATCHES.INITIATIVE_ID.eq(initiativeId));
        }
        if (notBlank(month)) {
            condition = condition.and(REWARD_BATCHES.MONTH.eq(month));
        }

        RewardBatchAssignee assignee = parseAssignee(assigneeLevel);
        if (assignee != null) {
            condition = condition.and(REWARD_BATCHES.ASSIGNEE_LEVEL.eq(assignee.name()));
        }

        return statusCondition(condition, status, assignee, isOperator);
    }

    private static Condition statusCondition(
            Condition condition,
            String requestedStatus,
            RewardBatchAssignee assignee,
            boolean isOperator
    ) {
        EnumSet<RewardBatchStatus> allowedStatuses = EnumSet.of(
                RewardBatchStatus.SENT,
                RewardBatchStatus.EVALUATING,
                RewardBatchStatus.APPROVING,
                RewardBatchStatus.APPROVED,
                RewardBatchStatus.TO_APPROVE,
                RewardBatchStatus.TO_WORK,
                RewardBatchStatus.PENDING_REFUND,
                RewardBatchStatus.REFUNDED,
                RewardBatchStatus.NOT_REFUNDED
        );
        if (!isOperator) {
            allowedStatuses.add(RewardBatchStatus.CREATED);
        }

        if (!notBlank(requestedStatus)) {
            return condition.and(REWARD_BATCHES.STATUS.in(allowedStatuses.stream()
                    .filter(status -> status != RewardBatchStatus.TO_APPROVE && status != RewardBatchStatus.TO_WORK)
                    .map(Enum::name)
                    .toList()));
        }

        RewardBatchStatus status = RewardBatchStatus.valueOf(requestedStatus);
        if (!allowedStatuses.contains(status)
                || (status == RewardBatchStatus.TO_APPROVE
                && assignee != null && assignee != RewardBatchAssignee.L3)
                || (status == RewardBatchStatus.TO_WORK && assignee == RewardBatchAssignee.L3)) {
            return condition.and(falseCondition());
        }

        return switch (status) {
            case TO_APPROVE -> condition.and(REWARD_BATCHES.STATUS.eq(RewardBatchStatus.EVALUATING.name()))
                    .and(assignee == null
                            ? REWARD_BATCHES.ASSIGNEE_LEVEL.eq(RewardBatchAssignee.L3.name())
                            : trueCondition());
            case TO_WORK -> condition.and(REWARD_BATCHES.STATUS.eq(RewardBatchStatus.EVALUATING.name()))
                    .and(assignee == null
                            ? REWARD_BATCHES.ASSIGNEE_LEVEL.in(
                                    RewardBatchAssignee.L1.name(), RewardBatchAssignee.L2.name()
                            )
                            : trueCondition());
            default -> condition.and(REWARD_BATCHES.STATUS.eq(status.name()));
        };
    }

    private static Pageable effectivePageable(Pageable pageable) {
        if (pageable == null || pageable.getSort().isUnsorted()) {
            return PageRequest.of(0, 10, Sort.by("month").ascending());
        }
        return pageable;
    }

    private static List<? extends SortField<?>> sortFields(Sort sort) {
        return sort.stream()
                .map(order -> sortableField(order.getProperty(), order.getDirection()))
                .toList();
    }

    private static SortField<?> sortableField(String property, Sort.Direction direction) {
        Field<?> field = SORTABLE_FIELDS.getOrDefault(property, REWARD_BATCHES.MONTH);
        return direction.isAscending() ? field.asc() : field.desc();
    }

    static Set<String> supportedSortProperties() {
        return SORTABLE_FIELDS.keySet();
    }

    private static RewardBatchAssignee parseAssignee(String assigneeLevel) {
        try {
            return notBlank(assigneeLevel) ? RewardBatchAssignee.valueOf(assigneeLevel) : null;
        } catch (IllegalArgumentException _) {
            return null;
        }
    }

    private static boolean notBlank(String value) {
        return value != null && !value.isBlank();
    }
}