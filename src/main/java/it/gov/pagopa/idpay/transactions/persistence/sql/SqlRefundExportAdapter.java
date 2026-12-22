package it.gov.pagopa.idpay.transactions.persistence.sql;

import static it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.RefundExports.REFUND_EXPORTS;
import static it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.RewardBatches.REWARD_BATCHES;
import static it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.RewardTransactions.REWARD_TRANSACTIONS;
import static org.jooq.impl.DSL.coalesce;
import static org.jooq.impl.DSL.count;
import static org.jooq.impl.DSL.currentLocalDateTime;
import static org.jooq.impl.DSL.field;
import static org.jooq.impl.DSL.sum;
import static org.jooq.impl.DSL.val;

import io.r2dbc.spi.ConnectionFactory;
import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchTrxStatus;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.Record1;
import org.jooq.Record2;
import org.jooq.SQLDialect;
import org.jooq.SortField;
import org.jooq.impl.DSL;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.r2dbc.connection.ConnectionFactoryUtils;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

@Component
@RequiredArgsConstructor
public class SqlRefundExportAdapter implements RefundExportPersistencePort {

    private static final String BATCHES_NOT_APPROVED_MESSAGE = "One or more reward batches are not in APPROVED state";

    private static final Map<String, Field<?>> SORTABLE_FIELDS = Map.ofEntries(
            Map.entry("id", REFUND_EXPORTS.ID),
            Map.entry("status", REFUND_EXPORTS.STATUS),
            Map.entry("fileName", REFUND_EXPORTS.FILE_NAME),
            Map.entry("creationDate", REFUND_EXPORTS.CREATION_DATE),
            Map.entry("firstDownloadDate", REFUND_EXPORTS.FIRST_DOWNLOAD_DATE),
            Map.entry("numberOfBatches", REFUND_EXPORTS.NUMBER_OF_BATCHES),
            Map.entry("refundAmountCents", REFUND_EXPORTS.REFUND_AMOUNT_CENTS),
            Map.entry("initiativeId", REFUND_EXPORTS.INITIATIVE_ID),
            Map.entry("progressive", REFUND_EXPORTS.PROGRESSIVE),
            Map.entry("operatorLevel", REFUND_EXPORTS.OPERATOR_LEVEL)
    );

    private final TransactionalOperator transactionalOperator;
    private final RefundExportSqlRepository repository;
    private final R2dbcEntityTemplate r2dbcEntityTemplate;
    private final DSLContext dslContext;
    private final RefundExportSqlMapper mapper;
    private final ConnectionFactory connectionFactory;

    @Override
    public Mono<RefundExport> save(RefundExport refundExport) {
        if (refundExport.getId() == null || refundExport.getId().isBlank()) {
            refundExport.setId(UUID.randomUUID().toString());
        }
        RefundExportEntity entity = mapper.toEntity(refundExport);
        return transactionalOperator.transactional(repository.existsById(entity.id())
                        .flatMap(exists -> Boolean.TRUE.equals(exists)
                                ? repository.save(entity)
                                : r2dbcEntityTemplate.insert(entity)))
                .map(mapper::fromEntity);
    }

    @Override
    public Mono<RefundExport> findByIdAndInitiativeId(String id, String initiativeId) {
        return Mono.from(dslContext.selectFrom(REFUND_EXPORTS)
                        .where(REFUND_EXPORTS.ID.eq(id)
                                .and(REFUND_EXPORTS.INITIATIVE_ID.eq(initiativeId))))
                .map(mapper::fromRecord);
    }

    @Override
    public Mono<RefundExport> registerFirstDownload(String id, String initiativeId, RewardBatchAssignee operatorLevel, LocalDateTime firstDownloadDate) {
        return Mono.from(dslContext.update(REFUND_EXPORTS)
                        .set(REFUND_EXPORTS.STATUS, RefundExportStatus.DOWNLOADED.name())
                        .set(REFUND_EXPORTS.OPERATOR_LEVEL, operatorLevel.name())
                        .set(REFUND_EXPORTS.FIRST_DOWNLOAD_DATE, firstDownloadDate)
                        .where(REFUND_EXPORTS.ID.eq(id)
                                .and(REFUND_EXPORTS.INITIATIVE_ID.eq(initiativeId))
                                .and(REFUND_EXPORTS.STATUS.eq(RefundExportStatus.NOT_DOWNLOADED.name()))))
                .then(findByIdAndInitiativeId(id, initiativeId));
    }

    @Override
    public Flux<RefundExport> findByInitiativeId(String initiativeId, Pageable pageable) {
        List<? extends SortField<?>> sortFields = sortFields(pageable == null ? Sort.unsorted() : pageable.getSort());
        var query = dslContext.selectFrom(REFUND_EXPORTS)
                .where(REFUND_EXPORTS.INITIATIVE_ID.eq(initiativeId))
                .orderBy(sortFields);
        if (pageable == null || pageable.isUnpaged()) {
            return Flux.from(query).map(mapper::fromRecord);
        }
        return Flux.from(query.limit(pageable.getPageSize()).offset(pageable.getOffset()))
                .map(mapper::fromRecord);
    }

    @Override
    public Mono<Long> countByInitiativeId(String initiativeId) {
        return Mono.from(dslContext.select(count())
                        .from(REFUND_EXPORTS)
                        .where(REFUND_EXPORTS.INITIATIVE_ID.eq(initiativeId)))
                .map(result -> result.value1().longValue());
    }

    @Override
    public Mono<Integer> nextDischargeNumber() {
        return Mono.from(dslContext.select(field("nextval('seq_igrue_numero_scarico')", Integer.class)))
                .map(Record1::value1);
    }

    @Override
    public Mono<RefundExport> completeExportAndTransitionBatches(RefundExport refundExport, List<String> batchIds) {
        if (refundExport == null || batchIds == null || batchIds.isEmpty()) {
            return Mono.error(new IllegalArgumentException("RefundExport and non-empty batchIds are required"));
        }
        return Mono.defer(() -> transactionalOperator.transactional(
                        ConnectionFactoryUtils.getConnection(connectionFactory)
                                .flatMap(connection -> completeExportWithinTransaction(
                                        DSL.using(connection, SQLDialect.POSTGRES),
                                        refundExport,
                                        batchIds
                                ))))
                .retryWhen(Retry.max(3).filter(SqlTransactionRetrySupport::isRetryableConcurrencyFailure));
    }

    private Mono<RefundExport> completeExportWithinTransaction(
            DSLContext txDsl,
            RefundExport refundExport,
            List<String> batchIds
    ) {
        String lockKey = refundExport.getInitiativeId() + ":" + refundExport.getProgressive();
        return Mono.from(txDsl.select(field("pg_advisory_xact_lock(hashtext({0}))", val(lockKey))))
                .then(Mono.from(txDsl.selectFrom(REFUND_EXPORTS)
                        .where(REFUND_EXPORTS.INITIATIVE_ID.eq(refundExport.getInitiativeId())
                                .and(REFUND_EXPORTS.PROGRESSIVE.eq(refundExport.getProgressive())))))
                .map(mapper::fromRecord)
                .flatMap(existing -> {
                    if (hasConflictingExportMetadata(refundExport, existing)) {
                        return Mono.error(new ClientExceptionWithBody(
                                HttpStatus.CONFLICT,
                                ExceptionCode.REWARD_BATCH_INVALID_REQUEST,
                                "Refund export already exists with conflicting metadata"
                        ));
                    }
                    return Mono.just(existing);
                })
                .switchIfEmpty(Mono.defer(() -> validateBatchAmountsAndTransition(txDsl, refundExport, batchIds)));
    }

    private static boolean hasConflictingExportMetadata(RefundExport requested, RefundExport existing) {
        if (requested.getId() != null && !requested.getId().equals(existing.getId())) {
            return true;
        }
        if (!Objects.equals(requested.getFileName(), existing.getFileName())) {
            return true;
        }
        if (requested.getNumberOfBatches() != null
                && !Objects.equals(requested.getNumberOfBatches(), existing.getNumberOfBatches())) {
            return true;
        }
        return requested.getRefundAmountCents() != null
                && !Objects.equals(requested.getRefundAmountCents(), existing.getRefundAmountCents());
    }

    private Mono<RefundExport> validateBatchAmountsAndTransition(
            DSLContext txDsl,
            RefundExport refundExport,
            List<String> batchIds
    ) {
        return Flux.from(txDsl.select(REWARD_BATCHES.ID)
                        .from(REWARD_BATCHES)
                        .where(REWARD_BATCHES.INITIATIVE_ID.eq(refundExport.getInitiativeId())
                                .and(REWARD_BATCHES.ID.in(batchIds))
                                .and(REWARD_BATCHES.STATUS.eq(RewardBatchStatus.APPROVED.name())))
                        .orderBy(REWARD_BATCHES.ID.asc())
                        .forUpdate())
                .collectList()
                .flatMap(lockedIds -> {
                    if (lockedIds.size() != batchIds.size()) {
                        return Mono.error(new ClientExceptionWithBody(
                                HttpStatus.CONFLICT,
                                ExceptionCode.REWARD_BATCH_NOT_APPROVED_OR_REFUNDABLE,
                                BATCHES_NOT_APPROVED_MESSAGE
                        ));
                    }
                    return sumApprovedAmountsAndTransition(txDsl, refundExport, batchIds);
                });
    }

    private Mono<RefundExport> sumApprovedAmountsAndTransition(
            DSLContext txDsl,
            RefundExport refundExport,
            List<String> batchIds
    ) {
        Field<Long> approvedAmountField = coalesce(
                sum(REWARD_TRANSACTIONS.ACCRUED_REWARD_CENTS)
                        .filterWhere(REWARD_TRANSACTIONS.REWARD_BATCH_TRX_STATUS.in(
                                RewardBatchTrxStatus.TO_CHECK.name(),
                                RewardBatchTrxStatus.CONSULTABLE.name(),
                                RewardBatchTrxStatus.APPROVED.name()
                        )),
                val(0L)
        ).cast(Long.class);

        return Flux.from(txDsl.select(REWARD_BATCHES.ID, approvedAmountField)
                        .from(REWARD_BATCHES)
                        .leftJoin(REWARD_TRANSACTIONS)
                        .on(REWARD_TRANSACTIONS.REWARD_BATCH_ID.eq(REWARD_BATCHES.ID))
                        .where(REWARD_BATCHES.INITIATIVE_ID.eq(refundExport.getInitiativeId())
                                .and(REWARD_BATCHES.ID.in(batchIds))
                                .and(REWARD_BATCHES.STATUS.eq(RewardBatchStatus.APPROVED.name())))
                        .groupBy(REWARD_BATCHES.ID))
                .map(Record2::value2)
                .collectList()
                .flatMap(amounts -> validateTotalsAndTransition(txDsl, refundExport, batchIds, amounts));
    }

    private Mono<RefundExport> validateTotalsAndTransition(
            DSLContext txDsl,
            RefundExport refundExport,
            List<String> batchIds,
            List<Long> amounts
    ) {
        if (amounts.size() != batchIds.size()) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.CONFLICT,
                    ExceptionCode.REWARD_BATCH_NOT_APPROVED_OR_REFUNDABLE,
                    BATCHES_NOT_APPROVED_MESSAGE
            ));
        }
        long totalApprovedCents = 0L;
        for (Long amount : amounts) {
            if (amount == null || amount <= 0L) {
                return Mono.error(new ClientExceptionWithBody(
                        HttpStatus.CONFLICT,
                        ExceptionCode.REWARD_BATCH_NOT_APPROVED_OR_REFUNDABLE,
                        "One or more reward batches have no refundable amount"
                ));
            }
            totalApprovedCents += amount;
        }
        if (refundExport.getRefundAmountCents() != null
                && totalApprovedCents != refundExport.getRefundAmountCents()) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.CONFLICT,
                    ExceptionCode.REWARD_BATCH_INVALID_REQUEST,
                    "Refund amount does not match approved batch totals"
            ));
        }
        return transitionBatchesAndInsertExport(txDsl, refundExport, batchIds);
    }

    private Mono<RefundExport> transitionBatchesAndInsertExport(
            DSLContext txDsl,
            RefundExport refundExport,
            List<String> batchIds
    ) {
        return Mono.from(txDsl.update(REWARD_BATCHES)
                        .set(REWARD_BATCHES.STATUS, RewardBatchStatus.PENDING_REFUND.name())
                        .set(REWARD_BATCHES.DELIVERY_DATE_REQUEST, currentLocalDateTime())
                        .set(REWARD_BATCHES.UPDATE_DATE, currentLocalDateTime())
                        .where(REWARD_BATCHES.INITIATIVE_ID.eq(refundExport.getInitiativeId())
                                .and(REWARD_BATCHES.ID.in(batchIds))
                                .and(REWARD_BATCHES.STATUS.eq(RewardBatchStatus.APPROVED.name()))))
                .flatMap(updatedRows -> {
                    if (updatedRows != batchIds.size()) {
                        return Mono.error(new ClientExceptionWithBody(
                                HttpStatus.CONFLICT,
                                ExceptionCode.REWARD_BATCH_NOT_APPROVED_OR_REFUNDABLE,
                                BATCHES_NOT_APPROVED_MESSAGE
                        ));
                    }
                    String id = (refundExport.getId() == null || refundExport.getId().isBlank())
                            ? UUID.randomUUID().toString()
                            : refundExport.getId();
                    LocalDateTime creationDate = refundExport.getCreationDate() != null
                            ? refundExport.getCreationDate()
                            : LocalDateTime.now(ZoneOffset.UTC);
                    RefundExportStatus status = refundExport.getStatus() != null
                            ? refundExport.getStatus()
                            : RefundExportStatus.NOT_DOWNLOADED;
                    String operatorLevel = refundExport.getOperatorLevel() != null
                            ? refundExport.getOperatorLevel().name()
                            : null;
                    return Mono.from(txDsl.insertInto(REFUND_EXPORTS)
                                    .set(REFUND_EXPORTS.ID, id)
                                    .set(REFUND_EXPORTS.STATUS, status.name())
                                    .set(REFUND_EXPORTS.FILE_NAME, refundExport.getFileName())
                                    .set(REFUND_EXPORTS.CREATION_DATE, creationDate)
                                    .set(REFUND_EXPORTS.FIRST_DOWNLOAD_DATE, refundExport.getFirstDownloadDate())
                                    .set(REFUND_EXPORTS.NUMBER_OF_BATCHES, refundExport.getNumberOfBatches())
                                    .set(REFUND_EXPORTS.REFUND_AMOUNT_CENTS, refundExport.getRefundAmountCents())
                                    .set(REFUND_EXPORTS.INITIATIVE_ID, refundExport.getInitiativeId())
                                    .set(REFUND_EXPORTS.PROGRESSIVE, refundExport.getProgressive())
                                    .set(REFUND_EXPORTS.OPERATOR_LEVEL, operatorLevel)
                                    .onConflict(REFUND_EXPORTS.ID)
                                    .doNothing()
                                    .returning())
                            .map(mapper::fromRecord)
                            .switchIfEmpty(Mono.error(new ClientExceptionWithBody(
                                    HttpStatus.CONFLICT,
                                    ExceptionCode.REWARD_BATCH_INVALID_REQUEST,
                                    "Refund export already exists with the same exportId"
                            )));
                });
    }

    private static List<? extends SortField<?>> sortFields(Sort sort) {
        if (sort == null || sort.isUnsorted()) {
            return List.of(REFUND_EXPORTS.CREATION_DATE.desc(), REFUND_EXPORTS.ID.asc());
        }
        List<SortField<?>> fields = new ArrayList<>(sort.stream()
                .<SortField<?>>map(order -> sortableField(order.getProperty(), order.getDirection()))
                .toList());
        if (sort.stream().noneMatch(order -> order.getProperty().equalsIgnoreCase("id"))) {
            fields.add(REFUND_EXPORTS.ID.asc());
        }
        return fields;
    }

    private static SortField<?> sortableField(String property, Sort.Direction direction) {
        Field<?> field = SORTABLE_FIELDS.getOrDefault(property, REFUND_EXPORTS.CREATION_DATE);
        return direction.isAscending() ? field.asc() : field.desc();
    }
}
