package it.gov.pagopa.idpay.transactions.persistence.sql;

import static it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.RefundExports.REFUND_EXPORTS;
import static org.jooq.impl.DSL.count;

import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.SortField;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class SqlRefundExportAdapter implements RefundExportPersistencePort {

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
