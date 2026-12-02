package it.gov.pagopa.idpay.transactions.persistence.sql;

import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import it.gov.pagopa.idpay.transactions.persistence.port.FileProcessingRequestPort;
import lombok.RequiredArgsConstructor;
import org.jooq.Condition;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.Record;
import org.jooq.SortField;
import org.jooq.Table;
import org.jooq.impl.DSL;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.jooq.impl.DSL.count;
import static org.jooq.impl.DSL.trueCondition;

@Component
@RequiredArgsConstructor
public class SqlFileProcessingRequestAdapter implements FileProcessingRequestPort {

    private static final Table<Record> FILE_PROCESSING_REQUESTS = DSL.table(DSL.name("file_processing_requests"));

    private static final Field<String> ID = DSL.field(DSL.name("id"), String.class);
    private static final Field<String> REQUEST_TYPE = DSL.field(DSL.name("request_type"), String.class);
    private static final Field<String> INITIATIVE_ID = DSL.field(DSL.name("initiative_id"), String.class);
    private static final Field<String> STATUS = DSL.field(DSL.name("status"), String.class);
    private static final Field<String> REQUEST_FILE_NAME = DSL.field(DSL.name("request_file_name"), String.class);
    private static final Field<LocalDateTime> REQUEST_DATE = DSL.field(DSL.name("request_date"), LocalDateTime.class);
    private static final Field<LocalDateTime> ELABORATION_DATE = DSL.field(DSL.name("elaboration_date"), LocalDateTime.class);
    private static final Field<String> MERCHANT_ID = DSL.field(DSL.name("merchant_id"), String.class);
    private static final Field<String> BUSINESS_NAME = DSL.field(DSL.name("business_name"), String.class);
    private static final Field<Long> REQUESTED_ITEMS_COUNT = DSL.field(DSL.name("requested_items_count"), Long.class);
    private static final Field<Long> PROCESSED_ITEMS_COUNT = DSL.field(DSL.name("processed_items_count"), Long.class);
    private static final Field<String> OPERATOR_LEVEL = DSL.field(DSL.name("operator_level"), String.class);
    private static final Field<String> ORIGINAL_FILE_NAME = DSL.field(DSL.name("original_file_name"), String.class);
    private static final Field<String> REPORT_FILE_NAME = DSL.field(DSL.name("report_file_name"), String.class);

    private static final Map<String, Field<?>> SORTABLE_FIELDS = Map.ofEntries(
            Map.entry("id", ID),
            Map.entry("requestType", REQUEST_TYPE),
            Map.entry("initiativeId", INITIATIVE_ID),
            Map.entry("status", STATUS),
            Map.entry("requestFileName", REQUEST_FILE_NAME),
            Map.entry("requestDate", REQUEST_DATE),
            Map.entry("elaborationDate", ELABORATION_DATE),
            Map.entry("merchantId", MERCHANT_ID),
            Map.entry("businessName", BUSINESS_NAME),
            Map.entry("requestedItemsCount", REQUESTED_ITEMS_COUNT),
            Map.entry("processedItemsCount", PROCESSED_ITEMS_COUNT),
            Map.entry("operatorLevel", OPERATOR_LEVEL),
            Map.entry("originalFileName", ORIGINAL_FILE_NAME),
            Map.entry("reportFileName", REPORT_FILE_NAME)
    );

    private final DSLContext dslContext;

    @Override
    public Flux<FileProcessingRequest> findFileProcessingRequests(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestType,
            String status,
            Pageable pageable
    ) {
        Condition condition = combinedCondition(merchantId, organizationRole, initiativeId, requestType, status);
        List<? extends SortField<?>> sortFields = sortFields(pageable == null ? Sort.unsorted() : pageable.getSort());

        if (pageable == null || pageable.isUnpaged()) {
            return Flux.from(dslContext.select(
                                    ID,
                                    REQUEST_TYPE,
                                    INITIATIVE_ID,
                                    STATUS,
                                    REQUEST_FILE_NAME,
                                    REQUEST_DATE,
                                    ELABORATION_DATE,
                                    MERCHANT_ID,
                                    BUSINESS_NAME,
                                    REQUESTED_ITEMS_COUNT,
                                    PROCESSED_ITEMS_COUNT,
                                    OPERATOR_LEVEL,
                                    ORIGINAL_FILE_NAME,
                                    REPORT_FILE_NAME
                            )
                            .from(FILE_PROCESSING_REQUESTS)
                            .where(condition)
                            .orderBy(sortFields))
                    .map(this::toModel);
        }

        return Flux.from(dslContext.select(
                                ID,
                                REQUEST_TYPE,
                                INITIATIVE_ID,
                                STATUS,
                                REQUEST_FILE_NAME,
                                REQUEST_DATE,
                                ELABORATION_DATE,
                                MERCHANT_ID,
                                BUSINESS_NAME,
                                REQUESTED_ITEMS_COUNT,
                                PROCESSED_ITEMS_COUNT,
                                OPERATOR_LEVEL,
                                ORIGINAL_FILE_NAME,
                                REPORT_FILE_NAME
                        )
                        .from(FILE_PROCESSING_REQUESTS)
                        .where(condition)
                        .orderBy(sortFields)
                        .limit(pageable.getPageSize())
                        .offset(pageable.getOffset()))
                .map(this::toModel);
    }

    @Override
    public Mono<Long> countFileProcessingRequests(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestType,
            String status
    ) {
        return Mono.from(dslContext.select(count())
                        .from(FILE_PROCESSING_REQUESTS)
                        .where(combinedCondition(merchantId, organizationRole, initiativeId, requestType, status)))
                .map(result -> result.value1().longValue());
    }

    @Override
    public Mono<FileProcessingRequest> findFileProcessingRequestById(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestId
    ) {
        Condition condition = combinedCondition(merchantId, organizationRole, initiativeId, null, null)
                .and(ID.eq(requestId));

        return Mono.from(dslContext.select(
                                ID,
                                REQUEST_TYPE,
                                INITIATIVE_ID,
                                STATUS,
                                REQUEST_FILE_NAME,
                                REQUEST_DATE,
                                ELABORATION_DATE,
                                MERCHANT_ID,
                                BUSINESS_NAME,
                                REQUESTED_ITEMS_COUNT,
                                PROCESSED_ITEMS_COUNT,
                                OPERATOR_LEVEL,
                                ORIGINAL_FILE_NAME,
                                REPORT_FILE_NAME
                        )
                        .from(FILE_PROCESSING_REQUESTS)
                        .where(condition)
                        .limit(1))
                .map(this::toModel);
    }

    @Override
    public Mono<FileProcessingRequest> insertFileProcessingRequest(FileProcessingRequest request) {
        return Mono.from(dslContext.insertInto(FILE_PROCESSING_REQUESTS)
                        .set(ID, request.getId())
                        .set(REQUEST_TYPE, request.getRequestType())
                        .set(INITIATIVE_ID, request.getInitiativeId())
                        .set(STATUS, request.getStatus())
                        .set(REQUEST_FILE_NAME, request.getRequestFileName())
                        .set(REQUEST_DATE, request.getRequestDate())
                        .set(ELABORATION_DATE, request.getElaborationDate())
                        .set(MERCHANT_ID, request.getMerchantId())
                        .set(BUSINESS_NAME, request.getBusinessName())
                        .set(REQUESTED_ITEMS_COUNT, request.getRequestedItemsCount())
                        .set(PROCESSED_ITEMS_COUNT, request.getProcessedItemsCount())
                        .set(OPERATOR_LEVEL, request.getOperatorLevel())
                        .set(ORIGINAL_FILE_NAME, request.getOriginalFileName())
                        .set(REPORT_FILE_NAME, request.getReportFileName())
                        .returning(
                                ID,
                                REQUEST_TYPE,
                                INITIATIVE_ID,
                                STATUS,
                                REQUEST_FILE_NAME,
                                REQUEST_DATE,
                                ELABORATION_DATE,
                                MERCHANT_ID,
                                BUSINESS_NAME,
                                REQUESTED_ITEMS_COUNT,
                                PROCESSED_ITEMS_COUNT,
                                OPERATOR_LEVEL,
                                ORIGINAL_FILE_NAME,
                                REPORT_FILE_NAME
                        ))
                .map(this::toModel);
    }

    @Override
    public Mono<Integer> deleteFileProcessingRequestById(String requestId) {
        return Mono.from(dslContext.deleteFrom(FILE_PROCESSING_REQUESTS)
                        .where(ID.eq(requestId)))
                .map(rows -> rows);
    }

    private Condition combinedCondition(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestType,
            String status
    ) {
        Condition condition = trueCondition();

        if (notBlank(initiativeId)) {
            condition = condition.and(INITIATIVE_ID.eq(initiativeId));
        }
        if (notBlank(requestType)) {
            condition = condition.and(REQUEST_TYPE.eq(requestType));
        }
        if (notBlank(status)) {
            condition = condition.and(STATUS.eq(status));
        }
        if (notBlank(merchantId)) {
            condition = condition.and(MERCHANT_ID.eq(merchantId))
                    .and(OPERATOR_LEVEL.isNull());
        }
        if (notBlank(organizationRole)) {
            condition = condition.and(OPERATOR_LEVEL.isNotNull());
        }

        return condition;
    }

    private FileProcessingRequest toModel(Record dbRecord) {
        return FileProcessingRequest.builder()
                .id(dbRecord.get(ID))
                .requestType(dbRecord.get(REQUEST_TYPE))
                .initiativeId(dbRecord.get(INITIATIVE_ID))
                .status(dbRecord.get(STATUS))
                .requestFileName(dbRecord.get(REQUEST_FILE_NAME))
                .requestDate(dbRecord.get(REQUEST_DATE))
                .elaborationDate(dbRecord.get(ELABORATION_DATE))
                .merchantId(dbRecord.get(MERCHANT_ID))
                .businessName(dbRecord.get(BUSINESS_NAME))
                .requestedItemsCount(dbRecord.get(REQUESTED_ITEMS_COUNT))
                .processedItemsCount(dbRecord.get(PROCESSED_ITEMS_COUNT))
                .operatorLevel(dbRecord.get(OPERATOR_LEVEL))
                .originalFileName(dbRecord.get(ORIGINAL_FILE_NAME))
                .reportFileName(dbRecord.get(REPORT_FILE_NAME))
                .build();
    }

    private static List<? extends SortField<?>> sortFields(Sort sort) {
        if (sort == null || sort.isUnsorted()) {
            return List.of(REQUEST_DATE.desc(), ID.asc());
        }

        List<SortField<?>> fields = sort.stream()
                .<SortField<?>>map(order -> sortableField(order.getProperty(), order.getDirection()))
                .toList();

        boolean hasId = sort.stream().anyMatch(order -> order.getProperty().equals("id"));
        return hasId ? fields : appendIdSort(fields);
    }

    private static List<? extends SortField<?>> appendIdSort(List<SortField<?>> sortFields) {
        java.util.ArrayList<SortField<?>> result = new java.util.ArrayList<>(sortFields);
        result.add(ID.asc());
        return result;
    }

    private static SortField<?> sortableField(String property, Sort.Direction direction) {
        Field<?> field = SORTABLE_FIELDS.getOrDefault(property, REQUEST_DATE);
        return direction.isAscending() ? field.asc() : field.desc();
    }

    private static boolean notBlank(String value) {
        return value != null && !value.isBlank();
    }
}

