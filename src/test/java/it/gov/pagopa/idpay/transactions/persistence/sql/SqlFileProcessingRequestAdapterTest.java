package it.gov.pagopa.idpay.transactions.persistence.sql;

import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.Record1;
import org.jooq.Result;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.jooq.tools.jdbc.MockConnection;
import org.jooq.tools.jdbc.MockDataProvider;
import org.jooq.tools.jdbc.MockExecuteContext;
import org.jooq.tools.jdbc.MockResult;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import reactor.test.StepVerifier;

import java.time.LocalDateTime;
import java.time.Month;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlFileProcessingRequestAdapterTest {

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

    @Test
    void findFileProcessingRequestsUnpagedAppliesFiltersAndDefaultSort() {
        RecordingProvider provider = new RecordingProvider((dsl, ignored) -> new MockResult[]{singleRowResult(dsl)});
        SqlFileProcessingRequestAdapter adapter = new SqlFileProcessingRequestAdapter(dslContext(provider));

        StepVerifier.create(adapter.findFileProcessingRequests(
                        "MRC0001",
                        "operator1",
                        "INITIATIVE_REVOKE_01",
                        "TRANSACTIONS_REVOKE",
                        "PARTIAL",
                        null
                ))
                .assertNext(row -> {
                    assertEquals("id-1", row.getId());
                    assertEquals("TRANSACTIONS_REVOKE", row.getRequestType());
                    assertEquals("MRC0001", row.getMerchantId());
                    assertEquals("input-original.csv", row.getOriginalFileName());
                })
                .verifyComplete();

        String sql = provider.firstSql();
        assertTrue(sql.contains("from file_processing_requests"));
        assertTrue(sql.contains("initiative_id = ?"));
        assertTrue(sql.contains("request_type = ?"));
        assertTrue(sql.contains("status = ?"));
        assertTrue(sql.contains("merchant_id = ?"));
        assertTrue(sql.contains("operator_level is not null"));
        assertTrue(sql.contains("order by request_date desc, id asc"));
    }

    @Test
    void findFileProcessingRequestsPagedAppendsIdSortAndPagination() {
        RecordingProvider provider = new RecordingProvider((dsl, ignored) -> new MockResult[]{emptyRowsResult(dsl)});
        SqlFileProcessingRequestAdapter adapter = new SqlFileProcessingRequestAdapter(dslContext(provider));

        StepVerifier.create(adapter.findFileProcessingRequests(
                        "MRC0001",
                        null,
                        "INITIATIVE_REVOKE_01",
                        "TRANSACTIONS_REVOKE",
                        null,
                        PageRequest.of(1, 5, Sort.by(Sort.Direction.ASC, "unknownProperty"))
                ))
                .expectNextCount(0)
                .verifyComplete();

        String sql = provider.firstSql();
        assertTrue(sql.contains("order by request_date asc, id asc"));
        assertFalse(sql.contains("operator_level is null"));
        boolean hasPagination = sql.contains("limit") || sql.contains("offset") || sql.contains("fetch next");
        assertTrue(hasPagination, sql);
    }

    @Test
    void countFileProcessingRequestsUsesCombinedCondition() {
        RecordingProvider provider = new RecordingProvider((dsl, ignored) -> new MockResult[]{countResult(dsl, 7)});
        SqlFileProcessingRequestAdapter adapter = new SqlFileProcessingRequestAdapter(dslContext(provider));

        StepVerifier.create(adapter.countFileProcessingRequests(
                        "MRC0001",
                        null,
                        "INITIATIVE_REVOKE_01",
                        "TRANSACTIONS_REVOKE",
                        "COMPLETED"
                ))
                .expectNext(7L)
                .verifyComplete();

        String sql = provider.firstSql();
        assertTrue(sql.startsWith("select count(*)"));
        assertTrue(sql.contains("from file_processing_requests"));
        assertTrue(sql.contains("initiative_id = ?"));
        assertTrue(sql.contains("request_type = ?"));
        assertTrue(sql.contains("status = ?"));
        assertTrue(sql.contains("merchant_id = ?"));
    }

    @Test
    void findFileProcessingRequestByIdUsesScopeAndRequestId() {
        RecordingProvider provider = new RecordingProvider((dsl, ignored) -> new MockResult[]{singleRowResult(dsl)});
        SqlFileProcessingRequestAdapter adapter = new SqlFileProcessingRequestAdapter(dslContext(provider));

        StepVerifier.create(adapter.findFileProcessingRequestById(
                        "MRC0001",
                        null,
                        "INITIATIVE_REVOKE_01",
                        "id-1"
                ))
                .assertNext(row -> {
                    assertEquals("id-1", row.getId());
                    assertEquals("input.csv", row.getRequestFileName());
                })
                .verifyComplete();

        String sql = provider.firstSql();
        assertTrue(sql.contains("from file_processing_requests"));
        assertTrue(sql.contains("initiative_id = ?"));
        assertTrue(sql.contains("merchant_id = ?"));
        assertTrue(sql.contains("id = ?"));
        assertTrue(sql.contains("limit") || sql.contains("fetch next"), sql);
    }

    @Test
    void insertFileProcessingRequestShouldPersistAndReturnMappedRow() {
        RecordingProvider provider = new RecordingProvider((dsl, ignored) -> new MockResult[]{singleRowResult(dsl)});
        SqlFileProcessingRequestAdapter adapter = new SqlFileProcessingRequestAdapter(dslContext(provider));

        FileProcessingRequest request = FileProcessingRequest.builder()
                .id("id-1")
                .requestType("TRANSACTIONS_REVOKE")
                .initiativeId("INITIATIVE_REVOKE_01")
                .status("IN_PROCESS")
                .requestFileName("input.csv")
                .requestDate(LocalDateTime.of(2026, Month.JANUARY, 10, 11, 0))
                .merchantId("MRC0001")
                .businessName("Merchant Test")
                .requestedItemsCount(10L)
                .processedItemsCount(0L)
                .operatorLevel("operator1")
                .originalFileName("input-original.csv")
                .build();

        StepVerifier.create(adapter.insertFileProcessingRequest(request))
                .assertNext(saved -> {
                    assertEquals("id-1", saved.getId());
                    assertEquals("input-original.csv", saved.getOriginalFileName());
                })
                .verifyComplete();

        String sql = provider.firstSql();
        assertTrue(sql.contains("insert into file_processing_requests"));
        assertTrue(sql.contains("original_file_name"));
        assertTrue(sql.contains("returning"));
    }

    @Test
    void deleteFileProcessingRequestByIdShouldExecuteDelete() {
        RecordingProvider provider = new RecordingProvider((dsl, ignored) -> new MockResult[]{new MockResult(1, (Result<?>) null)});
        SqlFileProcessingRequestAdapter adapter = new SqlFileProcessingRequestAdapter(dslContext(provider));

        StepVerifier.create(adapter.deleteFileProcessingRequestById("id-1"))
                .expectNext(1)
                .verifyComplete();

        String sql = provider.firstSql();
        assertTrue(sql.contains("delete from file_processing_requests"));
        assertTrue(sql.contains("where id = ?"));
    }

    private static DSLContext dslContext(MockDataProvider provider) {
        return DSL.using(new MockConnection(provider), SQLDialect.POSTGRES);
    }

    private static MockResult singleRowResult(DSLContext dsl) {
        var result = dsl.newResult(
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
        );
        var row = dsl.newRecord(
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
        );
        row.set(ID, "id-1");
        row.set(REQUEST_TYPE, "TRANSACTIONS_REVOKE");
        row.set(INITIATIVE_ID, "INITIATIVE_REVOKE_01");
        row.set(STATUS, "PARTIAL");
        row.set(REQUEST_FILE_NAME, "input.csv");
        row.set(REQUEST_DATE, LocalDateTime.of(2026, Month.JANUARY, 10, 11, 0));
        row.set(ELABORATION_DATE, LocalDateTime.of(2026, Month.JANUARY, 10, 12, 0));
        row.set(MERCHANT_ID, "MRC0001");
        row.set(BUSINESS_NAME, "Merchant Test");
        row.set(REQUESTED_ITEMS_COUNT, 10L);
        row.set(PROCESSED_ITEMS_COUNT, 9L);
        row.set(OPERATOR_LEVEL, "operator1");
        row.set(ORIGINAL_FILE_NAME, "input-original.csv");
        row.set(REPORT_FILE_NAME, "output.csv");
        result.add(row);
        return new MockResult(1, result);
    }

    private static MockResult emptyRowsResult(DSLContext dsl) {
        var result = dsl.newResult(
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
        );
        return new MockResult(0, result);
    }

    private static MockResult countResult(DSLContext dsl, int countValue) {
        Field<Integer> countField = DSL.count();
        Result<Record1<Integer>> result = dsl.newResult(countField);
        Record1<Integer> row = dsl.newRecord(countField);
        row.set(countField, countValue);
        result.add(row);
        return new MockResult(1, result);
    }

    private static String normalize(String sql) {
        return sql.toLowerCase(Locale.ROOT)
                .replace('"', ' ')
                .replaceAll("\\s+", " ")
                .trim();
    }

    @FunctionalInterface
    private interface ProviderResponse {
        MockResult[] execute(DSLContext dsl, MockExecuteContext context);
    }

    private static final class RecordingProvider implements MockDataProvider {
        private final DSLContext dsl = DSL.using(SQLDialect.POSTGRES);
        private final ProviderResponse response;
        private final java.util.ArrayList<String> capturedSql = new java.util.ArrayList<>();

        private RecordingProvider(ProviderResponse response) {
            this.response = response;
        }

        @Override
        public MockResult[] execute(MockExecuteContext context) {
            capturedSql.add(normalize(context.sql()));
            return response.execute(dsl, context);
        }

        private String firstSql() {
            return capturedSql.get(0);
        }
    }
}




