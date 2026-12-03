package it.gov.pagopa.idpay.transactions.service;

import com.azure.core.http.rest.Response;
import com.azure.storage.blob.models.BlockBlobItem;
import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.connector.rest.MerchantRestClient;
import it.gov.pagopa.idpay.transactions.connector.rest.dto.MerchantDetailDTO;
import it.gov.pagopa.idpay.transactions.data.factory.FileProcessingPipelineService;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingUploadResponseDTO;
import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import it.gov.pagopa.idpay.transactions.persistence.port.FileProcessingRequestPort;
import it.gov.pagopa.idpay.transactions.storage.FileProcessingStorageClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.codec.multipart.FilePart;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.io.InputStream;
import java.time.LocalDateTime;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_EMPTY_FILE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_FILE_LIMIT_EXCEEDED;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INCONSISTENT_MERCHANT_ID;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_FORMAT;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_HEADER;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_REQUEST_TYPE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_MERCHANT_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_TECHNICAL_ERROR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FileProcessingRequestServiceImplTest {

    private static final String REQUEST_TYPE = "TRANSACTIONS_REVOKE";

    @Mock
    private FileProcessingRequestPort fileProcessingRequestPort;

    @Mock
    private FileProcessingStorageClient fileProcessingStorageClient;

    @Mock
    private MerchantRestClient merchantRestClient;

    @Mock
    private FileProcessingPipelineService fileProcessingPipelineService;

    private FileProcessingRequestServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new FileProcessingRequestServiceImpl(
                fileProcessingRequestPort,
                fileProcessingStorageClient,
                merchantRestClient,
                fileProcessingPipelineService,
                10_000,
                true
        );
    }

    @Test
    void shouldReturnPagedRequestsForMerchantCaller() {
        FileProcessingRequest row = FileProcessingRequest.builder()
                .id("id-1")
                .requestType(REQUEST_TYPE)
                .initiativeId("initiative")
                .status("PARTIAL")
                .requestFileName("input.csv")
                .originalFileName("input-original.csv")
                .requestDate(LocalDateTime.now())
                .reportFileName("output.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq("merchant-1"), eq(null), eq("initiative"), eq(REQUEST_TYPE), eq("PARTIAL"), any(Pageable.class)
        )).thenReturn(Flux.just(row));
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "merchant-1", null, "initiative", REQUEST_TYPE, "PARTIAL"
        )).thenReturn(Mono.just(1L));

        StepVerifier.create(service.getFileProcessingRequests(query(
                        "merchant-1", null, "initiative", REQUEST_TYPE, "PARTIAL",
                        0, 20, "requestDate", "DESC"
                )))
                .assertNext(result -> {
                    assertEquals(1, result.getTotalElements());
                    assertEquals(1, result.getFileProcessingRequests().size());
                    assertEquals("input-original.csv", result.getFileProcessingRequests().getFirst().getOriginalFileName());
                    assertEquals("output.csv", result.getFileProcessingRequests().getFirst().getReportFileName());
                })
                .verifyComplete();

        verify(fileProcessingRequestPort).findFileProcessingRequests(
                eq("merchant-1"), eq(null), eq("initiative"), eq(REQUEST_TYPE), eq("PARTIAL"), any(Pageable.class)
        );
    }

    @Test
    void shouldHideReportFileWhenStatusIsNotPartial() {
        FileProcessingRequest row = FileProcessingRequest.builder()
                .id("id-2")
                .requestType(REQUEST_TYPE)
                .initiativeId("initiative")
                .status("COMPLETED")
                .requestFileName("input.csv")
                .originalFileName("input-original.csv")
                .requestDate(LocalDateTime.now())
                .reportFileName("output.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq("merchant-1"), eq(null), eq("initiative"), eq(REQUEST_TYPE), eq(null), any(Pageable.class)
        )).thenReturn(Flux.just(row));
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "merchant-1", null, "initiative", REQUEST_TYPE, null
        )).thenReturn(Mono.just(1L));

        StepVerifier.create(service.getFileProcessingRequests(query(
                        "merchant-1", null, "initiative", REQUEST_TYPE, null,
                        0, 20, null, null
                )))
                .assertNext(result -> assertEquals(null, result.getFileProcessingRequests().getFirst().getReportFileName()))
                .verifyComplete();
    }

    @Test
    void shouldThrowWhenRequestTypeIsNotSupported() {
        FileProcessingRequestQuery request = query(
                "merchant-1", null, "initiative", "TRANSACTIONS_FORFEIT", null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldThrowWhenRequestTypeIsMissing() {
        FileProcessingRequestQuery request = query(
                "merchant-1", null, "initiative", "   ", null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldThrowWhenHeadersAreMissing() {
        FileProcessingRequestQuery request = query(
                null, null, "initiative", REQUEST_TYPE, null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldThrowWhenMerchantAndOrganizationRoleCoexist() {
        FileProcessingRequestQuery request = query(
                "merchant-1", "L2", "initiative", REQUEST_TYPE, null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldThrowWhenOrganizationRoleIsInvalid() {
        FileProcessingRequestQuery request = query(
                null, "invalid-role", "initiative", REQUEST_TYPE, null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldUseDefaultSortAndDirectionWhenMissing() {
        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq(null), eq("l2"), eq("initiative"), eq(REQUEST_TYPE), eq(null), any(Pageable.class)
        )).thenReturn(Flux.empty());
        when(fileProcessingRequestPort.countFileProcessingRequests(
                null, "l2", "initiative", REQUEST_TYPE, null
        )).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getFileProcessingRequests(query(
                        null, "l2", "initiative", REQUEST_TYPE, null,
                        0, 10, null, "unexpected"
                )))
                .assertNext(result -> {
                    assertEquals(0, result.getTotalElements());
                    assertEquals(0, result.getTotalPages());
                })
                .verifyComplete();

        ArgumentCaptor<Pageable> pageableCaptor = ArgumentCaptor.forClass(Pageable.class);
        verify(fileProcessingRequestPort, times(1)).findFileProcessingRequests(
                eq(null), eq("l2"), eq("initiative"), eq(REQUEST_TYPE), eq(null), pageableCaptor.capture()
        );

        Pageable captured = pageableCaptor.getValue();
        Sort.Order order = captured.getSort().getOrderFor("requestDate");
        assertEquals(0, captured.getPageNumber());
        assertEquals(10, captured.getPageSize());
        assertEquals(Sort.Direction.DESC, order.getDirection());
    }

    @Test
    void shouldReturnDownloadUrlForRequestFile() {
        FileProcessingRequest request = FileProcessingRequest.builder()
                .id("request-1")
                .initiativeId("initiative")
                .requestFileName("input.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequestById(
                "merchant-1", null, "initiative", "request-1"
        )).thenReturn(Mono.just(request));
        when(fileProcessingStorageClient.getFileSignedUrl("initiative/initiative/file-processing/request-1/request/input.csv"))
                .thenReturn(Mono.just("https://signed-url"));

        StepVerifier.create(service.downloadRequestFile("merchant-1", null, "initiative", "request-1"))
                .assertNext(result -> assertEquals("https://signed-url", result.getUrl()))
                .verifyComplete();
    }

    @Test
    void shouldThrowWhenRequestFileIsNotFound() {
        when(fileProcessingRequestPort.findFileProcessingRequestById(
                "merchant-1", null, "initiative", "request-1"
        )).thenReturn(Mono.empty());

        StepVerifier.create(service.downloadRequestFile("merchant-1", null, "initiative", "request-1"))
                .expectError(ClientExceptionWithBody.class)
                .verify();
    }

    @Test
    void shouldThrowWhenRequestFileNameIsMissing() {
        FileProcessingRequest request = FileProcessingRequest.builder()
                .id("request-1")
                .initiativeId("initiative")
                .requestFileName("   ")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequestById(
                "merchant-1", null, "initiative", "request-1"
        )).thenReturn(Mono.just(request));

        StepVerifier.create(service.downloadRequestFile("merchant-1", null, "initiative", "request-1"))
                .expectError(ClientExceptionWithBody.class)
                .verify();
    }

    @Test
    void shouldReturnDownloadUrlForReportFile() {
        FileProcessingRequest request = FileProcessingRequest.builder()
                .id("request-1")
                .initiativeId("initiative")
                .reportFileName("errors.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequestById(
                "merchant-1", null, "initiative", "request-1"
        )).thenReturn(Mono.just(request));
        when(fileProcessingStorageClient.getFileSignedUrl("initiative/initiative/file-processing/request-1/report/errors.csv"))
                .thenReturn(Mono.just("https://signed-report-url"));

        StepVerifier.create(service.downloadReportFile("merchant-1", null, "initiative", "request-1"))
                .assertNext(result -> assertEquals("https://signed-report-url", result.getUrl()))
                .verifyComplete();
    }

    @Test
    void shouldThrowWhenReportFileIsNotAvailable() {
        FileProcessingRequest request = FileProcessingRequest.builder()
                .id("request-1")
                .initiativeId("initiative")
                .reportFileName("  ")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequestById(
                "merchant-1", null, "initiative", "request-1"
        )).thenReturn(Mono.just(request));

        StepVerifier.create(service.downloadReportFile("merchant-1", null, "initiative", "request-1"))
                .expectError(ClientExceptionWithBody.class)
                .verify();
    }

    @Test
    void shouldUploadCsvAndCreateRequest() {
        String csv = "CodiceVoucher,IdTransazione,IdEsercente\nVC1,TRX1,merchant-123\n";
        FilePart filePart = csvFilePart("my-input.csv", csv);

        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.just(mock(Response.class)));
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just("run-id"));

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .assertNext(response -> {
                    assertNotNull(response.getId());
                    assertEquals("IN_PROCESS", response.getStatus());
                    assertNotNull(response.getRequestDate());
                    org.junit.jupiter.api.Assertions.assertTrue(response.getRequestFileName().startsWith("Decadute_"));
                    org.junit.jupiter.api.Assertions.assertTrue(response.getRequestFileName().endsWith(".csv"));
                })
                .verifyComplete();

        ArgumentCaptor<FileProcessingRequest> requestCaptor = ArgumentCaptor.forClass(FileProcessingRequest.class);
        verify(fileProcessingRequestPort).insertFileProcessingRequest(requestCaptor.capture());
        FileProcessingRequest stored = requestCaptor.getValue();
        assertEquals("merchant-123", stored.getMerchantId());
        assertEquals("Merchant Biz", stored.getBusinessName());
        assertEquals(1L, stored.getRequestedItemsCount());
        assertEquals(0L, stored.getProcessedItemsCount());
        assertEquals("L2", stored.getOperatorLevel());
        assertEquals("my-input.csv", stored.getOriginalFileName());
    }

    @Test
    void shouldUploadSemicolonSeparatedCsvAndIgnoreTrailingSeparatorRows() {
        String csv = "CodiceVoucher;IdTransazione;IdEsercente\n"
                + "VC1;TRX1;merchant-123\n"
                + "VC2;TRX2;merchant-123\n"
                + ";;\n"
                + ";;\n";
        FilePart filePart = csvFilePart("my-input.csv", csv);

        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.just(mock(Response.class)));
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just("run-id"));

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .assertNext(response -> assertEquals("IN_PROCESS", response.getStatus()))
                .verifyComplete();

        ArgumentCaptor<FileProcessingRequest> requestCaptor = ArgumentCaptor.forClass(FileProcessingRequest.class);
        verify(fileProcessingRequestPort).insertFileProcessingRequest(requestCaptor.capture());
        assertEquals(2L, requestCaptor.getValue().getRequestedItemsCount());
    }

    @Test
    void shouldFailWhenFileFormatIsNotCsv() {
        FilePart filePart = mock(FilePart.class);
        when(filePart.filename()).thenReturn("input.txt");

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(FILE_PROCESSING_INVALID_FORMAT, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenHeaderIsInvalid() {
        FilePart filePart = csvFilePart("input.csv", "A,B,C\nVC1,TRX1,merchant-1\n");

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(FILE_PROCESSING_INVALID_HEADER, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenFileHasNoOperationalRows() {
        FilePart filePart = csvFilePart("input.csv", "CodiceVoucher,IdTransazione,IdEsercente\n\n");

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(FILE_PROCESSING_EMPTY_FILE, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenMerchantIdIsInconsistent() {
        FilePart filePart = csvFilePart("input.csv", "CodiceVoucher,IdTransazione,IdEsercente\nVC1,TRX1,merchant-1\nVC2,TRX2,merchant-2\n");

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(FILE_PROCESSING_INCONSISTENT_MERCHANT_ID, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenMerchantIsNotFound() {
        FilePart filePart = csvFilePart("input.csv", "CodiceVoucher,IdTransazione,IdEsercente\nVC1,TRX1,merchant-1\n");

        when(merchantRestClient.getMerchantDetail("merchant-1", "initiative"))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(FILE_PROCESSING_MERCHANT_NOT_FOUND, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenFileExceedsMaxRows() {
        FileProcessingRequestServiceImpl limitedService = new FileProcessingRequestServiceImpl(
                fileProcessingRequestPort,
                fileProcessingStorageClient,
                merchantRestClient,
                fileProcessingPipelineService,
                1,
                true
        );
        FilePart filePart = csvFilePart("input.csv", "CodiceVoucher,IdTransazione,IdEsercente\nVC1,TRX1,merchant-1\nVC2,TRX2,merchant-1\n");

        StepVerifier.create(limitedService.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(FILE_PROCESSING_FILE_LIMIT_EXCEEDED, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenUploadRequestTypeIsInvalid() {
        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", "WRONG", null))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(FILE_PROCESSING_INVALID_REQUEST_TYPE, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldMapUnexpectedUploadErrorsToTechnicalError() {
        FilePart filePart = csvFilePart("input.csv", "CodiceVoucher,IdTransazione,IdEsercente\nVC1,TRX1,merchant-123\n");
        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.error(new RuntimeException("blob down")));

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(FILE_PROCESSING_TECHNICAL_ERROR, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldRollbackBlobWhenInsertFailsAfterUpload() {
        FilePart filePart = csvFilePart("input.csv", "CodiceVoucher,IdTransazione,IdEsercente\nVC1,TRX1,merchant-123\n");
        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.just(mock(Response.class)));
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenReturn(Mono.error(new RuntimeException("db insert error")));
        when(fileProcessingStorageClient.deleteIfExists(anyString())).thenReturn(Mono.just(true));

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectError(ClientExceptionWithBody.class)
                .verify();

        verify(fileProcessingStorageClient).deleteIfExists(anyString());
    }

    @Test
    void shouldRollbackDbAndBlobWhenPipelineTriggerFails() {
        FilePart filePart = csvFilePart("input.csv", "CodiceVoucher,IdTransazione,IdEsercente\nVC1,TRX1,merchant-123\n");
        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.just(mock(Response.class)));

        FileProcessingRequest savedRequest = FileProcessingRequest.builder().id("request-id").build();
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just(savedRequest));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.error(new RuntimeException("adf error")));
        when(fileProcessingRequestPort.deleteFileProcessingRequestById("request-id")).thenReturn(Mono.just(1));
        when(fileProcessingStorageClient.deleteIfExists(anyString())).thenReturn(Mono.just(true));

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectError(ClientExceptionWithBody.class)
                .verify();

        verify(fileProcessingRequestPort).deleteFileProcessingRequestById("request-id");
        verify(fileProcessingStorageClient).deleteIfExists(anyString());
    }

    @Test
    void shouldSkipPipelineTriggerWhenFeatureFlagIsDisabled() {
        FileProcessingRequestServiceImpl disabledTriggerService = new FileProcessingRequestServiceImpl(
                fileProcessingRequestPort,
                fileProcessingStorageClient,
                merchantRestClient,
                fileProcessingPipelineService,
                10_000,
                false
        );

        String csv = "CodiceVoucher,IdTransazione,IdEsercente\nVC1,TRX1,merchant-123\n";
        FilePart filePart = csvFilePart("my-input.csv", csv);

        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.just(mock(Response.class)));
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        StepVerifier.create(disabledTriggerService.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .assertNext(response -> assertEquals("IN_PROCESS", response.getStatus()))
                .verifyComplete();

        verify(fileProcessingPipelineService, never()).triggerFileProcessingPipeline(any(FileProcessingRequest.class));
    }

    private static FileProcessingRequestQuery query(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestType,
            String status,
            int page,
            int size,
            String sort,
            String direction
    ) {
        return new FileProcessingRequestQuery(
                merchantId,
                organizationRole,
                initiativeId,
                requestType,
                status,
                page,
                size,
                sort,
                direction
        );
    }

    private static FilePart csvFilePart(String filename, String content) {
        FilePart filePart = mock(FilePart.class);
        when(filePart.filename()).thenReturn(filename);
        when(filePart.content()).thenReturn(Flux.just(new DefaultDataBufferFactory().wrap(content.getBytes(java.nio.charset.StandardCharsets.UTF_8))));
        return filePart;
    }
}

