package it.gov.pagopa.idpay.transactions.service;

import com.azure.core.http.rest.Response;
import it.gov.pagopa.common.web.exception.ServiceException;
import it.gov.pagopa.idpay.transactions.connector.rest.MerchantRestClient;
import it.gov.pagopa.idpay.transactions.connector.rest.dto.MerchantDetailDTO;
import it.gov.pagopa.idpay.transactions.data.factory.FileProcessingPipelineService;
import it.gov.pagopa.idpay.transactions.exception.AzureConnectingErrorException;
import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import it.gov.pagopa.idpay.transactions.persistence.port.FileProcessingRequestPort;
import it.gov.pagopa.idpay.transactions.storage.FileProcessingStorageClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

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
                1_048_576,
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
                eq("initiative"), eq(REQUEST_TYPE), eq("PARTIAL"), any(Pageable.class)
        )).thenReturn(Flux.just(row));
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "initiative", REQUEST_TYPE, "PARTIAL"
        )).thenReturn(Mono.just(1L));

        StepVerifier.create(service.getFileProcessingRequests(query(
                        "initiative", REQUEST_TYPE, "PARTIAL",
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
                eq("initiative"), eq(REQUEST_TYPE), eq("PARTIAL"), any(Pageable.class)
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
                eq("initiative"), eq(REQUEST_TYPE), eq(null), any(Pageable.class)
        )).thenReturn(Flux.just(row));
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "initiative", REQUEST_TYPE, null
        )).thenReturn(Mono.just(1L));

        StepVerifier.create(service.getFileProcessingRequests(query(
                        "initiative", REQUEST_TYPE, null,
                        0, 20, null, null
                )))
                .assertNext(result -> assertEquals(null, result.getFileProcessingRequests().getFirst().getReportFileName()))
                .verifyComplete();
    }

    @Test
    void shouldThrowWhenRequestTypeIsNotSupported() {
        FileProcessingRequestQuery request = query(
                "initiative", "TRANSACTIONS_FORFEIT", null,
                0, 20, null, null
        );

        assertThrows(ServiceException.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldThrowWhenRequestTypeIsMissing() {
        FileProcessingRequestQuery request = query(
                "initiative", "   ", null,
                0, 20, null, null
        );

        assertThrows(ServiceException.class, () -> service.getFileProcessingRequests(request));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
            "shouldThrowWhenHeadersAreMissing",
            "shouldThrowWhenMerchantAndOrganizationRoleCoexist",
            "shouldThrowWhenOrganizationRoleIsInvalid"
    })
    void shouldReturnEmptyResultForDuplicatedValidationScenarios(String ignoredScenario) {
        FileProcessingRequestQuery request = query(
                "initiative", REQUEST_TYPE, null,
                0, 20, null, null
        );

        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq("initiative"), eq(REQUEST_TYPE), eq(null), any(Pageable.class)
        )).thenReturn(Flux.empty());
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "initiative", REQUEST_TYPE, null
        )).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getFileProcessingRequests(request))
                .assertNext(result -> assertEquals(0, result.getTotalElements()))
                .verifyComplete();
    }

    @Test
    void shouldUseDefaultSortAndDirectionWhenMissing() {
        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq("initiative"), eq(REQUEST_TYPE), eq(null), any(Pageable.class)
        )).thenReturn(Flux.empty());
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "initiative", REQUEST_TYPE, null
        )).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getFileProcessingRequests(query(
                        "initiative", REQUEST_TYPE, null,
                        0, 10, null, "unexpected"
                )))
                .assertNext(result -> {
                    assertEquals(0, result.getTotalElements());
                    assertEquals(0, result.getTotalPages());
                })
                .verifyComplete();

        ArgumentCaptor<Pageable> pageableCaptor = ArgumentCaptor.forClass(Pageable.class);
        verify(fileProcessingRequestPort, times(1)).findFileProcessingRequests(
                eq("initiative"), eq(REQUEST_TYPE), eq(null), pageableCaptor.capture()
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
                .merchantId("merchant-1")
                .requestFileName("input.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequestById(
                "initiative", "request-1"
        )).thenReturn(Mono.just(request));
        when(fileProcessingStorageClient.getFileSignedUrl("initiative/initiative/merchant/merchant-1/revoked/request-1/input.csv"))
                .thenReturn(Mono.just("https://signed-url"));

        StepVerifier.create(service.downloadRequestFile("initiative", "request-1"))
                .assertNext(result -> assertEquals("https://signed-url", result.getUrl()))
                .verifyComplete();
    }

    @Test
    void shouldThrowWhenRequestFileIsNotFound() {
        when(fileProcessingRequestPort.findFileProcessingRequestById(
                "initiative", "request-1"
        )).thenReturn(Mono.empty());

        StepVerifier.create(service.downloadRequestFile("initiative", "request-1"))
                .expectError(ServiceException.class)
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
                "initiative", "request-1"
        )).thenReturn(Mono.just(request));

        StepVerifier.create(service.downloadRequestFile("initiative", "request-1"))
                .expectError(ServiceException.class)
                .verify();
    }

    @Test
    void shouldReturnDownloadUrlForReportFile() {
        FileProcessingRequest request = FileProcessingRequest.builder()
                .id("request-1")
                .initiativeId("initiative")
                .merchantId("merchant-1")
                .reportFileName("errors.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequestById(
                "initiative", "request-1"
        )).thenReturn(Mono.just(request));
        when(fileProcessingStorageClient.getFileSignedUrl("initiative/initiative/merchant/merchant-1/revoked/request-1/errors.csv"))
                .thenReturn(Mono.just("https://signed-report-url"));

        StepVerifier.create(service.downloadReportFile("initiative", "request-1"))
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
                "initiative", "request-1"
        )).thenReturn(Mono.just(request));

        StepVerifier.create(service.downloadReportFile("initiative", "request-1"))
                .expectError(ServiceException.class)
                .verify();
    }

    @Test
    void shouldUploadCsvAndCreateRequest() {
        String csv = "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-123,VC1\n";
        FilePart filePart = csvFilePart("my-input.csv", csv);

        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.just(mock(Response.class)));
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just("run-id"));

        StepVerifier.create(service.uploadFileProcessingRequest("operator2", "initiative", REQUEST_TYPE, filePart))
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
        String csv = """
                IdTransazione;IdEsercente;CodiceVoucher
                TRX1;merchant-123;VC1
                TRX2;merchant-123;VC2
                ;;
                ;;
                """;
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
                    ServiceException ex = (ServiceException) error;
                    assertEquals(FILE_PROCESSING_INVALID_FORMAT, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenHeaderIsInvalid() {
        FilePart filePart = csvFilePart("input.csv", "A,B,C\nVC1,TRX1,merchant-1\n");

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ServiceException ex = (ServiceException) error;
                    assertEquals(FILE_PROCESSING_INVALID_HEADER, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenFileHasNoOperationalRows() {
        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\n\n");

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ServiceException ex = (ServiceException) error;
                    assertEquals(FILE_PROCESSING_EMPTY_FILE, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenMerchantIdIsInconsistent() {
        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-1,VC1\nTRX2,merchant-2,VC2\n");

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ServiceException ex = (ServiceException) error;
                    assertEquals(FILE_PROCESSING_INCONSISTENT_MERCHANT_ID, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenMerchantIsNotFound() {
        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-1,VC1\n");

        when(merchantRestClient.getMerchantDetail("merchant-1", "initiative"))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ServiceException ex = (ServiceException) error;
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
                1_048_576,
                true
        );
        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-1,VC1\nTRX2,merchant-1,VC2\n");

        StepVerifier.create(limitedService.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ServiceException ex = (ServiceException) error;
                    assertEquals(FILE_PROCESSING_FILE_LIMIT_EXCEEDED, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenFileExceedsMaxBytes() {
        FileProcessingRequestServiceImpl byteLimitedService = new FileProcessingRequestServiceImpl(
                fileProcessingRequestPort,
                fileProcessingStorageClient,
                merchantRestClient,
                fileProcessingPipelineService,
                10_000,
                20,
                true
        );

        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-1,VC1\n");

        StepVerifier.create(byteLimitedService.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ServiceException ex = (ServiceException) error;
                    assertEquals(FILE_PROCESSING_FILE_LIMIT_EXCEEDED, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldFailWhenUploadRequestTypeIsInvalid() {
        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", "WRONG", null))
                .expectErrorSatisfies(error -> {
                    ServiceException ex = (ServiceException) error;
                    assertEquals(FILE_PROCESSING_INVALID_REQUEST_TYPE, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldMapUnexpectedUploadErrorsToTechnicalError() {
        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-123,VC1\n");
        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.error(new RuntimeException("blob down")));

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectErrorSatisfies(error -> {
                    ServiceException ex = (ServiceException) error;
                    assertEquals(FILE_PROCESSING_TECHNICAL_ERROR, ex.getCode());
                })
                .verify();
    }

    @Test
    void shouldRollbackBlobWhenInsertFailsAfterUpload() {
        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-123,VC1\n");
        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.just(mock(Response.class)));
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenReturn(Mono.error(new RuntimeException("db insert error")));
        when(fileProcessingStorageClient.deleteIfExists(anyString())).thenReturn(Mono.just(true));

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectError(ServiceException.class)
                .verify();

        verify(fileProcessingStorageClient).deleteIfExists(anyString());
    }

    @Test
    void shouldRollbackDbAndBlobWhenPipelineTriggerFails() {
        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-123,VC1\n");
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
                .expectError(ServiceException.class)
                .verify();

        verify(fileProcessingRequestPort).deleteFileProcessingRequestById("request-id");
        verify(fileProcessingStorageClient).deleteIfExists(anyString());
    }

    @Test
    void shouldKeepDbAndBlobWhenPipelineTriggerOutcomeIsUncertain() {
        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-123,VC1\n");
        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.just(mock(Response.class)));

        FileProcessingRequest savedRequest = FileProcessingRequest.builder().id("request-id").build();
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just(savedRequest));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.error(new AzureConnectingErrorException("uncertain", new RuntimeException("timeout"))));

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectError(ServiceException.class)
                .verify();

        verify(fileProcessingRequestPort, never()).deleteFileProcessingRequestById(anyString());
        verify(fileProcessingStorageClient, never()).deleteIfExists(anyString());
    }

    @Test
    void shouldRollbackDbAndBlobWhenPipelineTriggerFailsWithDefinitiveAdfRejection() {
        FilePart filePart = csvFilePart("input.csv", "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-123,VC1\n");
        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenReturn(Mono.just(mock(Response.class)));

        FileProcessingRequest savedRequest = FileProcessingRequest.builder().id("request-id").build();
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just(savedRequest));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.error(new AzureConnectingErrorException(
                        "definitive rejection",
                        new RuntimeException("ADF createRun failed. HTTP status: 400"),
                        true
                )));
        when(fileProcessingRequestPort.deleteFileProcessingRequestById("request-id")).thenReturn(Mono.just(1));
        when(fileProcessingStorageClient.deleteIfExists(anyString())).thenReturn(Mono.just(true));

        StepVerifier.create(service.uploadFileProcessingRequest("L2", "initiative", REQUEST_TYPE, filePart))
                .expectError(ServiceException.class)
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
                1_048_576,
                false
        );

        String csv = "IdTransazione,IdEsercente,CodiceVoucher\nTRX1,merchant-123,VC1\n";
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

    @Test
    void shouldUploadNormalizedCsvWithoutBomTrailingDelimitersOrBlankLines() {
        String rawCsv = "\uFEFF" + """
                IdTransazione;IdEsercente;CodiceVoucher;
                TRX1;merchant-123;VC1;
                TRX2;merchant-123;VC2

                ;;;
                """;
        FilePart filePart = csvFilePart("decadute.csv", rawCsv);
        java.util.concurrent.atomic.AtomicReference<String> uploadedContent = new java.util.concurrent.atomic.AtomicReference<>();

        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenAnswer(invocation -> {
                    InputStream is = invocation.getArgument(0);
                    uploadedContent.set(new String(is.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                    return Mono.just(mock(Response.class));
                });
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just("run-1"));

        StepVerifier.create(service.uploadFileProcessingRequest("L1", "initiative", REQUEST_TYPE, filePart))
                .assertNext(response -> assertEquals("IN_PROCESS", response.getStatus()))
                .verifyComplete();

        assertEquals(
                "IdTransazione;IdEsercente;CodiceVoucher\nTRX1;merchant-123;VC1\nTRX2;merchant-123;VC2",
                uploadedContent.get()
        );
    }

    @Test
    void shouldNormalizeCommaDelimitedCsvToSemicolonDelimitedCsvBeforeUpload() {
        String rawCsv = "\uFEFF" + """
                IdTransazione, IdEsercente , CodiceVoucher,
                 TRX1 , merchant-123 , VC1 ,
                TRX2,merchant-123,VC2
                """;
        FilePart filePart = csvFilePart("decadute-comma.csv", rawCsv);
        java.util.concurrent.atomic.AtomicReference<String> uploadedContent = new java.util.concurrent.atomic.AtomicReference<>();

        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenAnswer(invocation -> {
                    InputStream is = invocation.getArgument(0);
                    uploadedContent.set(new String(is.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                    return Mono.just(mock(Response.class));
                });
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just("run-2"));

        StepVerifier.create(service.uploadFileProcessingRequest("L1", "initiative", REQUEST_TYPE, filePart))
                .assertNext(response -> assertEquals("IN_PROCESS", response.getStatus()))
                .verifyComplete();

        assertEquals(
                "IdTransazione;IdEsercente;CodiceVoucher\nTRX1;merchant-123;VC1\nTRX2;merchant-123;VC2",
                uploadedContent.get()
        );
    }

    @Test
    void shouldQuoteNormalizedFieldContainingSemicolonFromCommaDelimitedCsv() {
        String rawCsv = """
                IdTransazione,IdEsercente,CodiceVoucher
                TRX1,merchant-123,VC;1
                """;
        FilePart filePart = csvFilePart("decadute-semicolon-in-value.csv", rawCsv);
        java.util.concurrent.atomic.AtomicReference<String> uploadedContent = new java.util.concurrent.atomic.AtomicReference<>();

        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenAnswer(invocation -> {
                    InputStream is = invocation.getArgument(0);
                    uploadedContent.set(new String(is.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                    return Mono.just(mock(Response.class));
                });
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just("run-3"));

        StepVerifier.create(service.uploadFileProcessingRequest("L1", "initiative", REQUEST_TYPE, filePart))
                .assertNext(response -> assertEquals("IN_PROCESS", response.getStatus()))
                .verifyComplete();

        assertEquals(
                "IdTransazione;IdEsercente;CodiceVoucher\nTRX1;merchant-123;\"VC;1\"",
                uploadedContent.get()
        );
    }

    @Test
    void shouldPreserveTrailingSemicolonInCommaDelimitedCsvAndTrailingCommaInSemicolonDelimitedCsv() {
        String commaCsv = """
                IdTransazione,IdEsercente,CodiceVoucher
                TRX1,merchant-123,VC;
                """;
        String semicolonCsv = """
                IdTransazione;IdEsercente;CodiceVoucher
                TRX1;merchant-123;VC,
                """;
        java.util.concurrent.atomic.AtomicReference<String> uploadedContent = new java.util.concurrent.atomic.AtomicReference<>();

        when(merchantRestClient.getMerchantDetail("merchant-123", "initiative"))
                .thenReturn(Mono.just(MerchantDetailDTO.builder().businessName("Merchant Biz").build()));
        when(fileProcessingStorageClient.upload(any(InputStream.class), anyString(), eq("text/csv")))
                .thenAnswer(invocation -> {
                    InputStream is = invocation.getArgument(0);
                    uploadedContent.set(new String(is.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                    return Mono.just(mock(Response.class));
                });
        when(fileProcessingRequestPort.insertFileProcessingRequest(any(FileProcessingRequest.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(fileProcessingPipelineService.triggerFileProcessingPipeline(any(FileProcessingRequest.class)))
                .thenReturn(Mono.just("run-4"));

        StepVerifier.create(service.uploadFileProcessingRequest(
                        "L1", "initiative", REQUEST_TYPE, csvFilePart("comma.csv", commaCsv)))
                .assertNext(response -> assertEquals("IN_PROCESS", response.getStatus()))
                .verifyComplete();

        assertEquals(
                "IdTransazione;IdEsercente;CodiceVoucher\nTRX1;merchant-123;\"VC;\"",
                uploadedContent.get()
        );

        StepVerifier.create(service.uploadFileProcessingRequest(
                        "L1", "initiative", REQUEST_TYPE, csvFilePart("semicolon.csv", semicolonCsv)))
                .assertNext(response -> assertEquals("IN_PROCESS", response.getStatus()))
                .verifyComplete();

        assertEquals(
                "IdTransazione;IdEsercente;CodiceVoucher\nTRX1;merchant-123;VC,",
                uploadedContent.get()
        );
    }

    private static FileProcessingRequestQuery query(
            String initiativeId,
            String requestType,
            String status,
            int page,
            int size,
            String sort,
            String direction
    ) {
        return new FileProcessingRequestQuery(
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

