package it.gov.pagopa.idpay.transactions.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import it.gov.pagopa.idpay.transactions.storage.RefundExportBlobService;
import java.time.LocalDateTime;
import java.time.Month;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
class RefundExportServiceImplTest {

    private static final String INITIATIVE_ID = "initiative1";

    @Mock
    private RefundExportPersistencePort refundExportPersistencePort;

    @Mock
    private RefundExportBlobService refundExportBlobService;

    @InjectMocks
    private RefundExportServiceImpl service;
  
    private static final String EXPORT_ID = "export1";
    private static final String BLOB_PATH = "initiative/initiative1/refund-exports/export1/121226-141226.csv";
    private static final String SIGNED_URL = "https://storage/" + BLOB_PATH + "?sas";

    private static RefundExport notDownloadedExport() {
        return RefundExport.builder()
                .id(EXPORT_ID)
                .initiativeId(INITIATIVE_ID)
                .fileName("121226-141226.csv")
                .status(RefundExportStatus.NOT_DOWNLOADED)
                .build();
    }

    @ParameterizedTest
    @CsvSource({"operator1,L1", "operator2,L2", "operator3,L3", "OPERATOR3,L3"})
    void downloadRefundExport_FirstDownloadByOperator_UpdatesExport(String role, RewardBatchAssignee level) {
        when(refundExportPersistencePort.findByIdAndInitiativeId(EXPORT_ID, INITIATIVE_ID))
                .thenReturn(Mono.just(notDownloadedExport()));
        when(refundExportBlobService.getFileSignedUrl(BLOB_PATH)).thenReturn(Mono.just(SIGNED_URL));
        when(refundExportPersistencePort.registerFirstDownload(eq(EXPORT_ID), eq(INITIATIVE_ID), eq(level), any(LocalDateTime.class)))
                .thenAnswer(invocation -> {
                    RefundExport persisted = notDownloadedExport();
                    persisted.setStatus(RefundExportStatus.DOWNLOADED);
                    persisted.setOperatorLevel(invocation.getArgument(2));
                    persisted.setFirstDownloadDate(invocation.getArgument(3));
                    return Mono.just(persisted);
                });

        StepVerifier.create(service.downloadRefundExport(INITIATIVE_ID, EXPORT_ID, role))
                .assertNext(response -> {
                    assertEquals(SIGNED_URL, response.getUrl());
                    assertEquals(RefundExportStatus.DOWNLOADED, response.getStatus());
                    assertNotNull(response.getFirstDownloadDate());
                })
                .verifyComplete();

        verify(refundExportPersistencePort).registerFirstDownload(eq(EXPORT_ID), eq(INITIATIVE_ID), eq(level), any(LocalDateTime.class));
    }

    @Test
    void downloadRefundExport_ConcurrentFirstDownload_ReturnsValuesPersistedByOtherRequest() {
        LocalDateTime otherDownload = LocalDateTime.of(2026, Month.DECEMBER, 15, 15, 40);
        RefundExport persisted = notDownloadedExport();
        persisted.setStatus(RefundExportStatus.DOWNLOADED);
        persisted.setOperatorLevel(RewardBatchAssignee.L1);
        persisted.setFirstDownloadDate(otherDownload);

        when(refundExportPersistencePort.findByIdAndInitiativeId(EXPORT_ID, INITIATIVE_ID))
                .thenReturn(Mono.just(notDownloadedExport()));
        when(refundExportBlobService.getFileSignedUrl(BLOB_PATH)).thenReturn(Mono.just(SIGNED_URL));
        when(refundExportPersistencePort.registerFirstDownload(eq(EXPORT_ID), eq(INITIATIVE_ID), eq(RewardBatchAssignee.L2), any(LocalDateTime.class)))
                .thenReturn(Mono.just(persisted));

        StepVerifier.create(service.downloadRefundExport(INITIATIVE_ID, EXPORT_ID, "operator2"))
                .assertNext(response -> {
                    assertEquals(RefundExportStatus.DOWNLOADED, response.getStatus());
                    assertEquals(otherDownload, response.getFirstDownloadDate());
                })
                .verifyComplete();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "operator", "support", "admin"})
    void downloadRefundExport_FirstDownloadByOtherRole_DoesNotUpdateExport(String role) {
        when(refundExportPersistencePort.findByIdAndInitiativeId(EXPORT_ID, INITIATIVE_ID))
                .thenReturn(Mono.just(notDownloadedExport()));
        when(refundExportBlobService.getFileSignedUrl(BLOB_PATH)).thenReturn(Mono.just(SIGNED_URL));

        StepVerifier.create(service.downloadRefundExport(INITIATIVE_ID, EXPORT_ID, role))
                .assertNext(response -> {
                    assertEquals(SIGNED_URL, response.getUrl());
                    assertEquals(RefundExportStatus.NOT_DOWNLOADED, response.getStatus());
                    assertNull(response.getFirstDownloadDate());
                })
                .verifyComplete();

        verify(refundExportPersistencePort, never()).registerFirstDownload(any(), any(), any(), any());
    }

    @Test
    void downloadRefundExport_AlreadyDownloaded_KeepsFirstDownloadData() {
        LocalDateTime firstDownload = LocalDateTime.of(2026, Month.DECEMBER, 15, 15, 40);
        RefundExport downloaded = notDownloadedExport();
        downloaded.setStatus(RefundExportStatus.DOWNLOADED);
        downloaded.setOperatorLevel(RewardBatchAssignee.L1);
        downloaded.setFirstDownloadDate(firstDownload);

        when(refundExportPersistencePort.findByIdAndInitiativeId(EXPORT_ID, INITIATIVE_ID))
                .thenReturn(Mono.just(downloaded));
        when(refundExportBlobService.getFileSignedUrl(BLOB_PATH)).thenReturn(Mono.just(SIGNED_URL));

        StepVerifier.create(service.downloadRefundExport(INITIATIVE_ID, EXPORT_ID, "operator3"))
                .assertNext(response -> {
                    assertEquals(SIGNED_URL, response.getUrl());
                    assertEquals(RefundExportStatus.DOWNLOADED, response.getStatus());
                    assertEquals(firstDownload, response.getFirstDownloadDate());
                })
                .verifyComplete();

        verify(refundExportPersistencePort, never()).registerFirstDownload(any(), any(), any(), any());
        assertEquals(RewardBatchAssignee.L1, downloaded.getOperatorLevel());
    }

    @Test
    void downloadRefundExport_NotFound_ThrowsNotFound() {
        when(refundExportPersistencePort.findByIdAndInitiativeId(EXPORT_ID, INITIATIVE_ID))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.downloadRefundExport(INITIATIVE_ID, EXPORT_ID, "operator1"))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(HttpStatus.NOT_FOUND, ex.getHttpStatus());
                    assertEquals("REFUND_EXPORT_NOT_FOUND", ex.getCode());
                })
                .verify();

        verifyNoInteractions(refundExportBlobService);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = " ")
    void downloadRefundExport_MissingFileName_ThrowsInternalServerError(String fileName) {
        RefundExport export = notDownloadedExport();
        export.setFileName(fileName);
        when(refundExportPersistencePort.findByIdAndInitiativeId(EXPORT_ID, INITIATIVE_ID))
                .thenReturn(Mono.just(export));

        StepVerifier.create(service.downloadRefundExport(INITIATIVE_ID, EXPORT_ID, "operator1"))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = (ClientExceptionWithBody) error;
                    assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, ex.getHttpStatus());
                    assertEquals("REFUND_EXPORT_MISSING_FILENAME", ex.getCode());
                })
                .verify();

        verify(refundExportPersistencePort, never()).registerFirstDownload(any(), any(), any(), any());
        verifyNoInteractions(refundExportBlobService);
    }

    @Test
    void downloadRefundExport_BlobFails_PropagatesErrorAndDoesNotRegisterDownload() {
        when(refundExportPersistencePort.findByIdAndInitiativeId(EXPORT_ID, INITIATIVE_ID))
                .thenReturn(Mono.just(notDownloadedExport()));
        when(refundExportBlobService.getFileSignedUrl(BLOB_PATH))
                .thenReturn(Mono.error(new IllegalStateException("blob error")));

        StepVerifier.create(service.downloadRefundExport(INITIATIVE_ID, EXPORT_ID, "operator1"))
                .expectError(IllegalStateException.class)
                .verify();

        verify(refundExportPersistencePort, never()).registerFirstDownload(any(), any(), any(), any());
        verify(refundExportPersistencePort, never()).save(any());
    }

    @Test
    void downloadRefundExport_BlobFails_PropagatesError() {
        when(refundExportPersistencePort.findByIdAndInitiativeId(EXPORT_ID, INITIATIVE_ID))
                .thenReturn(Mono.just(notDownloadedExport()));
        when(refundExportBlobService.getFileSignedUrl(BLOB_PATH))
                .thenReturn(Mono.error(new IllegalStateException("blob error")));

        StepVerifier.create(service.downloadRefundExport(INITIATIVE_ID, EXPORT_ID, "support"))
                .expectError(IllegalStateException.class)
                .verify();
    }

    @Test
    void getRefundExports_ReturnsPageSortedByCreationDateDesc() {
        RefundExport first = RefundExport.builder().id("e1").status(RefundExportStatus.NOT_DOWNLOADED).build();
        RefundExport second = RefundExport.builder().id("e2").status(RefundExportStatus.DOWNLOADED).build();

        when(refundExportPersistencePort.findByInitiativeId(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Flux.just(first, second));
        when(refundExportPersistencePort.countByInitiativeId(INITIATIVE_ID)).thenReturn(Mono.just(12L));

        StepVerifier.create(service.getRefundExports(INITIATIVE_ID, PageRequest.of(1, 2)))
                .assertNext(page -> {
                    assertEquals(List.of(first, second), page.getContent());
                    assertEquals(1, page.getNumber());
                    assertEquals(2, page.getSize());
                    assertEquals(12L, page.getTotalElements());
                    assertEquals(6, page.getTotalPages());
                })
                .verifyComplete();

        ArgumentCaptor<Pageable> captor = ArgumentCaptor.forClass(Pageable.class);
        verify(refundExportPersistencePort).findByInitiativeId(eq(INITIATIVE_ID), captor.capture());
        assertEquals(1, captor.getValue().getPageNumber());
        assertEquals(2, captor.getValue().getPageSize());
        assertEquals(Sort.by(Sort.Direction.DESC, "creationDate"), captor.getValue().getSort());
    }

    @Test
    void getRefundExports_IgnoresClientSort() {
        when(refundExportPersistencePort.findByInitiativeId(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Flux.empty());
        when(refundExportPersistencePort.countByInitiativeId(INITIATIVE_ID)).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getRefundExports(INITIATIVE_ID,
                        PageRequest.of(0, 10, Sort.by(Sort.Direction.ASC, "fileName"))))
                .assertNext(page -> assertEquals(Sort.by(Sort.Direction.DESC, "creationDate"), page.getPageable().getSort()))
                .verifyComplete();

        ArgumentCaptor<Pageable> captor = ArgumentCaptor.forClass(Pageable.class);
        verify(refundExportPersistencePort).findByInitiativeId(eq(INITIATIVE_ID), captor.capture());
        assertEquals(Sort.by(Sort.Direction.DESC, "creationDate"), captor.getValue().getSort());
    }

    @Test
    void getRefundExports_NoResults_ReturnsEmptyPage() {
        when(refundExportPersistencePort.findByInitiativeId(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Flux.empty());
        when(refundExportPersistencePort.countByInitiativeId(INITIATIVE_ID)).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getRefundExports(INITIATIVE_ID, PageRequest.of(0, 10)))
                .assertNext(page -> {
                    assertEquals(0, page.getContent().size());
                    assertEquals(0L, page.getTotalElements());
                    assertEquals(0, page.getTotalPages());
                })
                .verifyComplete();
    }

    @Test
    void getRefundExports_PersistenceFails_PropagatesError() {
        when(refundExportPersistencePort.findByInitiativeId(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Flux.error(new IllegalStateException("db error")));
        when(refundExportPersistencePort.countByInitiativeId(INITIATIVE_ID)).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getRefundExports(INITIATIVE_ID, PageRequest.of(0, 10)))
                .expectErrorMatches(error -> error instanceof IllegalStateException
                        && "db error".equals(error.getMessage()))
                .verify();
    }
}
