package it.gov.pagopa.idpay.transactions.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.connector.rest.MerchantRestClient;
import it.gov.pagopa.idpay.transactions.connector.rest.dto.MerchantDetailDTO;
import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsRequest;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchStatus;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.model.RewardBatch;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import it.gov.pagopa.idpay.transactions.persistence.port.RewardBatchLifecyclePort;
import java.time.LocalDateTime;
import java.time.Month;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
class RefundExportInternalServiceImplTest {

    private static final String INITIATIVE_ID = "69e0fa95e21efa516c7b8dec";

    @Mock
    private RewardBatchLifecyclePort rewardBatchLifecyclePort;
    @Mock
    private RefundExportPersistencePort refundExportPersistencePort;
    @Mock
    private MerchantRestClient merchantRestClient;

    @InjectMocks
    private RefundExportInternalServiceImpl service;

    @Test
    void prepareReturnsEmptyWhenNoDeliverableBatches() {
        when(rewardBatchLifecyclePort.findDeliverableBatches(eq(INITIATIVE_ID), any()))
                .thenReturn(Flux.empty());

        StepVerifier.create(service.prepare(INITIATIVE_ID, new PrepareRefundExportsRequest(900)))
                .assertNext(response -> {
                    assertEquals(List.of(), response.distinctMerchants());
                    assertEquals(List.of(), response.chunks());
                })
                .verifyComplete();

        verifyNoInteractions(merchantRestClient, refundExportPersistencePort);
    }

    @Test
    void preparePartitionsIntoChunksAndAssignsDischargeNumbers() {
        RewardBatch b1 = batch("batch-1", "m-1", 1000L, "Fallback 1");
        RewardBatch b2 = batch("batch-2", "m-2", 2500L, "Fallback 2");
        RewardBatch b3 = batch("batch-3", "m-1", 500L, "Fallback 1");

        when(rewardBatchLifecyclePort.findDeliverableBatches(eq(INITIATIVE_ID), any()))
                .thenReturn(Flux.just(b1, b2, b3));
        when(merchantRestClient.getMerchantDetail("m-1", INITIATIVE_ID))
                .thenReturn(Mono.just(MerchantDetailDTO.builder()
                        .fiscalCode("02180760965")
                        .vatNumber("02180760965")
                        .businessName("MEDIAMARKET SPA")
                        .iban("it61 b054 2811 1010 0000 0123 456")
                        .build()));
        when(merchantRestClient.getMerchantDetail("m-2", INITIATIVE_ID))
                .thenReturn(Mono.just(MerchantDetailDTO.builder()
                        .fiscalCode("01112223334")
                        .vatNumber("01112223334")
                        .businessName("")
                        .iban("IT60X0542811101000000123456")
                        .build()));
        when(refundExportPersistencePort.nextDischargeNumber())
                .thenReturn(Mono.just(101), Mono.just(102));

        StepVerifier.create(service.prepare(INITIATIVE_ID, new PrepareRefundExportsRequest(2)))
                .assertNext(response -> {
                    assertEquals(2, response.distinctMerchants().size());
                    assertEquals(2, response.chunks().size());

                    var chunk1 = response.chunks().get(0);
                    assertEquals(101, chunk1.numeroScarico());
                    assertEquals(2L, chunk1.numberOfBatches());
                    assertEquals(3500L, chunk1.refundAmountCents());
                    assertEquals(List.of("batch-1", "batch-2"), chunk1.batchIds());
                    assertEquals(1, chunk1.batches().get(0).progressivo());
                    assertEquals(2, chunk1.batches().get(0).numeroPagamentiAttesi());
                    assertEquals("IT61B0542811101000000123456", chunk1.batches().get(0).ibanIT());
                    assertEquals(2, chunk1.batches().get(1).progressivo());
                    assertEquals("Fallback 2", chunk1.batches().get(1).businessName());

                    var chunk2 = response.chunks().get(1);
                    assertNotNull(chunk1.exportId());
                    assertNotNull(chunk2.exportId());
                    assertEquals(102, chunk2.numeroScarico());
                    assertEquals(1L, chunk2.numberOfBatches());
                    assertEquals(500L, chunk2.refundAmountCents());
                    assertEquals(List.of("batch-3"), chunk2.batchIds());
                    assertEquals(1, chunk2.batches().get(0).progressivo());
                    assertEquals(1, chunk2.batches().get(0).numeroPagamentiAttesi());
                })
                .verifyComplete();
    }

    @Test
    void prepareRejectsInvalidMaxRowsPerFileAndBlankInitiative() {
        StepVerifier.create(service.prepare(" ", null))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.BAD_REQUEST, ex.getHttpStatus());
                })
                .verify();

        StepVerifier.create(service.prepare(INITIATIVE_ID, new PrepareRefundExportsRequest(901)))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.BAD_REQUEST, ex.getHttpStatus());
                })
                .verify();

        StepVerifier.create(service.prepare(INITIATIVE_ID, new PrepareRefundExportsRequest(0)))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.BAD_REQUEST, ex.getHttpStatus());
                })
                .verify();

        verifyNoInteractions(rewardBatchLifecyclePort, merchantRestClient, refundExportPersistencePort);
    }

    @Test
    void prepareFailsWhenMerchantDetailMissing() {
        RewardBatch b1 = batch("batch-1", "m-missing", 1000L, "Missing");
        when(rewardBatchLifecyclePort.findDeliverableBatches(eq(INITIATIVE_ID), any()))
                .thenReturn(Flux.just(b1));
        when(merchantRestClient.getMerchantDetail("m-missing", INITIATIVE_ID))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.prepare(INITIATIVE_ID, null))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.NOT_FOUND, ex.getHttpStatus());
                })
                .verify();
    }

    @Test
    void completePersistsExportAndTransitionsBatches() {
        LocalDateTime now = LocalDateTime.of(2026, Month.DECEMBER, 17, 10, 0);
        RefundExport saved = RefundExport.builder()
                .id("exp-1")
                .status(RefundExportStatus.NOT_DOWNLOADED)
                .fileName("E56_20261217_0000101.txt")
                .creationDate(now)
                .firstDownloadDate(null)
                .numberOfBatches(2L)
                .refundAmountCents(3500L)
                .initiativeId(INITIATIVE_ID)
                .progressive(101)
                .build();

        when(refundExportPersistencePort.completeExportAndTransitionBatches(any(), anyList()))
                .thenReturn(Mono.just(saved));

        var request = new CompleteRefundExportRequest(
                101,
                " E56_20261217_0000101.txt ",
                "initiative/69e0fa95e21efa516c7b8dec/refund-exports/8b4c29a6-139a-4f4b-9a9d-bd1f31924c19/E56_20261217_0000101.txt",
                2L,
                3500L,
                List.of("batch-1", "batch-2"),
                "8b4c29a6-139a-4f4b-9a9d-bd1f31924c19"
        );

        StepVerifier.create(service.complete(INITIATIVE_ID, request))
                .assertNext(response -> {
                    assertEquals("exp-1", response.exportId());
                    assertEquals(RefundExportStatus.NOT_DOWNLOADED, response.status());
                    assertEquals(101, response.numeroScarico());
                    assertEquals("E56_20261217_0000101.txt", response.fileName());
                    assertEquals(2L, response.numberOfBatches());
                    assertEquals(3500L, response.refundAmountCents());
                    assertEquals(now, response.creationDate());
                })
                .verifyComplete();

        ArgumentCaptor<RefundExport> exportCaptor = ArgumentCaptor.forClass(RefundExport.class);
        verify(refundExportPersistencePort).completeExportAndTransitionBatches(
                exportCaptor.capture(),
                eq(List.of("batch-1", "batch-2"))
        );
        assertEquals(RefundExportStatus.NOT_DOWNLOADED, exportCaptor.getValue().getStatus());
        assertNull(exportCaptor.getValue().getFirstDownloadDate());
        assertEquals("E56_20261217_0000101.txt", exportCaptor.getValue().getFileName());
        assertEquals(101, exportCaptor.getValue().getProgressive());
    }

    @Test
    void completePersistsExportWithProvidedExportIdAndValidatesBlobPath() {
        LocalDateTime now = LocalDateTime.of(2026, Month.DECEMBER, 17, 10, 0);
        String explicitExportId = "8b4c29a6-139a-4f4b-9a9d-bd1f31924c19";
        String expectedBlobPath = "initiative/" + INITIATIVE_ID + "/refund-exports/"
                + explicitExportId + "/E56_20261217_0000101.txt";
        RefundExport saved = RefundExport.builder()
                .id(explicitExportId)
                .status(RefundExportStatus.NOT_DOWNLOADED)
                .fileName("E56_20261217_0000101.txt")
                .creationDate(now)
                .firstDownloadDate(null)
                .numberOfBatches(2L)
                .refundAmountCents(3500L)
                .initiativeId(INITIATIVE_ID)
                .progressive(101)
                .build();

        when(refundExportPersistencePort.completeExportAndTransitionBatches(any(), anyList()))
                .thenReturn(Mono.just(saved));

        var request = new CompleteRefundExportRequest(
                101,
                "E56_20261217_0000101.txt",
                expectedBlobPath,
                2L,
                3500L,
                List.of("batch-1", "batch-2"),
                explicitExportId
        );

        StepVerifier.create(service.complete(INITIATIVE_ID, request))
                .assertNext(response -> assertEquals(explicitExportId, response.exportId()))
                .verifyComplete();

        ArgumentCaptor<RefundExport> exportCaptor = ArgumentCaptor.forClass(RefundExport.class);
        verify(refundExportPersistencePort).completeExportAndTransitionBatches(
                exportCaptor.capture(),
                eq(List.of("batch-1", "batch-2"))
        );
        assertEquals(explicitExportId, exportCaptor.getValue().getId());
    }

    @Test
    void completeRejectsInvalidExportIdOrMismatchedBlobPath() {
        var missingUuid = new CompleteRefundExportRequest(
                101, "file.txt", null, 1L, 1000L, List.of("b1"));
        StepVerifier.create(service.complete(INITIATIVE_ID, missingUuid))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.BAD_REQUEST, ex.getHttpStatus());
                })
                .verify();

        var invalidUuid = new CompleteRefundExportRequest(
                101, "file.txt", null, 1L, 1000L, List.of("b1"), "not-a-uuid");
        StepVerifier.create(service.complete(INITIATIVE_ID, invalidUuid))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.BAD_REQUEST, ex.getHttpStatus());
                })
                .verify();

        var uppercaseUuid = new CompleteRefundExportRequest(
                101, "file.txt", null, 1L, 1000L, List.of("b1"), "8B4C29A6-139A-4F4B-9A9D-BD1F31924C19");
        StepVerifier.create(service.complete(INITIATIVE_ID, uppercaseUuid))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.BAD_REQUEST, ex.getHttpStatus());
                })
                .verify();

        var wrongBlobPath = new CompleteRefundExportRequest(
                101,
                "file.txt",
                "initiative/" + INITIATIVE_ID + "/igrue/file.txt",
                1L,
                1000L,
                List.of("b1"),
                "8b4c29a6-139a-4f4b-9a9d-bd1f31924c19"
        );
        StepVerifier.create(service.complete(INITIATIVE_ID, wrongBlobPath))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.BAD_REQUEST, ex.getHttpStatus());
                })
                .verify();

        verifyNoInteractions(refundExportPersistencePort);
    }

    @Test
    void completeRejectsMismatchedOrDuplicateBatches() {
        var mismatch = new CompleteRefundExportRequest(101, "file.txt", null, 2L, 1000L, List.of("b1"));
        StepVerifier.create(service.complete(INITIATIVE_ID, mismatch))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.BAD_REQUEST, ex.getHttpStatus());
                })
                .verify();

        var duplicates = new CompleteRefundExportRequest(101, "file.txt", null, 2L, 1000L, List.of("b1", "b1"));
        StepVerifier.create(service.complete(INITIATIVE_ID, duplicates))
                .expectErrorSatisfies(error -> {
                    ClientExceptionWithBody ex = assertInstanceOf(ClientExceptionWithBody.class, error);
                    assertEquals(HttpStatus.BAD_REQUEST, ex.getHttpStatus());
                })
                .verify();

        verifyNoInteractions(refundExportPersistencePort);
    }

    private static RewardBatch batch(String id, String merchantId, long approvedAmountCents, String businessName) {
        RewardBatch batch = new RewardBatch();
        batch.setId(id);
        batch.setInitiativeId(INITIATIVE_ID);
        batch.setMerchantId(merchantId);
        batch.setStatus(RewardBatchStatus.APPROVED);
        batch.setApprovedAmountCents(approvedAmountCents);
        batch.setBusinessName(businessName);
        return batch;
    }
}

