package it.gov.pagopa.idpay.transactions.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.csrf;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.mockUser;

import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportResponse;
import it.gov.pagopa.idpay.transactions.dto.refundexport.DistinctMerchantDTO;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsResponse;
import it.gov.pagopa.idpay.transactions.dto.refundexport.RefundExportBatchItemDTO;
import it.gov.pagopa.idpay.transactions.dto.refundexport.RefundExportChunkDTO;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.service.RefundExportInternalService;
import java.time.LocalDateTime;
import java.time.Month;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.cache.CacheManager;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

@WebFluxTest(controllers = RefundExportInternalControllerImpl.class)
class RefundExportInternalControllerImplTest {

    private static final String INITIATIVE_ID = "69e0fa95e21efa516c7b8dec";

    @Autowired
    private WebTestClient webClient;

    @MockitoBean
    private RefundExportInternalService refundExportInternalService;

    @MockitoBean
    private CacheManager cacheManager;

    @Test
    void prepareRefundExportsReturnsChunks() {
        PrepareRefundExportsResponse response = new PrepareRefundExportsResponse(
                List.of(new DistinctMerchantDTO("m-1", "02180760965", "02180760965")),
                List.of(new RefundExportChunkDTO(
                        "exp-1",
                        1,
                        1L,
                        15000L,
                        List.of("batch-1"),
                        List.of(new RefundExportBatchItemDTO(
                                INITIATIVE_ID, "batch-1", "m-1", "02180760965", "02180760965",
                                "MEDIAMARKET SPA", "IT61B0542811101000000123456", 15000L, 1, 1
                        ))
                ))
        );
        when(refundExportInternalService.prepare(eq(INITIATIVE_ID), any())).thenReturn(Mono.just(response));

        webClient.mutateWith(csrf()).mutateWith(mockUser())
                .post()
                .uri("/idpay/merchant/portal/internal/initiatives/{initiativeId}/refund-exports/prepare", INITIATIVE_ID)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new PrepareRefundExportsRequest(900))
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.chunks[0].numeroScarico").isEqualTo(1)
                .jsonPath("$.chunks[0].batchIds[0]").isEqualTo("batch-1");

        verify(refundExportInternalService).prepare(INITIATIVE_ID, new PrepareRefundExportsRequest(900));
    }

    @Test
    void prepareRefundExportsAllowsEmptyBody() {
        when(refundExportInternalService.prepare(INITIATIVE_ID, null))
                .thenReturn(Mono.just(new PrepareRefundExportsResponse(List.of(), List.of())));

        webClient.mutateWith(csrf()).mutateWith(mockUser())
                .post()
                .uri("/idpay/merchant/portal/internal/initiatives/{initiativeId}/refund-exports/prepare", INITIATIVE_ID)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.chunks").isEmpty();

        verify(refundExportInternalService).prepare(INITIATIVE_ID, null);
    }

    @Test
    void completeRefundExportReturnsSavedResponse() {
        CompleteRefundExportResponse response = new CompleteRefundExportResponse(
                "exp-1",
                RefundExportStatus.NOT_DOWNLOADED,
                1,
                "E56_20261217_0000001.txt",
                1L,
                15000L,
                LocalDateTime.of(2026, Month.DECEMBER, 17, 10, 0)
        );
        when(refundExportInternalService.complete(eq(INITIATIVE_ID), any())).thenReturn(Mono.just(response));

        CompleteRefundExportRequest request = new CompleteRefundExportRequest(
                1,
                "E56_20261217_0000001.txt",
                "initiative/69e0fa95e21efa516c7b8dec/refund-exports/8b4c29a6-139a-4f4b-9a9d-bd1f31924c19/E56_20261217_0000001.txt",
                1L,
                15000L,
                List.of("batch-1"),
                "8b4c29a6-139a-4f4b-9a9d-bd1f31924c19"
        );

        webClient.mutateWith(csrf()).mutateWith(mockUser())
                .post()
                .uri("/idpay/merchant/portal/internal/initiatives/{initiativeId}/refund-exports/complete", INITIATIVE_ID)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.exportId").isEqualTo("exp-1")
                .jsonPath("$.status").isEqualTo("NOT_DOWNLOADED")
                .jsonPath("$.numeroScarico").isEqualTo(1);
    }

    @Test
    void completeRefundExportRejectsInvalidPayload() {
        CompleteRefundExportRequest invalid = new CompleteRefundExportRequest(
                0,
                "",
                null,
                0L,
                0L,
                List.of()
        );

        webClient.mutateWith(csrf()).mutateWith(mockUser())
                .post()
                .uri("/idpay/merchant/portal/internal/initiatives/{initiativeId}/refund-exports/complete", INITIATIVE_ID)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(invalid)
                .exchange()
                .expectStatus().is5xxServerError();

        verifyNoInteractions(refundExportInternalService);
    }

    @Test
    void completeRefundExportMapsServiceBadRequest() {
        when(refundExportInternalService.complete(eq(INITIATIVE_ID), any()))
                .thenReturn(Mono.error(new it.gov.pagopa.common.web.exception.ClientExceptionWithBody(
                        org.springframework.http.HttpStatus.BAD_REQUEST,
                        "REWARD_BATCH_INVALID_REQUEST",
                        "batchIds must be distinct"
                )));

        CompleteRefundExportRequest request = new CompleteRefundExportRequest(
                1,
                "E56_20261217_0000001.txt",
                null,
                1L,
                15000L,
                List.of("batch-1"),
                "8b4c29a6-139a-4f4b-9a9d-bd1f31924c19"
        );

        webClient.mutateWith(csrf()).mutateWith(mockUser())
                .post()
                .uri("/idpay/merchant/portal/internal/initiatives/{initiativeId}/refund-exports/complete", INITIATIVE_ID)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest();
    }
}

