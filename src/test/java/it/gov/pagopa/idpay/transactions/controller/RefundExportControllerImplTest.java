package it.gov.pagopa.idpay.transactions.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.csrf;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.mockUser;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.dto.DownloadRefundExportResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.RefundExportDTO;
import it.gov.pagopa.idpay.transactions.dto.RefundExportListDTO;
import it.gov.pagopa.idpay.transactions.dto.mapper.RefundExportMapper;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.service.RefundExportService;
import java.time.LocalDateTime;
import java.time.Month;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.cache.CacheManager;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

@WebFluxTest(controllers = RefundExportControllerImpl.class)
class RefundExportControllerImplTest {

    private static final String INITIATIVE_ID = "68dd003ccce8c534d1da22bc";
    private static final String URI = "/idpay/merchant/portal/initiatives/{initiativeId}/refund-exports";
    private static final String DOWNLOAD_URI = URI + "/{exportId}/export-file/download";

    @Autowired
    private WebTestClient webClient;

    @MockitoBean
    private RefundExportService refundExportService;

    @MockitoBean
    private RefundExportMapper refundExportMapper;

    @MockitoBean
    CacheManager cacheManager;

    @Test
    void getRefundExports_ReturnsRefundExports_Success() {
        RefundExport refundExport = RefundExport.builder()
                .id("export1")
                .status(RefundExportStatus.NOT_DOWNLOADED)
                .initiativeId(INITIATIVE_ID)
                .build();
        Page<RefundExport> servicePage = new PageImpl<>(List.of(refundExport), PageRequest.of(0, 10), 1);

        RefundExportDTO dto = RefundExportDTO.builder()
                .id("export1")
                .status(RefundExportStatus.NOT_DOWNLOADED)
                .fileName("121226-141226")
                .creationDate(LocalDateTime.of(2026, Month.DECEMBER, 15, 15, 34))
                .numberOfBatches(223L)
                .refundAmountCents(225078900L)
                .initiativeId(INITIATIVE_ID)
                .progressive(0)
                .build();
        RefundExportListDTO listDTO = RefundExportListDTO.builder()
                .refundExports(List.of(dto))
                .page(0)
                .size(10)
                .totalElements(1)
                .totalPages(1)
                .build();

        when(refundExportService.getRefundExports(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Mono.just(servicePage));
        when(refundExportMapper.toListDTO(servicePage)).thenReturn(listDTO);

        webClient.mutateWith(mockUser()).mutateWith(csrf()).get()
                .uri(uriBuilder -> uriBuilder.path(URI)
                        .queryParam("page", 0)
                        .queryParam("size", 10)
                        .build(INITIATIVE_ID))
                .exchange()
                .expectStatus().isOk()
                .expectBody(RefundExportListDTO.class)
                .value(response -> {
                    assertNotNull(response);
                    assertEquals(1, response.getRefundExports().size());
                    RefundExportDTO result = response.getRefundExports().getFirst();
                    assertEquals("export1", result.getId());
                    assertEquals(RefundExportStatus.NOT_DOWNLOADED, result.getStatus());
                    assertEquals("121226-141226", result.getFileName());
                    assertEquals(223L, result.getNumberOfBatches());
                    assertEquals(225078900L, result.getRefundAmountCents());
                    assertEquals(1L, response.getTotalElements());
                    assertEquals(10, response.getSize());
                });

        verify(refundExportService, times(1)).getRefundExports(eq(INITIATIVE_ID), any(Pageable.class));
        verify(refundExportMapper, times(1)).toListDTO(servicePage);
    }

    @Test
    void getRefundExports_NoPaginationParams_UsesDefaultPageable() {
        Page<RefundExport> servicePage = new PageImpl<>(List.of(),         PageRequest.of(0, 10), 0);
        when(refundExportService.getRefundExports(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Mono.just(servicePage));
        when(refundExportMapper.toListDTO(servicePage)).thenReturn(RefundExportListDTO.builder()
                .refundExports(List.of())
                .build());

        webClient.mutateWith(mockUser()).mutateWith(csrf()).get()
                .uri(URI, INITIATIVE_ID)
                .exchange()
                .expectStatus().isOk();

        ArgumentCaptor<Pageable> captor = ArgumentCaptor.forClass(Pageable.class);
        verify(refundExportService).getRefundExports(eq(INITIATIVE_ID), captor.capture());
        assertEquals(0, captor.getValue().getPageNumber());
        assertEquals(10, captor.getValue().getPageSize());
    }

    @Test
    void downloadRefundExport_ReturnsDownloadInfo_Success() {
        LocalDateTime firstDownload = LocalDateTime.of(2026, Month.DECEMBER, 15, 15, 40);
        DownloadRefundExportResponseDTO response = DownloadRefundExportResponseDTO.builder()
                .url("https://storage/file?sas")
                .status(RefundExportStatus.DOWNLOADED)
                .firstDownloadDate(firstDownload)
                .build();
        when(refundExportService.downloadRefundExport(INITIATIVE_ID, "export1", "operator2"))
                .thenReturn(Mono.just(response));

        webClient.mutateWith(mockUser()).mutateWith(csrf()).get()
                .uri(DOWNLOAD_URI, INITIATIVE_ID, "export1")
                .header("x-organization-role", "operator2")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.url").isEqualTo("https://storage/file?sas")
                .jsonPath("$.status").isEqualTo("DOWNLOADED")
                .jsonPath("$.firstDownloadDate").isEqualTo("2026-12-15T15:40:00");

        verify(refundExportService).downloadRefundExport(INITIATIVE_ID, "export1", "operator2");
    }

    @Test
    void downloadRefundExport_NoRoleHeader_PassesNullRole() {
        when(refundExportService.downloadRefundExport(INITIATIVE_ID, "export1", null))
                .thenReturn(Mono.just(DownloadRefundExportResponseDTO.builder()
                        .url("https://storage/file?sas")
                        .status(RefundExportStatus.NOT_DOWNLOADED)
                        .build()));

        webClient.mutateWith(mockUser()).mutateWith(csrf()).get()
                .uri(DOWNLOAD_URI, INITIATIVE_ID, "export1")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("NOT_DOWNLOADED")
                .jsonPath("$.firstDownloadDate").doesNotExist();
    }

    @Test
    void downloadRefundExport_NotFound_Returns404() {
        when(refundExportService.downloadRefundExport(INITIATIVE_ID, "missing", "operator1"))
                .thenReturn(Mono.error(new ClientExceptionWithBody(
                        HttpStatus.NOT_FOUND, "REFUND_EXPORT_NOT_FOUND", "Refund export missing not found")));

        webClient.mutateWith(mockUser()).mutateWith(csrf()).get()
                .uri(DOWNLOAD_URI, INITIATIVE_ID, "missing")
                .header("x-organization-role", "operator1")
                .exchange()
                .expectStatus().isNotFound();
    }

    @Test
    void getRefundExports_ServiceFails_InternalServerError() {
        when(refundExportService.getRefundExports(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Mono.error(new IllegalStateException("db error")));

        webClient.mutateWith(mockUser()).mutateWith(csrf()).get()
                .uri(URI, INITIATIVE_ID)
                .exchange()
                .expectStatus().is5xxServerError();
    }
}
