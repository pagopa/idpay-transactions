package it.gov.pagopa.idpay.transactions.controller;

import it.gov.pagopa.idpay.transactions.dto.DownloadRefundExportResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.RefundExportListDTO;
import it.gov.pagopa.idpay.transactions.dto.mapper.RefundExportMapper;
import it.gov.pagopa.idpay.transactions.service.RefundExportService;
import it.gov.pagopa.idpay.transactions.utils.Utilities;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Pageable;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@Slf4j
public class RefundExportControllerImpl implements RefundExportController {

    private final RefundExportService refundExportService;
    private final RefundExportMapper refundExportMapper;

    public RefundExportControllerImpl(RefundExportService refundExportService, RefundExportMapper refundExportMapper) {
        this.refundExportService = refundExportService;
        this.refundExportMapper = refundExportMapper;
    }

    @Override
    public Mono<RefundExportListDTO> getRefundExports(String initiativeId, Pageable pageable) {
        log.info("[GET_REFUND_EXPORTS] Request received for initiative: {}", Utilities.sanitizeString(initiativeId));

        return refundExportService.getRefundExports(initiativeId, pageable)
                .map(refundExportMapper::toListDTO);
    }

    @Override
    public Mono<DownloadRefundExportResponseDTO> downloadRefundExport(String initiativeId, String exportId, String organizationRole) {
        log.info("[DOWNLOAD_REFUND_EXPORT] Request received for export {} of initiative {}",
                Utilities.sanitizeString(exportId), Utilities.sanitizeString(initiativeId));

        return refundExportService.downloadRefundExport(initiativeId, exportId, organizationRole);
    }

}
