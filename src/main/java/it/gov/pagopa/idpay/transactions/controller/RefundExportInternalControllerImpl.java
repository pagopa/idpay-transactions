package it.gov.pagopa.idpay.transactions.controller;

import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportResponse;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsResponse;
import it.gov.pagopa.idpay.transactions.service.RefundExportInternalService;
import it.gov.pagopa.idpay.transactions.utils.Utilities;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequiredArgsConstructor
@Slf4j
public class RefundExportInternalControllerImpl implements RefundExportInternalController {

    private final RefundExportInternalService refundExportInternalService;

    @Override
    public Mono<PrepareRefundExportsResponse> prepareRefundExports(
            String initiativeId,
            PrepareRefundExportsRequest request
    ) {
        log.info("[REFUND_EXPORT_PREPARE] Request received for initiativeId={}",
                Utilities.sanitizeString(initiativeId));
        return refundExportInternalService.prepare(initiativeId, request);
    }

    @Override
    public Mono<CompleteRefundExportResponse> completeRefundExport(
            String initiativeId,
            CompleteRefundExportRequest request
    ) {
        log.info("[REFUND_EXPORT_COMPLETE] Request received for initiativeId={}, numeroScarico={}",
                Utilities.sanitizeString(initiativeId),
                request != null ? request.numeroScarico() : null);
        return refundExportInternalService.complete(initiativeId, request);
    }
}

