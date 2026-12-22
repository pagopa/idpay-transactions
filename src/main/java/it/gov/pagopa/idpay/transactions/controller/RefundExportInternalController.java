package it.gov.pagopa.idpay.transactions.controller;

import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportResponse;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsResponse;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import reactor.core.publisher.Mono;

@RequestMapping("/idpay/merchant/portal")
public interface RefundExportInternalController {

    @PostMapping("/internal/initiatives/{initiativeId}/refund-exports/prepare")
    Mono<PrepareRefundExportsResponse> prepareRefundExports(
            @PathVariable("initiativeId") String initiativeId,
            @RequestBody(required = false) PrepareRefundExportsRequest request
    );

    @PostMapping("/internal/initiatives/{initiativeId}/refund-exports/complete")
    Mono<CompleteRefundExportResponse> completeRefundExport(
            @PathVariable("initiativeId") String initiativeId,
            @RequestBody @Valid CompleteRefundExportRequest request
    );
}

