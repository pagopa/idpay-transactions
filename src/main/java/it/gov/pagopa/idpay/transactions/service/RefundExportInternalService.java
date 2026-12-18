package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportResponse;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsResponse;
import reactor.core.publisher.Mono;

public interface RefundExportInternalService {

    Mono<PrepareRefundExportsResponse> prepare(String initiativeId, PrepareRefundExportsRequest request);

    Mono<CompleteRefundExportResponse> complete(String initiativeId, CompleteRefundExportRequest request);
}

