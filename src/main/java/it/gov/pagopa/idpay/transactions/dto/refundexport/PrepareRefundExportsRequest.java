package it.gov.pagopa.idpay.transactions.dto.refundexport;

public record PrepareRefundExportsRequest(
        Integer maxRowsPerFile
) {
}

