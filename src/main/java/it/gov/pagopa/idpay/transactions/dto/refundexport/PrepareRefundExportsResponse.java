package it.gov.pagopa.idpay.transactions.dto.refundexport;

import java.util.List;

public record PrepareRefundExportsResponse(
        List<DistinctMerchantDTO> distinctMerchants,
        List<RefundExportChunkDTO> chunks
) {
}

