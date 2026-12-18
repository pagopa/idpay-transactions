package it.gov.pagopa.idpay.transactions.dto.refundexport;

import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import java.time.LocalDateTime;

public record CompleteRefundExportResponse(
        String exportId,
        RefundExportStatus status,
        Integer numeroScarico,
        String fileName,
        Long numberOfBatches,
        Long refundAmountCents,
        LocalDateTime creationDate
) {
}

