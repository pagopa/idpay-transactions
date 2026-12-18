package it.gov.pagopa.idpay.transactions.dto.refundexport;

import java.util.List;

public record RefundExportChunkDTO(
        Integer numeroScarico,
        Long numberOfBatches,
        Long refundAmountCents,
        List<String> batchIds,
        List<RefundExportBatchItemDTO> batches
) {
}

