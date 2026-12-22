package it.gov.pagopa.idpay.transactions.dto.refundexport;

import java.util.List;

public record RefundExportChunkDTO(
        String exportId,
        Integer numeroScarico,
        Long numberOfBatches,
        Long refundAmountCents,
        List<String> batchIds,
        List<RefundExportBatchItemDTO> batches
) {
    public RefundExportChunkDTO(
            Integer numeroScarico,
            Long numberOfBatches,
            Long refundAmountCents,
            List<String> batchIds,
            List<RefundExportBatchItemDTO> batches
    ) {
        this(null, numeroScarico, numberOfBatches, refundAmountCents, batchIds, batches);
    }
}

