package it.gov.pagopa.idpay.transactions.dto.refundexport;
public record RefundExportBatchItemDTO(
        String initiativeId,
        String rewardBatchId,
        String merchantId,
        String fiscalCode,
        String vatNumber,
        String businessName,
        String ibanIT,
        Long importoCents,
        Integer progressivo,
        Integer numeroPagamentiAttesi
) {
}
