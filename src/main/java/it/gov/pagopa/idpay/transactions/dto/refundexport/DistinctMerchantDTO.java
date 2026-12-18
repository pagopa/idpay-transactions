package it.gov.pagopa.idpay.transactions.dto.refundexport;

public record DistinctMerchantDTO(
        String merchantId,
        String fiscalCode,
        String vatNumber
) {
}

