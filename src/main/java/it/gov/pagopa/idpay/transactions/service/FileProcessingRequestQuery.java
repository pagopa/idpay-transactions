package it.gov.pagopa.idpay.transactions.service;

public record FileProcessingRequestQuery(
        String organizationRole,
        String initiativeId,
        String requestType,
        String status,
        int page,
        int size,
        String sort,
        String direction
) {
}

