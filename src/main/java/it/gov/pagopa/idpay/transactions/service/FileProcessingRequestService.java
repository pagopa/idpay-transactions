package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import reactor.core.publisher.Mono;

public interface FileProcessingRequestService {

    Mono<FileProcessingRequestListDTO> getFileProcessingRequests(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestType,
            String status,
            int page,
            int size,
            String sort,
            String direction
    );
}

