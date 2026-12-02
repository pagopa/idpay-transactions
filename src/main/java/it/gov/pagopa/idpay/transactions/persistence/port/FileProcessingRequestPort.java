package it.gov.pagopa.idpay.transactions.persistence.port;

import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import org.springframework.data.domain.Pageable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface FileProcessingRequestPort {

    Flux<FileProcessingRequest> findFileProcessingRequests(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestType,
            String status,
            Pageable pageable
    );

    Mono<Long> countFileProcessingRequests(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestType,
            String status
    );

    Mono<FileProcessingRequest> findFileProcessingRequestById(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestId
    );

    Mono<FileProcessingRequest> insertFileProcessingRequest(FileProcessingRequest request);

    Mono<Integer> deleteFileProcessingRequestById(String requestId);
}

