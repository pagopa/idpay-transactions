package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import reactor.core.publisher.Mono;

public interface FileProcessingRequestService {

    Mono<FileProcessingRequestListDTO> getFileProcessingRequests(FileProcessingRequestQuery query);
}

