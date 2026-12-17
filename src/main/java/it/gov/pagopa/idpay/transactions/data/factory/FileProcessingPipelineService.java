package it.gov.pagopa.idpay.transactions.data.factory;

import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import reactor.core.publisher.Mono;

public interface FileProcessingPipelineService {
    Mono<String> triggerFileProcessingPipeline(FileProcessingRequest request);
}

