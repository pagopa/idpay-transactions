package it.gov.pagopa.idpay.transactions.storage;

import reactor.core.publisher.Mono;

public interface RefundExportBlobService {
    Mono<String> getFileSignedUrl(String blobPath);
}
