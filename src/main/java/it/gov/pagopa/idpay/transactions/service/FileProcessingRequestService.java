package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.idpay.transactions.dto.DownloadFileResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import reactor.core.publisher.Mono;

public interface FileProcessingRequestService {

    Mono<FileProcessingRequestListDTO> getFileProcessingRequests(FileProcessingRequestQuery query);

    Mono<DownloadFileResponseDTO> downloadRequestFile(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestId
    );

    Mono<DownloadFileResponseDTO> downloadReportFile(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestId
    );
}

