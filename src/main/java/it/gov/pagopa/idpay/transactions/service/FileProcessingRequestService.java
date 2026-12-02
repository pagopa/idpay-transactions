package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.idpay.transactions.dto.DownloadFileResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingUploadResponseDTO;
import org.springframework.http.codec.multipart.FilePart;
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

    Mono<FileProcessingUploadResponseDTO> uploadFileProcessingRequest(
            String organizationRole,
            String initiativeId,
            String requestType,
            FilePart file
    );
}

