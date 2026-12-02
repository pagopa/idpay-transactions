package it.gov.pagopa.idpay.transactions.controller;

import it.gov.pagopa.idpay.transactions.dto.DownloadFileResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingUploadResponseDTO;
import it.gov.pagopa.idpay.transactions.service.FileProcessingRequestQuery;
import it.gov.pagopa.idpay.transactions.service.FileProcessingRequestService;
import it.gov.pagopa.idpay.transactions.utils.Utilities;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@Slf4j
public class FileProcessingRequestControllerImpl implements FileProcessingRequestController {

    private final FileProcessingRequestService fileProcessingRequestService;

    public FileProcessingRequestControllerImpl(FileProcessingRequestService fileProcessingRequestService) {
        this.fileProcessingRequestService = fileProcessingRequestService;
    }

    @Override
    public Mono<FileProcessingRequestListDTO> getFileProcessingRequests(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestType,
            String status,
            int page,
            int size,
            String sort,
            String direction
    ) {
        log.info("[GET_FILE_PROCESSING_REQUESTS] Request received for initiative: {}, requestType: {}",
                Utilities.sanitizeString(initiativeId),
                Utilities.sanitizeString(requestType));

        FileProcessingRequestQuery query = new FileProcessingRequestQuery(
                merchantId,
                organizationRole,
                initiativeId,
                requestType,
                status,
                page,
                size,
                sort,
                direction
        );
        return fileProcessingRequestService.getFileProcessingRequests(query);
    }

    @Override
    public Mono<DownloadFileResponseDTO> downloadRequestFile(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestId
    ) {
        log.info("[DOWNLOAD_FILE_PROCESSING_REQUEST_FILE] Request received for initiative: {}, requestId: {}",
                Utilities.sanitizeString(initiativeId),
                Utilities.sanitizeString(requestId));

        return fileProcessingRequestService.downloadRequestFile(merchantId, organizationRole, initiativeId, requestId);
    }

    @Override
    public Mono<DownloadFileResponseDTO> downloadReportFile(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestId
    ) {
        log.info("[DOWNLOAD_FILE_PROCESSING_REPORT_FILE] Request received for initiative: {}, requestId: {}",
                Utilities.sanitizeString(initiativeId),
                Utilities.sanitizeString(requestId));

        return fileProcessingRequestService.downloadReportFile(merchantId, organizationRole, initiativeId, requestId);
    }

    @Override
    public Mono<FileProcessingUploadResponseDTO> uploadFileProcessingRequest(
            String organizationRole,
            String initiativeId,
            String requestType,
            FilePart file
    ) {
        log.info("[UPLOAD_FILE_PROCESSING_REQUEST] Request received for initiative: {}, requestType: {}",
                Utilities.sanitizeString(initiativeId),
                Utilities.sanitizeString(requestType));

        return fileProcessingRequestService.uploadFileProcessingRequest(organizationRole, initiativeId, requestType, file);
    }
}

