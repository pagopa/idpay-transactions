package it.gov.pagopa.idpay.transactions.controller;

import it.gov.pagopa.idpay.transactions.dto.DownloadFileResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingUploadResponseDTO;
import org.springframework.http.HttpStatus;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import reactor.core.publisher.Mono;

@RequestMapping("/idpay/merchant/portal")
public interface FileProcessingRequestController {

    @GetMapping("/initiatives/{initiativeId}/file-processing-requests")
    Mono<FileProcessingRequestListDTO> getFileProcessingRequests(
            @RequestHeader(value = "x-merchant-id", required = false) String merchantId,
            @RequestHeader(value = "x-organization-role", required = false) String organizationRole,
            @PathVariable("initiativeId") String initiativeId,
            @RequestParam("requestType") String requestType,
            @RequestParam(value = "status", required = false) String status,
            @RequestParam("page") int page,
            @RequestParam("size") int size,
            @RequestParam(value = "sort", required = false, defaultValue = "requestDate") String sort,
            @RequestParam(value = "direction", required = false, defaultValue = "DESC") String direction
    );

    @GetMapping("/initiatives/{initiativeId}/file-processing-requests/{requestId}/request-file/download")
    Mono<DownloadFileResponseDTO> downloadRequestFile(
            @RequestHeader(value = "x-merchant-id", required = false) String merchantId,
            @RequestHeader(value = "x-organization-role", required = false) String organizationRole,
            @PathVariable("initiativeId") String initiativeId,
            @PathVariable("requestId") String requestId
    );

    @GetMapping("/initiatives/{initiativeId}/file-processing-requests/{requestId}/report-file/download")
    Mono<DownloadFileResponseDTO> downloadReportFile(
            @RequestHeader(value = "x-merchant-id", required = false) String merchantId,
            @RequestHeader(value = "x-organization-role", required = false) String organizationRole,
            @PathVariable("initiativeId") String initiativeId,
            @PathVariable("requestId") String requestId
    );

    @PostMapping(value = "/initiatives/{initiativeId}/file-processing-requests", consumes = "multipart/form-data")
    @ResponseStatus(HttpStatus.ACCEPTED)
    Mono<FileProcessingUploadResponseDTO> uploadFileProcessingRequest(
            @RequestHeader("x-organization-role") String organizationRole,
            @PathVariable("initiativeId") String initiativeId,
            @RequestPart("requestType") String requestType,
            @RequestPart("file") FilePart file
    );
}

