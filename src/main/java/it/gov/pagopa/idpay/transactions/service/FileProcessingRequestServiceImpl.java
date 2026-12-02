package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.dto.DownloadFileResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import it.gov.pagopa.idpay.transactions.persistence.port.FileProcessingRequestPort;
import it.gov.pagopa.idpay.transactions.storage.FileProcessingStorageClient;
import it.gov.pagopa.idpay.transactions.utils.Utilities;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.Set;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.INVALID_ORGANIZATION_ROLE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.INVALID_REPORT_TYPE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REQUEST_MISSING_FILENAME;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REQUEST_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REPORT_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.MERCHANT_ID_AND_ORGANIZATION_ROLE_CANNOT_COEXIST;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.MERCHANT_ID_OR_ORGANIZATION_ROLE_ARE_MANDATORY;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.REPORT_TYPE_REQUIRED;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_REQUEST_MISSING_FILENAME;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_REQUEST_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_REPORT_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_INVALID_REPORT_TYPE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_INVALID_ORGANIZATION_ROLE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_MERCHANT_ID_AND_ORGANIZATION_ROLE_CANNOT_COEXIST;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_MERCHANT_ID_OR_ORGANIZATION_ROLE_ARE_MANDATORY;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_REPORT_TYPE_REQUIRED;

@Service
@Slf4j
public class FileProcessingRequestServiceImpl implements FileProcessingRequestService {

    private static final Set<String> ALLOWED_ROLES = Set.of("operator1", "operator2", "operator3", "support");
    private static final String DEFAULT_SORT_FIELD = "requestDate";
    private static final String PARTIAL_STATUS = "PARTIAL";
    private static final String SUPPORTED_REQUEST_TYPE = "TRANSACTIONS_REVOKE";
    private static final String REQUEST_FILE_BLOB_PATH_FORMAT = "initiative/%s/file-processing/%s/request/%s";
    private static final String REPORT_FILE_BLOB_PATH_FORMAT = "initiative/%s/file-processing/%s/report/%s";

    private final FileProcessingRequestPort fileProcessingRequestPort;
    private final FileProcessingStorageClient fileProcessingStorageClient;

    public FileProcessingRequestServiceImpl(
            FileProcessingRequestPort fileProcessingRequestPort,
            FileProcessingStorageClient fileProcessingStorageClient
    ) {
        this.fileProcessingRequestPort = fileProcessingRequestPort;
        this.fileProcessingStorageClient = fileProcessingStorageClient;
    }

    @Override
    public Mono<FileProcessingRequestListDTO> getFileProcessingRequests(FileProcessingRequestQuery query) {
        validateRequestHeaders(query.merchantId(), query.organizationRole());

        if (query.requestType() == null || query.requestType().isBlank()) {
            throw new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    REPORT_TYPE_REQUIRED,
                    ERROR_MESSAGE_REPORT_TYPE_REQUIRED
            );
        }

        if (!SUPPORTED_REQUEST_TYPE.equalsIgnoreCase(query.requestType())) {
            throw new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    INVALID_REPORT_TYPE,
                    ERROR_MESSAGE_INVALID_REPORT_TYPE
            );
        }

        Sort.Direction sortDirection = Sort.Direction.fromOptionalString(query.direction()).orElse(Sort.Direction.DESC);
        String sortField = (query.sort() == null || query.sort().isBlank()) ? DEFAULT_SORT_FIELD : query.sort();
        if (query.page() < 0 || query.size() < 1) {
            throw new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_REQUEST",
                    "page must be non-negative and size must be greater than zero"
            );
        }
        PageRequest pageable = PageRequest.of(query.page(), query.size(), Sort.by(sortDirection, sortField));

        return fileProcessingRequestPort.findFileProcessingRequests(
                        query.merchantId(),
                        query.organizationRole(),
                        query.initiativeId(),
                        SUPPORTED_REQUEST_TYPE,
                        query.status(),
                        pageable
                )
                .map(this::toDTO)
                .collectList()
                .zipWith(fileProcessingRequestPort.countFileProcessingRequests(
                        query.merchantId(),
                        query.organizationRole(),
                        query.initiativeId(),
                        SUPPORTED_REQUEST_TYPE,
                        query.status()
                ))
                .map(tuple -> {
                    PageImpl<FileProcessingRequestDTO> pageResult = new PageImpl<>(tuple.getT1(), pageable, tuple.getT2());
                    return FileProcessingRequestListDTO.builder()
                            .fileProcessingRequests(pageResult.getContent())
                            .page(pageResult.getNumber())
                            .size(pageResult.getSize())
                            .totalElements((int) pageResult.getTotalElements())
                            .totalPages(pageResult.getTotalPages())
                            .build();
                });
    }

    @Override
    public Mono<DownloadFileResponseDTO> downloadRequestFile(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestId
    ) {
        validateRequestHeaders(merchantId, organizationRole);

        return fileProcessingRequestPort.findFileProcessingRequestById(
                        merchantId,
                        organizationRole,
                        initiativeId,
                        requestId
                )
                .switchIfEmpty(Mono.error(new ClientExceptionWithBody(
                        HttpStatus.NOT_FOUND,
                        FILE_PROCESSING_REQUEST_NOT_FOUND,
                        ERROR_MESSAGE_FILE_PROCESSING_REQUEST_NOT_FOUND.formatted(requestId, initiativeId)
                )))
                .flatMap(request -> {
                    String requestFileName = request.getRequestFileName();
                    if (requestFileName == null || requestFileName.isBlank()) {
                        return Mono.error(new ClientExceptionWithBody(
                                HttpStatus.INTERNAL_SERVER_ERROR,
                                FILE_PROCESSING_REQUEST_MISSING_FILENAME,
                                ERROR_MESSAGE_FILE_PROCESSING_REQUEST_MISSING_FILENAME.formatted(requestId)
                        ));
                    }

                    String blobPath = String.format(REQUEST_FILE_BLOB_PATH_FORMAT, initiativeId, requestId, requestFileName);
                    return fileProcessingStorageClient.getFileSignedUrl(blobPath)
                            .map(url -> DownloadFileResponseDTO.builder().url(url).build());
                });
    }

    @Override
    public Mono<DownloadFileResponseDTO> downloadReportFile(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestId
    ) {
        validateRequestHeaders(merchantId, organizationRole);

        return fileProcessingRequestPort.findFileProcessingRequestById(
                        merchantId,
                        organizationRole,
                        initiativeId,
                        requestId
                )
                .switchIfEmpty(Mono.error(new ClientExceptionWithBody(
                        HttpStatus.NOT_FOUND,
                        FILE_PROCESSING_REQUEST_NOT_FOUND,
                        ERROR_MESSAGE_FILE_PROCESSING_REQUEST_NOT_FOUND.formatted(requestId, initiativeId)
                )))
                .flatMap(request -> {
                    String reportFileName = request.getReportFileName();
                    if (reportFileName == null || reportFileName.isBlank()) {
                        return Mono.error(new ClientExceptionWithBody(
                                HttpStatus.NOT_FOUND,
                                FILE_PROCESSING_REPORT_NOT_FOUND,
                                ERROR_MESSAGE_FILE_PROCESSING_REPORT_NOT_FOUND.formatted(requestId)
                        ));
                    }

                    String blobPath = String.format(REPORT_FILE_BLOB_PATH_FORMAT, initiativeId, requestId, reportFileName);
                    return fileProcessingStorageClient.getFileSignedUrl(blobPath)
                            .map(url -> DownloadFileResponseDTO.builder().url(url).build());
                });
    }

    private FileProcessingRequestDTO toDTO(FileProcessingRequest request) {
        String reportFileName = PARTIAL_STATUS.equalsIgnoreCase(request.getStatus())
                ? request.getReportFileName()
                : null;

        return FileProcessingRequestDTO.builder()
                .id(request.getId())
                .requestType(request.getRequestType())
                .initiativeId(request.getInitiativeId())
                .status(request.getStatus())
                .requestFileName(request.getRequestFileName())
                .requestDate(request.getRequestDate())
                .elaborationDate(request.getElaborationDate())
                .merchantId(request.getMerchantId())
                .businessName(request.getBusinessName())
                .requestedItemsCount(request.getRequestedItemsCount())
                .processedItemsCount(request.getProcessedItemsCount())
                .operatorLevel(request.getOperatorLevel())
                .originalFileName(request.getOriginalFileName())
                .reportFileName(reportFileName)
                .build();
    }

    private void validateRequestHeaders(String merchantId, String organizationRole) {
        if ((merchantId == null || merchantId.isBlank()) && (organizationRole == null || organizationRole.isBlank())) {
            log.warn("[GET_FILE_PROCESSING_REQUESTS] Missing mandatory headers");
            throw new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    MERCHANT_ID_OR_ORGANIZATION_ROLE_ARE_MANDATORY,
                    ERROR_MESSAGE_MERCHANT_ID_OR_ORGANIZATION_ROLE_ARE_MANDATORY
            );
        }

        if (merchantId != null && !merchantId.isBlank() && organizationRole != null && !organizationRole.isBlank()) {
            log.warn("[GET_FILE_PROCESSING_REQUESTS] merchantId and organizationRole cannot coexist");
            throw new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    MERCHANT_ID_AND_ORGANIZATION_ROLE_CANNOT_COEXIST,
                    ERROR_MESSAGE_MERCHANT_ID_AND_ORGANIZATION_ROLE_CANNOT_COEXIST
            );
        }

        if (organizationRole != null && !organizationRole.isBlank()
                && ALLOWED_ROLES.stream().noneMatch(role -> role.equalsIgnoreCase(organizationRole))) {
            log.warn("[GET_FILE_PROCESSING_REQUESTS] Invalid organizationRole: {}", Utilities.sanitizeString(organizationRole));
            throw new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    INVALID_ORGANIZATION_ROLE,
                    ERROR_MESSAGE_INVALID_ORGANIZATION_ROLE
            );
        }
    }
}

