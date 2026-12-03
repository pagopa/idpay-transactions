package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.connector.rest.MerchantRestClient;
import it.gov.pagopa.idpay.transactions.connector.rest.dto.MerchantDetailDTO;
import it.gov.pagopa.idpay.transactions.data.factory.FileProcessingPipelineService;
import it.gov.pagopa.idpay.transactions.dto.DownloadFileResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingUploadResponseDTO;
import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import it.gov.pagopa.idpay.transactions.persistence.port.FileProcessingRequestPort;
import it.gov.pagopa.idpay.transactions.storage.FileProcessingStorageClient;
import it.gov.pagopa.idpay.transactions.utils.Utilities;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.stereotype.Service;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_EMPTY_FILE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_FILE_LIMIT_EXCEEDED;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INCONSISTENT_MERCHANT_ID;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_FORMAT;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_HEADER;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_REQUEST_TYPE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_MERCHANT_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REQUEST_MISSING_FILENAME;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REQUEST_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REPORT_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_TECHNICAL_ERROR;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.INVALID_ORGANIZATION_ROLE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.INVALID_REPORT_TYPE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.MERCHANT_ID_AND_ORGANIZATION_ROLE_CANNOT_COEXIST;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.MERCHANT_ID_OR_ORGANIZATION_ROLE_ARE_MANDATORY;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.REPORT_TYPE_REQUIRED;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_EMPTY_FILE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_FILE_LIMIT_EXCEEDED;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_INCONSISTENT_MERCHANT_ID;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_INVALID_FORMAT;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_INVALID_HEADER;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_INVALID_REQUEST_TYPE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_MERCHANT_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_REQUEST_MISSING_FILENAME;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_REQUEST_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_REPORT_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_FILE_PROCESSING_TECHNICAL_ERROR;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_INVALID_ORGANIZATION_ROLE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_INVALID_REPORT_TYPE;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_MERCHANT_ID_AND_ORGANIZATION_ROLE_CANNOT_COEXIST;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_MERCHANT_ID_OR_ORGANIZATION_ROLE_ARE_MANDATORY;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_REPORT_TYPE_REQUIRED;

@Service
@Slf4j
public class FileProcessingRequestServiceImpl implements FileProcessingRequestService {

    private static final Set<String> ALLOWED_ROLES = Set.of("L2", "L3");
    private static final String DEFAULT_SORT_FIELD = "requestDate";
    private static final String PARTIAL_STATUS = "PARTIAL";
    private static final String IN_PROCESS_STATUS = "IN_PROCESS";
    private static final String SUPPORTED_REQUEST_TYPE = "TRANSACTIONS_REVOKE";
    private static final String EXPECTED_HEADER = "CodiceVoucher,IdTransazione,IdEsercente";
    private static final String CSV_DELIMITER_COMMA = ",";
    private static final String CSV_DELIMITER_SEMICOLON = ";";
    private static final int EXPECTED_COLUMNS = 3;
    private static final DateTimeFormatter FILE_NAME_DATE_FORMAT = DateTimeFormatter.ofPattern("ddMMyyyy_HHmmssSSS");
    private static final String REQUEST_FILE_BLOB_PATH_FORMAT = "initiative/%s/file-processing/%s/request/%s";
    private static final String REPORT_FILE_BLOB_PATH_FORMAT = "initiative/%s/file-processing/%s/report/%s";

    private final FileProcessingRequestPort fileProcessingRequestPort;
    private final FileProcessingStorageClient fileProcessingStorageClient;
    private final MerchantRestClient merchantRestClient;
    private final FileProcessingPipelineService fileProcessingPipelineService;
    private final int fileMaxRows;
    private final boolean fileProcessingPipelineTriggerEnabled;

    public FileProcessingRequestServiceImpl(
            FileProcessingRequestPort fileProcessingRequestPort,
            FileProcessingStorageClient fileProcessingStorageClient,
            MerchantRestClient merchantRestClient,
            FileProcessingPipelineService fileProcessingPipelineService,
            @Value("${app.file-processing.max-rows:10000}") int fileMaxRows,
            @Value("${app.data-factory.file-processing-trigger-enabled:false}") boolean fileProcessingPipelineTriggerEnabled
    ) {
        this.fileProcessingRequestPort = fileProcessingRequestPort;
        this.fileProcessingStorageClient = fileProcessingStorageClient;
        this.merchantRestClient = merchantRestClient;
        this.fileProcessingPipelineService = fileProcessingPipelineService;
        this.fileMaxRows = fileMaxRows;
        this.fileProcessingPipelineTriggerEnabled = fileProcessingPipelineTriggerEnabled;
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

    @Override
    public Mono<FileProcessingUploadResponseDTO> uploadFileProcessingRequest(
            String organizationRole,
            String initiativeId,
            String requestType,
            FilePart file
    ) {
        return Mono.defer(() -> {
                    validateOrganizationRole(organizationRole);
                    validateUploadRequestType(requestType);
                    validateFileExtension(file);

                    String originalFileName = file.filename();
                    return readFileBytes(file)
                            .flatMap(bytes -> {
                                CsvValidationResult csvValidationResult = validateCsv(bytes);
                                return loadMerchant(csvValidationResult.merchantId(), initiativeId)
                                        .flatMap(merchantDetail -> persistAndTrigger(
                                                initiativeId,
                                                organizationRole,
                                                requestType,
                                                originalFileName,
                                                csvValidationResult.rows(),
                                                csvValidationResult.merchantId(),
                                                merchantDetail.getBusinessName(),
                                                bytes
                                        ));
                            });
                })
                .onErrorMap(this::toUploadException);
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

    private Mono<FileProcessingUploadResponseDTO> persistAndTrigger(
            String initiativeId,
            String organizationRole,
            String requestType,
            String originalFileName,
            long requestedItemsCount,
            String merchantId,
            String businessName,
            byte[] content
    ) {
        String requestId = UUID.randomUUID().toString();
        LocalDateTime requestDate = LocalDateTime.now();
        String requestFileName = "Decadute_" + FILE_NAME_DATE_FORMAT.format(requestDate) + ".csv";
        String blobPath = String.format(REQUEST_FILE_BLOB_PATH_FORMAT, initiativeId, requestId, requestFileName);

        FileProcessingRequest request = FileProcessingRequest.builder()
                .id(requestId)
                .requestType(requestType)
                .initiativeId(initiativeId)
                .status(IN_PROCESS_STATUS)
                .requestFileName(requestFileName)
                .requestDate(requestDate)
                .merchantId(merchantId)
                .businessName(businessName)
                .requestedItemsCount(requestedItemsCount)
                .processedItemsCount(0L)
                .operatorLevel(organizationRole)
                .originalFileName(originalFileName)
                .build();

        return fileProcessingStorageClient.upload(new ByteArrayInputStream(content), blobPath, "text/csv")
                .then(fileProcessingRequestPort.insertFileProcessingRequest(request)
                        .onErrorResume(error -> rollbackBlob(blobPath).then(Mono.error(error))))
                .flatMap(saved -> triggerPipelineIfEnabled(saved, blobPath))
                .map(saved -> FileProcessingUploadResponseDTO.builder()
                        .id(saved.getId())
                        .status(saved.getStatus())
                        .requestFileName(saved.getRequestFileName())
                        .requestDate(saved.getRequestDate())
                        .build());
    }

    private Mono<FileProcessingRequest> triggerPipelineIfEnabled(FileProcessingRequest saved, String blobPath) {
        if (!fileProcessingPipelineTriggerEnabled) {
            log.info("[UPLOAD_FILE_PROCESSING_REQUEST] ADF trigger disabled by configuration, skipping trigger for request {}",
                    Utilities.sanitizeString(saved.getId()));
            return Mono.just(saved);
        }

        return fileProcessingPipelineService.triggerFileProcessingPipeline(saved)
                .thenReturn(saved)
                .onErrorResume(error -> rollbackAfterPipelineFailure(saved.getId(), blobPath, error));
    }

    private Mono<FileProcessingRequest> rollbackAfterPipelineFailure(String requestId, String blobPath, Throwable cause) {
        return fileProcessingRequestPort.deleteFileProcessingRequestById(requestId)
                .onErrorResume(deleteError -> {
                    log.warn("[UPLOAD_FILE_PROCESSING_REQUEST] Could not rollback DB row {}", Utilities.sanitizeString(requestId), deleteError);
                    return Mono.empty();
                })
                .then(rollbackBlob(blobPath))
                .then(Mono.error(cause));
    }

    private Mono<Boolean> rollbackBlob(String blobPath) {
        return fileProcessingStorageClient.deleteIfExists(blobPath)
                .onErrorResume(deleteError -> {
                    log.warn("[UPLOAD_FILE_PROCESSING_REQUEST] Could not rollback blob {}", Utilities.sanitizeString(blobPath), deleteError);
                    return Mono.just(false);
                });
    }

    private Mono<byte[]> readFileBytes(FilePart file) {
        return DataBufferUtils.join(file.content())
                .map(buffer -> {
                    try {
                        byte[] bytes = new byte[buffer.readableByteCount()];
                        buffer.read(bytes);
                        return bytes;
                    } finally {
                        DataBufferUtils.release(buffer);
                    }
                });
    }

    private CsvValidationResult validateCsv(byte[] content) {
        String csv = new String(content, StandardCharsets.UTF_8);
        List<String> lines = csv.lines().toList();
        if (lines.isEmpty()) {
            throw badRequest(FILE_PROCESSING_EMPTY_FILE, ERROR_MESSAGE_FILE_PROCESSING_EMPTY_FILE);
        }

        String header = normalizeCsvLine(lines.getFirst());
        String delimiter = detectDelimiter(header);

        if (!isExpectedHeader(header, delimiter)) {
            throw badRequest(FILE_PROCESSING_INVALID_HEADER, ERROR_MESSAGE_FILE_PROCESSING_INVALID_HEADER);
        }

        long rowCounter = 0;
        String merchantId = null;
        for (String rawLine : lines.subList(1, lines.size())) {
            if (isLineWithoutData(rawLine)) {
                continue;
            }

            String line = normalizeCsvLine(rawLine);
            if (isLineWithoutData(line)) {
                continue;
            }

            String[] columns = splitCsvColumns(line, delimiter);
            if (columns.length != EXPECTED_COLUMNS) {
                throw badRequest(FILE_PROCESSING_INVALID_HEADER, ERROR_MESSAGE_FILE_PROCESSING_INVALID_HEADER);
            }

            String lineMerchantId = columns[2].trim();
            if (lineMerchantId.isBlank()) {
                throw badRequest(FILE_PROCESSING_INCONSISTENT_MERCHANT_ID, ERROR_MESSAGE_FILE_PROCESSING_INCONSISTENT_MERCHANT_ID);
            }

            if (merchantId == null) {
                merchantId = lineMerchantId;
            } else if (!merchantId.equals(lineMerchantId)) {
                throw badRequest(FILE_PROCESSING_INCONSISTENT_MERCHANT_ID, ERROR_MESSAGE_FILE_PROCESSING_INCONSISTENT_MERCHANT_ID);
            }

            rowCounter++;
            if (rowCounter > fileMaxRows) {
                throw badRequest(FILE_PROCESSING_FILE_LIMIT_EXCEEDED, ERROR_MESSAGE_FILE_PROCESSING_FILE_LIMIT_EXCEEDED);
            }
        }

        if (rowCounter == 0) {
            throw badRequest(FILE_PROCESSING_EMPTY_FILE, ERROR_MESSAGE_FILE_PROCESSING_EMPTY_FILE);
        }

        return new CsvValidationResult(rowCounter, merchantId);
    }

    private boolean isExpectedHeader(String rawHeader, String delimiter) {
        if (rawHeader == null) {
            return false;
        }

        String[] parts = splitCsvColumns(rawHeader, delimiter);
        if (parts.length != EXPECTED_COLUMNS) {
            return false;
        }

        List<String> cleanParts = new ArrayList<>(EXPECTED_COLUMNS);
        for (String part : parts) {
            cleanParts.add(part.trim());
        }

        return EXPECTED_HEADER.equals(String.join(",", cleanParts));
    }

    private String[] splitCsvColumns(String line, String delimiter) {
        return line.split(Pattern.quote(delimiter), -1);
    }

    private String detectDelimiter(String header) {
        if (header != null && header.contains(CSV_DELIMITER_SEMICOLON) && !header.contains(CSV_DELIMITER_COMMA)) {
            return CSV_DELIMITER_SEMICOLON;
        }
        return CSV_DELIMITER_COMMA;
    }

    private boolean isLineWithoutData(String line) {
        return line == null || line.isBlank() || line.trim().matches("^[;,\\s]*$");
    }

    private String normalizeCsvLine(String rawLine) {
        if (rawLine == null) {
            return null;
        }

        return rawLine
                .replace("\uFEFF", "")
                .replaceFirst("[;,\\s]+$", "")
                .trim();
    }

    private void validateFileExtension(FilePart file) {
        if (file == null || file.filename().isBlank()) {
            throw badRequest(FILE_PROCESSING_INVALID_FORMAT, ERROR_MESSAGE_FILE_PROCESSING_INVALID_FORMAT);
        }

        if (!file.filename().toLowerCase().endsWith(".csv")) {
            throw badRequest(FILE_PROCESSING_INVALID_FORMAT, ERROR_MESSAGE_FILE_PROCESSING_INVALID_FORMAT);
        }
    }

    private void validateUploadRequestType(String requestType) {
        if (requestType == null || requestType.isBlank() || !SUPPORTED_REQUEST_TYPE.equalsIgnoreCase(requestType)) {
            throw badRequest(FILE_PROCESSING_INVALID_REQUEST_TYPE, ERROR_MESSAGE_FILE_PROCESSING_INVALID_REQUEST_TYPE);
        }
    }

    private void validateOrganizationRole(String organizationRole) {
        if (organizationRole == null || organizationRole.isBlank()
                || ALLOWED_ROLES.stream().noneMatch(role -> role.equalsIgnoreCase(organizationRole))) {
            throw badRequest(INVALID_ORGANIZATION_ROLE, ERROR_MESSAGE_INVALID_ORGANIZATION_ROLE);
        }
    }

    private Mono<MerchantDetailDTO> loadMerchant(String merchantId, String initiativeId) {
        return merchantRestClient.getMerchantDetail(merchantId, initiativeId)
                .switchIfEmpty(Mono.error(badRequest(FILE_PROCESSING_MERCHANT_NOT_FOUND, ERROR_MESSAGE_FILE_PROCESSING_MERCHANT_NOT_FOUND)))
                .onErrorResume(throwable -> Mono.error(badRequest(FILE_PROCESSING_MERCHANT_NOT_FOUND, ERROR_MESSAGE_FILE_PROCESSING_MERCHANT_NOT_FOUND)));
    }

    private Throwable toUploadException(Throwable throwable) {
        Throwable unwrapped = Exceptions.unwrap(throwable);
        if (unwrapped instanceof ClientExceptionWithBody) {
            return unwrapped;
        }

        return new ClientExceptionWithBody(
                HttpStatus.INTERNAL_SERVER_ERROR,
                FILE_PROCESSING_TECHNICAL_ERROR,
                ERROR_MESSAGE_FILE_PROCESSING_TECHNICAL_ERROR,
                unwrapped
        );
    }

    private ClientExceptionWithBody badRequest(String code, String message) {
        return new ClientExceptionWithBody(HttpStatus.BAD_REQUEST, code, message);
    }

    private record CsvValidationResult(long rows, String merchantId) {
    }
}
