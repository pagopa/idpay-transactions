package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.common.web.exception.*;
import it.gov.pagopa.idpay.transactions.connector.rest.MerchantRestClient;
import it.gov.pagopa.idpay.transactions.connector.rest.dto.MerchantDetailDTO;
import it.gov.pagopa.idpay.transactions.data.factory.FileProcessingPipelineService;
import it.gov.pagopa.idpay.transactions.dto.DownloadFileResponseDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingRequestListDTO;
import it.gov.pagopa.idpay.transactions.dto.FileProcessingUploadResponseDTO;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.exception.AzureConnectingErrorException;
import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import it.gov.pagopa.idpay.transactions.persistence.port.FileProcessingRequestPort;
import it.gov.pagopa.idpay.transactions.storage.FileProcessingStorageClient;
import it.gov.pagopa.idpay.transactions.utils.Utilities;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.stereotype.Service;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.*;

@Service
@Slf4j
public class FileProcessingRequestServiceImpl implements FileProcessingRequestService {

    private static final String DEFAULT_SORT_FIELD = "requestDate";
    private static final String PARTIAL_STATUS = "PARTIAL";
    private static final String IN_PROCESS_STATUS = "IN_PROCESS";
    private static final String SUPPORTED_REQUEST_TYPE = "TRANSACTIONS_REVOKE";
    private static final String EXPECTED_HEADER = "IdTransazione,IdEsercente,CodiceVoucher";
    private static final String CSV_DELIMITER_COMMA = ",";
    private static final String CSV_DELIMITER_SEMICOLON = ";";
    private static final int EXPECTED_COLUMNS = 3;
    private static final DateTimeFormatter FILE_NAME_DATE_FORMAT = DateTimeFormatter.ofPattern("ddMMyy_HHmm");
    private static final String FILE_BLOB_PATH_FORMAT = "initiative/%s/merchant/%s/revoked/%s/%s";

    private final FileProcessingRequestPort fileProcessingRequestPort;
    private final FileProcessingStorageClient fileProcessingStorageClient;
    private final MerchantRestClient merchantRestClient;
    private final FileProcessingPipelineService fileProcessingPipelineService;
    private final int fileMaxRows;
    private final int fileMaxBytes;
    private final boolean fileProcessingPipelineTriggerEnabled;

    public FileProcessingRequestServiceImpl(
            FileProcessingRequestPort fileProcessingRequestPort,
            FileProcessingStorageClient fileProcessingStorageClient,
            MerchantRestClient merchantRestClient,
            FileProcessingPipelineService fileProcessingPipelineService,
            @Value("${app.file-processing.max-rows:10000}") int fileMaxRows,
            @Value("${app.file-processing.max-bytes:5242880}") int fileMaxBytes,
            @Value("${app.data-factory.file-processing-trigger-enabled}") boolean fileProcessingPipelineTriggerEnabled
    ) {
        this.fileProcessingRequestPort = fileProcessingRequestPort;
        this.fileProcessingStorageClient = fileProcessingStorageClient;
        this.merchantRestClient = merchantRestClient;
        this.fileProcessingPipelineService = fileProcessingPipelineService;
        this.fileMaxRows = fileMaxRows;
        this.fileMaxBytes = fileMaxBytes;
        this.fileProcessingPipelineTriggerEnabled = fileProcessingPipelineTriggerEnabled;
    }

    @Override
    public Mono<FileProcessingRequestListDTO> getFileProcessingRequests(FileProcessingRequestQuery query) {
        if (query.requestType() == null || query.requestType().isBlank()) {
            throw new FileProcessingRequestTypeRequiredException(ERROR_MESSAGE_FILE_PROCESSING_REQUEST_TYPE_REQUIRED);
        }

        if (!SUPPORTED_REQUEST_TYPE.equalsIgnoreCase(query.requestType())) {
            throw new FileProcessingInvalidReportTypeException(ERROR_MESSAGE_FILE_PROCESSING_INVALID_REQUEST_TYPE);
        }

        Sort.Direction sortDirection = Sort.Direction.fromOptionalString(query.direction()).orElse(Sort.Direction.DESC);
        String sortField = (query.sort() == null || query.sort().isBlank()) ? DEFAULT_SORT_FIELD : query.sort();
        if (query.page() < 0 || query.size() < 1) {
            throw new FileProcessingInvalidPageRequestException(ERROR_MESSAGE_FILE_PROCESSING_INVALID_REQUEST);
        }
        PageRequest pageable = PageRequest.of(query.page(), query.size(), Sort.by(sortDirection, sortField));

        return fileProcessingRequestPort.findFileProcessingRequests(
                        query.initiativeId(),
                        SUPPORTED_REQUEST_TYPE,
                        query.status(),
                        pageable
                )
                .map(this::toDTO)
                .collectList()
                .zipWith(fileProcessingRequestPort.countFileProcessingRequests(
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
            String initiativeId,
            String requestId
    ) {
        return fileProcessingRequestPort.findFileProcessingRequestById(
                        initiativeId,
                        requestId
                )
                .switchIfEmpty(Mono.error(new FileProcessingRequestNotFoundException(
                        ERROR_MESSAGE_FILE_PROCESSING_REQUEST_NOT_FOUND.formatted(requestId, initiativeId)
                )))
                .flatMap(request -> {
                    String requestFileName = request.getRequestFileName();
                    if (requestFileName == null || requestFileName.isBlank()) {
                        return Mono.error(new FileProcessingRequestMissingFilenameException(
                                ERROR_MESSAGE_FILE_PROCESSING_REQUEST_MISSING_FILENAME.formatted(requestId)
                        ));
                    }

                    String blobPath = String.format(FILE_BLOB_PATH_FORMAT, initiativeId, request.getMerchantId(), requestId, requestFileName);
                    return fileProcessingStorageClient.getFileSignedUrl(blobPath)
                            .map(url -> DownloadFileResponseDTO.builder().url(url).build());
                });
    }

    @Override
    public Mono<DownloadFileResponseDTO> downloadReportFile(
            String initiativeId,
            String requestId
    ) {
        return fileProcessingRequestPort.findFileProcessingRequestById(
                        initiativeId,
                        requestId
                )
                .switchIfEmpty(Mono.error(new FileProcessingRequestNotFoundException(
                        ERROR_MESSAGE_FILE_PROCESSING_REQUEST_NOT_FOUND.formatted(requestId, initiativeId)
                )))
                .flatMap(request -> {
                    String reportFileName = request.getReportFileName();
                    if (reportFileName == null || reportFileName.isBlank()) {
                        return Mono.error(new FileProcessingReportNotFoundException(
                                ERROR_MESSAGE_FILE_PROCESSING_REPORT_NOT_FOUND.formatted(requestId)
                        ));
                    }

                    String blobPath = String.format(FILE_BLOB_PATH_FORMAT, initiativeId, request.getMerchantId(), requestId, reportFileName);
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
                    String operatorLevel = resolveOperatorLevel(organizationRole);
                    validateUploadRequestType(requestType);
                    validateFileExtension(file);

                    String originalFileName = file.filename();
                    return readFileBytes(file)
                            .flatMap(bytes -> {
                                CsvValidationResult csvValidationResult = validateCsv(bytes);
                                return loadMerchant(csvValidationResult.merchantId(), initiativeId)
                                        .flatMap(merchantDetail -> persistAndTrigger(new UploadPersistenceContext(
                                                initiativeId,
                                                operatorLevel,
                                                requestType,
                                                originalFileName,
                                                csvValidationResult.rows(),
                                                csvValidationResult.merchantId(),
                                                merchantDetail.getBusinessName(),
                                                csvValidationResult.normalizedContent().getBytes(StandardCharsets.UTF_8)
                                        )));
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


    private Mono<FileProcessingUploadResponseDTO> persistAndTrigger(UploadPersistenceContext context) {
        String requestId = UUID.randomUUID().toString();
        LocalDateTime requestDate = LocalDateTime.now(ZoneId.of("Europe/Rome"));
        String requestFileName = "Decadute_" + FILE_NAME_DATE_FORMAT.format(requestDate) + ".csv";
        String blobPath = String.format(FILE_BLOB_PATH_FORMAT, context.initiativeId(), context.merchantId(), requestId, requestFileName);

        FileProcessingRequest request = FileProcessingRequest.builder()
                .id(requestId)
                .requestType(context.requestType())
                .initiativeId(context.initiativeId())
                .status(IN_PROCESS_STATUS)
                .requestFileName(requestFileName)
                .requestDate(requestDate)
                .merchantId(context.merchantId())
                .businessName(context.businessName())
                .requestedItemsCount(context.requestedItemsCount())
                .processedItemsCount(0L)
                .operatorLevel(context.organizationRole())
                .originalFileName(context.originalFileName())
                .build();

        return fileProcessingStorageClient.upload(new ByteArrayInputStream(context.content()), blobPath, "text/csv")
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
                .onErrorResume(error -> shouldRollbackAfterPipelineFailure(error)
                        ? rollbackAfterPipelineFailure(saved.getId(), blobPath, error)
                        : keepDataAfterUncertainPipelineFailure(saved.getId(), error));
    }

    private boolean shouldRollbackAfterPipelineFailure(Throwable cause) {
        if (cause instanceof AzureConnectingErrorException azureError) {
            return azureError.isDefinitiveRejection();
        }
        return true;
    }

    private Mono<FileProcessingRequest> keepDataAfterUncertainPipelineFailure(String requestId, Throwable cause) {
        log.warn("[UPLOAD_FILE_PROCESSING_REQUEST] Pipeline trigger outcome uncertain for request {}. Keeping DB row and blob for reconciliation",
                Utilities.sanitizeString(requestId), cause);
        return Mono.error(cause);
    }

    private Mono<FileProcessingRequest> rollbackAfterPipelineFailure(String requestId, String blobPath, Throwable cause) {
        return fileProcessingRequestPort.deleteFileProcessingRequestById(requestId)
                .then(rollbackBlob(blobPath))
                .onErrorResume(deleteError -> {
                    log.warn("[UPLOAD_FILE_PROCESSING_REQUEST] Could not rollback DB row {}; keeping blob for reconciliation", Utilities.sanitizeString(requestId), deleteError);
                    return Mono.empty();
                })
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
        return DataBufferUtils.join(file.content(), fileMaxBytes)
                .switchIfEmpty(Mono.error(new FileProcessingEmptyFileException(ERROR_MESSAGE_FILE_PROCESSING_EMPTY_FILE)))
                .onErrorMap(DataBufferLimitException.class,
                        error -> new FileProcessingFileLimitExceededException(ERROR_MESSAGE_FILE_PROCESSING_FILE_LIMIT_EXCEEDED))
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
            throw new FileProcessingEmptyFileException(ERROR_MESSAGE_FILE_PROCESSING_EMPTY_FILE);
        }

        String rawHeader = lines.getFirst().replace("\uFEFF", "");
        String delimiter = detectDelimiter(rawHeader);
        String header = normalizeCsvLine(rawHeader, delimiter);

        if (!isExpectedHeader(header, delimiter)) {
            throw new FileProcessingInvalidHeaderException(ERROR_MESSAGE_FILE_PROCESSING_INVALID_HEADER);
        }

        List<String> normalizedLines = new ArrayList<>();
        normalizedLines.add(formatNormalizedRow(splitCsvColumns(header, delimiter)));

        long rowCounter = 0;
        String merchantId = null;
        for (String rawLine : lines.subList(1, lines.size())) {
            String line = normalizeCsvLine(rawLine, delimiter);
            if (!isLineWithoutData(line)) {
                String[] columns = splitCsvColumns(line, delimiter);
                String lineMerchantId = extractMerchantId(columns);
                merchantId = resolveMerchantId(merchantId, lineMerchantId);
                normalizedLines.add(formatNormalizedRow(columns));
                rowCounter = incrementAndValidateRowCounter(rowCounter);
            }
        }

        if (rowCounter == 0) {
            throw new FileProcessingEmptyFileException(ERROR_MESSAGE_FILE_PROCESSING_EMPTY_FILE);
        }

        return new CsvValidationResult(rowCounter, merchantId, String.join("\n", normalizedLines));
    }

    private String formatNormalizedRow(String[] columns) {
        return formatNormalizedField(columns[0])
                + CSV_DELIMITER_SEMICOLON
                + formatNormalizedField(columns[1])
                + CSV_DELIMITER_SEMICOLON
                + formatNormalizedField(columns[2]);
    }

    private String formatNormalizedField(String rawField) {
        String trimmed = rawField.trim();
        boolean alreadyQuoted = trimmed.length() >= 2
                && trimmed.startsWith("\"")
                && trimmed.endsWith("\"");
        if (!alreadyQuoted && (trimmed.contains(CSV_DELIMITER_SEMICOLON) || trimmed.contains("\""))) {
            return "\"" + trimmed.replace("\"", "\\\"") + "\"";
        }
        return trimmed;
    }

    private String extractMerchantId(String[] columns) {
        if (columns.length != EXPECTED_COLUMNS) {
            throw new FileProcessingInvalidHeaderException(ERROR_MESSAGE_FILE_PROCESSING_INVALID_HEADER);
        }

        String lineMerchantId = columns[1].trim();
        if (lineMerchantId.isBlank()) {
            throw new FileProcessingInconsistentMerchantIdException(ERROR_MESSAGE_FILE_PROCESSING_INCONSISTENT_MERCHANT_ID);
        }
        return lineMerchantId;
    }

    private String resolveMerchantId(String currentMerchantId, String lineMerchantId) {
        if (currentMerchantId == null) {
            return lineMerchantId;
        }
        if (!currentMerchantId.equals(lineMerchantId)) {
            throw new FileProcessingInconsistentMerchantIdException(ERROR_MESSAGE_FILE_PROCESSING_INCONSISTENT_MERCHANT_ID);
        }
        return currentMerchantId;
    }

    private long incrementAndValidateRowCounter(long rowCounter) {
        long updatedCounter = rowCounter + 1;
        if (updatedCounter > fileMaxRows) {
            throw new FileProcessingFileLimitExceededException(ERROR_MESSAGE_FILE_PROCESSING_FILE_LIMIT_EXCEEDED);
        }
        return updatedCounter;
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

    private String normalizeCsvLine(String rawLine, String delimiter) {
        if (rawLine == null) {
            return null;
        }

        String sanitized = rawLine.replace("\uFEFF", "");
        char delimiterChar = delimiter.charAt(0);
        int end = sanitized.length();
        while (end > 0) {
            char current = sanitized.charAt(end - 1);
            if (current == delimiterChar || Character.isWhitespace(current)) {
                end--;
            } else {
                break;
            }
        }

        return sanitized.substring(0, end).trim();
    }

    private void validateFileExtension(FilePart file) {
        if (file == null || file.filename().isBlank()) {
            throw new FileProcessingInvalidFormatException(ERROR_MESSAGE_FILE_PROCESSING_INVALID_FORMAT);
        }

        if (!file.filename().toLowerCase().endsWith(".csv")) {
            throw new FileProcessingInvalidFormatException(ERROR_MESSAGE_FILE_PROCESSING_INVALID_FORMAT);
        }
    }

    private void validateUploadRequestType(String requestType) {
        if (requestType == null || requestType.isBlank() || !SUPPORTED_REQUEST_TYPE.equalsIgnoreCase(requestType)) {
            throw new FileProcessingInvalidRequestTypeException(ERROR_MESSAGE_FILE_PROCESSING_INVALID_REQUEST_TYPE);
        }
    }

    private Mono<MerchantDetailDTO> loadMerchant(String merchantId, String initiativeId) {
        return merchantRestClient.getMerchantDetail(merchantId, initiativeId)
                .onErrorMap(ClientExceptionWithBody.class, error ->
                        error.getHttpStatus() == org.springframework.http.HttpStatus.NOT_FOUND
                                ? new FileProcessingMerchantNotFoundException(ERROR_MESSAGE_FILE_PROCESSING_MERCHANT_NOT_FOUND)
                                : error)
                .switchIfEmpty(Mono.error(new FileProcessingMerchantNotFoundException(ERROR_MESSAGE_FILE_PROCESSING_MERCHANT_NOT_FOUND)));
    }

    private Throwable toUploadException(Throwable throwable) {
        Throwable unwrapped = Exceptions.unwrap(throwable);
        if (unwrapped instanceof ServiceException) {
            return unwrapped;
        }

        return new FileProcessingTechnicalException(ERROR_MESSAGE_FILE_PROCESSING_TECHNICAL_ERROR, unwrapped);
    }

    private record CsvValidationResult(long rows, String merchantId, String normalizedContent) {
    }

    private record UploadPersistenceContext(
            String initiativeId,
            String organizationRole,
            String requestType,
            String originalFileName,
            long requestedItemsCount,
            String merchantId,
            String businessName,
            byte[] content
    ) {
        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null || getClass() != obj.getClass()) {
                return false;
            }
            UploadPersistenceContext that = (UploadPersistenceContext) obj;
            return requestedItemsCount == that.requestedItemsCount
                    && Objects.equals(initiativeId, that.initiativeId)
                    && Objects.equals(organizationRole, that.organizationRole)
                    && Objects.equals(requestType, that.requestType)
                    && Objects.equals(originalFileName, that.originalFileName)
                    && Objects.equals(merchantId, that.merchantId)
                    && Objects.equals(businessName, that.businessName)
                    && Arrays.equals(content, that.content);
        }

        @Override
        public int hashCode() {
            int result = Objects.hash(
                    initiativeId,
                    organizationRole,
                    requestType,
                    originalFileName,
                    requestedItemsCount,
                    merchantId,
                    businessName
            );
            result = 31 * result + Arrays.hashCode(content);
            return result;
        }

        @Override
        public String toString() {
            return "UploadPersistenceContext[initiativeId=" + initiativeId
                    + ", organizationRole=" + organizationRole
                    + ", requestType=" + requestType
                    + ", originalFileName=" + originalFileName
                    + ", requestedItemsCount=" + requestedItemsCount
                    + ", merchantId=" + merchantId
                    + ", businessName=" + businessName
                    + ", content=" + Arrays.toString(content)
                    + "]";
        }
    }

    private String resolveOperatorLevel(String organizationRole) {
        if (organizationRole == null || organizationRole.isBlank()) {
            throw new FileProcessingInvalidOrganizationRoleException(ERROR_MESSAGE_INVALID_ORGANIZATION_ROLE);
        }

        if ("operator1".equalsIgnoreCase(organizationRole) || RewardBatchAssignee.L1.name().equalsIgnoreCase(organizationRole)) {
            return RewardBatchAssignee.L1.name();
        }
        if ("operator2".equalsIgnoreCase(organizationRole) || RewardBatchAssignee.L2.name().equalsIgnoreCase(organizationRole)) {
            return RewardBatchAssignee.L2.name();
        }
        if ("operator3".equalsIgnoreCase(organizationRole) || RewardBatchAssignee.L3.name().equalsIgnoreCase(organizationRole)) {
            return RewardBatchAssignee.L3.name();
        }
        if ("ope_base".equalsIgnoreCase(organizationRole)) {
            return "ope_base";
        }
        throw new FileProcessingInvalidOrganizationRoleException(ERROR_MESSAGE_INVALID_ORGANIZATION_ROLE);
    }
}
