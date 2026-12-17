package it.gov.pagopa.idpay.transactions.data.factory;

import com.azure.core.http.rest.Response;
import com.azure.core.util.Context;
import com.azure.resourcemanager.datafactory.DataFactoryManager;
import com.azure.resourcemanager.datafactory.models.CreateRunResponse;
import it.gov.pagopa.idpay.transactions.exception.AzureConnectingErrorException;
import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Service
@Slf4j
public class FileProcessingPipelineServiceImpl implements FileProcessingPipelineService {

    private static final String REQUEST_ID = "requestId";
    private static final String INITIATIVE_ID = "initiativeId";
    private static final String REQUEST_TYPE = "requestType";
    private static final String REQUEST_FILE_NAME = "requestFileName";
    private static final String REPORT_FILE_NAME = "reportFileName";
    private static final String CONTAINER_NAME = "containerName";
    private static final String BATCH_SIZE = "batchSize";
    private static final String ORIGINAL_FILE_NAME = "originalFileName";
    private static final String MERCHANT_ID = "merchantId";
    private static final String OPERATOR_LEVEL = "operatorLevel";
    private static final Pattern HTTP_STATUS_PATTERN = Pattern.compile("(?:HTTP status:|Status code)\\s*(\\d{3})");

    private final DataFactoryManager dataFactoryManager;
    private final String resourceGroup;
    private final String factoryName;
    private final String pipelineName;
    private final int maxRetries;
    private final String fileProcessingContainerName;
    private final int fileProcessingBatchSize;

    public FileProcessingPipelineServiceImpl(
            DataFactoryManager dataFactoryManager,
            @Value("${app.data-factory.resource-group}") String resourceGroup,
            @Value("${app.data-factory.factory-name}") String factoryName,
            @Value("${app.data-factory.pipeline-file-processing-name:}") String pipelineName,
            @Value("${app.data-factory.max-retries}") int maxRetries,
            @Value("${blobStorage.fileProcessingContainerReference:}") String fileProcessingContainerName,
            @Value("${app.file-processing.batch-size:500}") int fileProcessingBatchSize
    ) {
        this.dataFactoryManager = dataFactoryManager;
        this.resourceGroup = resourceGroup;
        this.factoryName = factoryName;
        this.pipelineName = pipelineName;
        this.maxRetries = maxRetries;
        this.fileProcessingContainerName = fileProcessingContainerName;
        this.fileProcessingBatchSize = fileProcessingBatchSize;
    }

    @Override
    public Mono<String> triggerFileProcessingPipeline(FileProcessingRequest request) {
        if (pipelineName == null || pipelineName.isBlank()) {
            return Mono.error(new IllegalStateException("Missing app.data-factory.pipeline-file-processing-name configuration"));
        }

        return triggerPipeline(createParameters(request), request.getId());
    }

    private Map<String, Object> createParameters(FileProcessingRequest request) {
        HashMap<String, Object> parameters = new HashMap<>();
        parameters.put(REQUEST_ID, request.getId());
        parameters.put(INITIATIVE_ID, request.getInitiativeId());
        parameters.put(REQUEST_TYPE, request.getRequestType());
        parameters.put(REQUEST_FILE_NAME, request.getRequestFileName());
        parameters.put(REPORT_FILE_NAME, "");
        parameters.put(BATCH_SIZE, fileProcessingBatchSize);
        parameters.put(ORIGINAL_FILE_NAME, request.getOriginalFileName());
        parameters.put(MERCHANT_ID, request.getMerchantId());
        parameters.put(OPERATOR_LEVEL, request.getOperatorLevel());
        if (fileProcessingContainerName != null && !fileProcessingContainerName.isBlank()) {
            parameters.put(CONTAINER_NAME, fileProcessingContainerName);
        }
        return parameters;
    }

    private Mono<String> triggerPipeline(Map<String, Object> parameters, String contextId) {
        Mono<String> callMono = Mono.fromCallable(() -> {
                    log.info("[CALLING_DATA_FACTORY] Starting file-processing pipeline for {}", sanitizeForLog(contextId));
                    Response<CreateRunResponse> resp = dataFactoryManager.pipelines().createRunWithResponse(
                            resourceGroup,
                            factoryName,
                            pipelineName,
                            null,
                            false,
                            null,
                            false,
                            parameters,
                            Context.NONE);

                    int status = resp.getStatusCode();
                    if (status < 200 || status >= 300) {
                        throw new IllegalStateException("ADF createRun failed. HTTP status: " + status);
                    }

                    CreateRunResponse body = resp.getValue();
                    if (body == null) {
                        throw new IllegalStateException("ADF createRun returned empty body");
                    }

                    log.info("[CALLING_DATA_FACTORY] File-processing pipeline triggered for {}. Run ID: {}",
                            sanitizeForLog(contextId), body.runId());
                    return body.runId();
                })
                .subscribeOn(Schedulers.boundedElastic());

        return Mono.defer(() -> {
            java.util.concurrent.atomic.AtomicBoolean uncertainOutcome = new java.util.concurrent.atomic.AtomicBoolean();
            return callMono
                    .doOnError(error -> {
                        if (!isDefinitiveAdfRejection(error)) {
                            uncertainOutcome.set(true);
                        }
                    })
                    .retryWhen(Retry.fixedDelay(maxRetries, Duration.ofSeconds(1))
                            .filter(this::isDefinitiveAdfRejection)
                            .onRetryExhaustedThrow((spec, signal) ->
                                    new AzureConnectingErrorException(
                                            "Failed to trigger file-processing ADF pipeline after " + (maxRetries + 1) + " attempts",
                                            signal.failure(),
                                            !uncertainOutcome.get() && isDefinitiveAdfRejection(signal.failure())
                                    )
                            )
                    )
                    .onErrorMap(error -> error instanceof AzureConnectingErrorException
                            ? error
                            : new AzureConnectingErrorException(
                                    "File-processing ADF pipeline trigger outcome is uncertain",
                                    error,
                                    false
                            ));
        });
    }

    private boolean isDefinitiveAdfRejection(Throwable error) {
        Integer status = extractHttpStatus(error);
        if (status == null) {
            return false;
        }
        return status >= 400 && status < 500 && status != 408 && status != 429;
    }

    private Integer extractHttpStatus(Throwable error) {
        Throwable current = error;
        while (current != null) {
            Integer status = parseStatusFromMessage(current.getMessage());
            if (status != null) {
                return status;
            }
            current = current.getCause();
        }
        return null;
    }

    private Integer parseStatusFromMessage(String message) {
        if (message == null || message.isBlank()) {
            return null;
        }
        Matcher matcher = HTTP_STATUS_PATTERN.matcher(message);
        if (!matcher.find()) {
            return null;
        }
        return Integer.parseInt(matcher.group(1));
    }

    private String sanitizeForLog(String value) {
        if (value == null) {
            return null;
        }
        return value.replace('\n', '_').replace('\r', '_');
    }
}

