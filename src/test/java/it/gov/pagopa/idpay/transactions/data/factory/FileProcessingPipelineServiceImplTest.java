package it.gov.pagopa.idpay.transactions.data.factory;

import com.azure.core.http.rest.Response;
import com.azure.core.util.Context;
import com.azure.resourcemanager.datafactory.DataFactoryManager;
import com.azure.resourcemanager.datafactory.models.CreateRunResponse;
import com.azure.resourcemanager.datafactory.models.Pipelines;
import it.gov.pagopa.idpay.transactions.exception.AzureConnectingErrorException;
import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FileProcessingPipelineServiceImplTest {

    @Mock
    private DataFactoryManager dataFactoryManager;

    @Mock
    private Pipelines pipelines;

    @Mock
    private Response<CreateRunResponse> response;

    @Mock
    private CreateRunResponse createRunResponse;

    private FileProcessingPipelineServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new FileProcessingPipelineServiceImpl(
                dataFactoryManager,
                "resourceGroup",
                "factoryName",
                "idpay_reward_trx_conditional_update",
                0,
                "refund",
                500
        );
    }

    @Test
    void triggerFileProcessingPipelineShouldUseConfiguredPipelineAndParameters() {
        FileProcessingRequest request = FileProcessingRequest.builder()
                .id("request-id")
                .initiativeId("initiative-id")
                .requestType("TRANSACTIONS_REVOKE")
                .requestFileName("Decadute_01012026_101112123.csv")
                .originalFileName("input.csv")
                .merchantId("merchant-1")
                .operatorLevel("operator1")
                .build();

        when(dataFactoryManager.pipelines()).thenReturn(pipelines);
        when(pipelines.createRunWithResponse(
                anyString(), anyString(), anyString(), isNull(), eq(false),
                isNull(), eq(false), anyMap(), eq(Context.NONE)
        )).thenReturn(response);
        when(response.getStatusCode()).thenReturn(200);
        when(response.getValue()).thenReturn(createRunResponse);
        when(createRunResponse.runId()).thenReturn("run-id");

        StepVerifier.create(service.triggerFileProcessingPipeline(request))
                .expectNext("run-id")
                .verifyComplete();

        verify(pipelines).createRunWithResponse(
                eq("resourceGroup"),
                eq("factoryName"),
                eq("idpay_reward_trx_conditional_update"),
                isNull(),
                eq(false),
                isNull(),
                eq(false),
                eq(java.util.Map.of(
                        "requestId", "request-id",
                        "initiativeId", "initiative-id",
                        "requestType", "TRANSACTIONS_REVOKE",
                        "requestFileName", "Decadute_01012026_101112123.csv",
                        "reportFileName", "",
                        "containerName", "refund",
                        "batchSize", 500,
                        "originalFileName", "input.csv",
                        "merchantId", "merchant-1",
                        "operatorLevel", "operator1"
                )),
                eq(Context.NONE)
        );
    }

    @Test
    void triggerFileProcessingPipelineShouldFailWhenPipelineNameMissing() {
        FileProcessingPipelineServiceImpl missingPipelineService = new FileProcessingPipelineServiceImpl(
                dataFactoryManager,
                "resourceGroup",
                "factoryName",
                "   ",
                0,
                "refund",
                500
        );

        StepVerifier.create(missingPipelineService.triggerFileProcessingPipeline(FileProcessingRequest.builder().id("r1").build()))
                .expectErrorSatisfies(error -> {
                    IllegalStateException exception = (IllegalStateException) error;
                    assertEquals("Missing app.data-factory.pipeline-file-processing-name configuration", exception.getMessage());
                })
                .verify();

        verifyNoInteractions(dataFactoryManager);
    }

    @Test
    void triggerFileProcessingPipelineShouldWrapStatusError() {
        when(dataFactoryManager.pipelines()).thenReturn(pipelines);
        when(pipelines.createRunWithResponse(
                anyString(), anyString(), anyString(), any(), anyBoolean(),
                any(), anyBoolean(), anyMap(), any()
        )).thenReturn(response);
        when(response.getStatusCode()).thenReturn(503);

        StepVerifier.create(service.triggerFileProcessingPipeline(FileProcessingRequest.builder().id("request-id").build()))
                .expectErrorSatisfies(error -> {
                    AzureConnectingErrorException exception = (AzureConnectingErrorException) error;
                    assertEquals("Failed to trigger file-processing ADF pipeline after 1 attempts", exception.getMessage());
                    assertEquals("ADF createRun failed. HTTP status: 503", exception.getCause().getMessage());
                    org.junit.jupiter.api.Assertions.assertFalse(exception.isDefinitiveRejection());
                })
                .verify();
    }

    @Test
    void triggerFileProcessingPipelineShouldMarkClientRejectionAsDefinitive() {
        when(dataFactoryManager.pipelines()).thenReturn(pipelines);
        when(pipelines.createRunWithResponse(
                anyString(), anyString(), anyString(), any(), anyBoolean(),
                any(), anyBoolean(), anyMap(), any()
        )).thenReturn(response);
        when(response.getStatusCode()).thenReturn(400);

        StepVerifier.create(service.triggerFileProcessingPipeline(FileProcessingRequest.builder().id("request-id").build()))
                .expectErrorSatisfies(error -> {
                    AzureConnectingErrorException exception = (AzureConnectingErrorException) error;
                    assertEquals("ADF createRun failed. HTTP status: 400", exception.getCause().getMessage());
                    org.junit.jupiter.api.Assertions.assertTrue(exception.isDefinitiveRejection());
                })
                .verify();
    }

    @Test
    void triggerFileProcessingPipelineShouldFailForEmptyBody() {
        when(dataFactoryManager.pipelines()).thenReturn(pipelines);
        when(pipelines.createRunWithResponse(
                anyString(), anyString(), anyString(), any(), anyBoolean(),
                any(), anyBoolean(), anyMap(), any()
        )).thenReturn(response);
        when(response.getStatusCode()).thenReturn(200);
        when(response.getValue()).thenReturn(null);

        StepVerifier.create(service.triggerFileProcessingPipeline(FileProcessingRequest.builder().id("request-id\n").build()))
                .expectErrorSatisfies(error -> {
                    AzureConnectingErrorException exception = (AzureConnectingErrorException) error;
                    assertEquals("Failed to trigger file-processing ADF pipeline after 1 attempts", exception.getMessage());
                    assertEquals("ADF createRun returned empty body", exception.getCause().getMessage());
                })
                .verify();
    }
}

