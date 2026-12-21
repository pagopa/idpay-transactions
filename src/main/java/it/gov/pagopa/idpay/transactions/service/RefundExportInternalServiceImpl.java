package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.connector.rest.MerchantRestClient;
import it.gov.pagopa.idpay.transactions.connector.rest.dto.MerchantDetailDTO;
import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.CompleteRefundExportResponse;
import it.gov.pagopa.idpay.transactions.dto.refundexport.DistinctMerchantDTO;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsRequest;
import it.gov.pagopa.idpay.transactions.dto.refundexport.PrepareRefundExportsResponse;
import it.gov.pagopa.idpay.transactions.dto.refundexport.RefundExportBatchItemDTO;
import it.gov.pagopa.idpay.transactions.dto.refundexport.RefundExportChunkDTO;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.model.RewardBatch;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import it.gov.pagopa.idpay.transactions.persistence.port.RewardBatchLifecyclePort;
import it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode;
import it.gov.pagopa.idpay.transactions.utils.Utilities;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Service
@RequiredArgsConstructor
@Slf4j
public class RefundExportInternalServiceImpl implements RefundExportInternalService {

    static final int MAX_ROWS_PER_FILE = 900;
    private static final int MERCHANT_FETCH_CONCURRENCY = 8;
    private static final String REFUND_EXPORT_PATH_STORAGE_FORMAT = "initiative/%s/refund-exports/%s/%s";

    private final RewardBatchLifecyclePort rewardBatchLifecyclePort;
    private final RefundExportPersistencePort refundExportPersistencePort;
    private final MerchantRestClient merchantRestClient;

    @Override
    public Mono<PrepareRefundExportsResponse> prepare(String initiativeId, PrepareRefundExportsRequest request) {
        if (initiativeId == null || initiativeId.isBlank()) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    ExceptionCode.REWARD_BATCH_INVALID_REQUEST,
                    "initiativeId is mandatory"
            ));
        }
        int maxRows = (request != null && request.maxRowsPerFile() != null)
                ? request.maxRowsPerFile()
                : MAX_ROWS_PER_FILE;
        if (maxRows < 1 || maxRows > MAX_ROWS_PER_FILE) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    ExceptionCode.REWARD_BATCH_INVALID_REQUEST,
                    "maxRowsPerFile must be between 1 and " + MAX_ROWS_PER_FILE
            ));
        }

        return rewardBatchLifecyclePort
                .findDeliverableBatches(initiativeId, PageRequest.of(0, Integer.MAX_VALUE, Sort.by("id").ascending()))
                .collectList()
                .flatMap(batches -> {
                    if (batches.isEmpty()) {
                        log.info("[REFUND_EXPORT_PREPARE] No APPROVED deliverable batches found for initiativeId={}",
                                Utilities.sanitizeString(initiativeId));
                        return Mono.just(new PrepareRefundExportsResponse(List.of(), List.of()));
                    }
                    return buildPreparedExports(initiativeId, batches, maxRows);
                });
    }

    private Mono<PrepareRefundExportsResponse> buildPreparedExports(
            String initiativeId,
            List<RewardBatch> batches,
            int maxRows
    ) {
        List<String> merchantIds = batches.stream()
                .map(RewardBatch::getMerchantId)
                .filter(Objects::nonNull)
                .distinct()
                .toList();

        return Flux.fromIterable(merchantIds)
                .flatMap(merchantId -> merchantRestClient.getMerchantDetail(merchantId, initiativeId)
                                .switchIfEmpty(Mono.error(new ClientExceptionWithBody(
                                        HttpStatus.NOT_FOUND,
                                        ExceptionCode.REWARD_BATCH_INVALID_MERCHANT,
                                        "Merchant detail not found for merchantId=" + merchantId
                                )))
                                .map(detail -> Map.entry(merchantId, detail)),
                        MERCHANT_FETCH_CONCURRENCY)
                .collectMap(Map.Entry::getKey, Map.Entry::getValue)
                .flatMap(merchantDetails -> {
                    List<DistinctMerchantDTO> distinctMerchants = merchantIds.stream()
                            .map(merchantId -> toDistinctMerchant(merchantId, merchantDetails.get(merchantId)))
                            .toList();

                    List<List<RewardBatch>> partitions = partition(batches, maxRows);
                    return Flux.fromIterable(partitions)
                            .concatMap(chunkBatches -> buildChunk(initiativeId, chunkBatches, merchantDetails))
                            .collectList()
                            .map(chunks -> {
                                log.info("[REFUND_EXPORT_PREPARE] Prepared {} chunk(s) for {} batch(es), initiativeId={}",
                                        chunks.size(), batches.size(), Utilities.sanitizeString(initiativeId));
                                return new PrepareRefundExportsResponse(distinctMerchants, chunks);
                            });
                });
    }

    private Mono<RefundExportChunkDTO> buildChunk(
            String initiativeId,
            List<RewardBatch> chunkBatches,
            Map<String, MerchantDetailDTO> merchantDetails
    ) {
        return refundExportPersistencePort.nextDischargeNumber()
                .map(numeroScarico -> {
                    int expectedCount = chunkBatches.size();
                    List<String> batchIds = new ArrayList<>(expectedCount);
                    List<RefundExportBatchItemDTO> items = new ArrayList<>(expectedCount);
                    long totalAmountCents = 0L;

                    for (int i = 0; i < expectedCount; i++) {
                        RewardBatch batch = chunkBatches.get(i);
                        MerchantDetailDTO detail = merchantDetails.get(batch.getMerchantId());
                        long amountCents = batch.getApprovedAmountCents() != null ? batch.getApprovedAmountCents() : 0L;
                        totalAmountCents += amountCents;
                        batchIds.add(batch.getId());

                        items.add(new RefundExportBatchItemDTO(
                                initiativeId,
                                batch.getId(),
                                batch.getMerchantId(),
                                safeTrim(detail != null ? detail.getFiscalCode() : null),
                                safeTrim(detail != null ? detail.getVatNumber() : null),
                                resolveBusinessName(batch, detail),
                                normalizeIban(detail != null ? detail.getIban() : null),
                                amountCents,
                                i + 1,
                                expectedCount
                        ));
                    }

                    String exportId = UUID.randomUUID().toString();
                    return new RefundExportChunkDTO(
                            exportId,
                            numeroScarico,
                            (long) expectedCount,
                            totalAmountCents,
                            batchIds,
                            items
                    );
                });
    }

    @Override
    public Mono<CompleteRefundExportResponse> complete(String initiativeId, CompleteRefundExportRequest request) {
        if (initiativeId == null || initiativeId.isBlank() || request == null) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    ExceptionCode.REWARD_BATCH_INVALID_REQUEST,
                    "initiativeId and request body are mandatory"
            ));
        }
        if (request.numberOfBatches() != request.batchIds().size()
                || new HashSet<>(request.batchIds()).size() != request.batchIds().size()) {
            return Mono.error(new ClientExceptionWithBody(
                    HttpStatus.BAD_REQUEST,
                    ExceptionCode.REWARD_BATCH_INVALID_REQUEST,
                    "batchIds must be distinct and match numberOfBatches"
            ));
        }

        String exportId = (request.exportId() != null && !request.exportId().isBlank())
                ? request.exportId().trim()
                : null;
        if (exportId != null) {
            if (!isValidUuid(exportId)) {
                return Mono.error(new ClientExceptionWithBody(
                        HttpStatus.BAD_REQUEST,
                        ExceptionCode.REWARD_BATCH_INVALID_REQUEST,
                        "exportId must be a valid UUID"
                ));
            }
            if (request.blobPath() != null && !request.blobPath().isBlank()) {
                String expectedBlobPath = REFUND_EXPORT_PATH_STORAGE_FORMAT.formatted(
                        initiativeId, exportId, request.fileName().trim());
                if (!expectedBlobPath.equals(request.blobPath().trim())) {
                    return Mono.error(new ClientExceptionWithBody(
                            HttpStatus.BAD_REQUEST,
                            ExceptionCode.REWARD_BATCH_INVALID_REQUEST,
                            "blobPath does not match expected export storage path"
                    ));
                }
            }
        }
        RefundExport refundExport = RefundExport.builder()
                .id(exportId)
                .status(RefundExportStatus.NOT_DOWNLOADED)
                .fileName(request.fileName().trim())
                .creationDate(LocalDateTime.now(ZoneOffset.UTC))
                .firstDownloadDate(null)
                .numberOfBatches(request.numberOfBatches())
                .refundAmountCents(request.refundAmountCents())
                .initiativeId(initiativeId)
                .progressive(request.numeroScarico())
                .build();

        return refundExportPersistencePort.completeExportAndTransitionBatches(refundExport, request.batchIds())
                .map(saved -> {
                    log.info("[REFUND_EXPORT_COMPLETE] Completed exportId={}, numeroScarico={}, batches={}, initiativeId={}",
                            saved.getId(), saved.getProgressive(), saved.getNumberOfBatches(),
                            Utilities.sanitizeString(initiativeId));
                    return new CompleteRefundExportResponse(
                            saved.getId(),
                            saved.getStatus(),
                            saved.getProgressive(),
                            saved.getFileName(),
                            saved.getNumberOfBatches(),
                            saved.getRefundAmountCents(),
                            saved.getCreationDate()
                    );
                });
    }

    private static DistinctMerchantDTO toDistinctMerchant(String merchantId, MerchantDetailDTO detail) {
        return new DistinctMerchantDTO(
                merchantId,
                safeTrim(detail != null ? detail.getFiscalCode() : null),
                safeTrim(detail != null ? detail.getVatNumber() : null)
        );
    }

    private static String resolveBusinessName(RewardBatch batch, MerchantDetailDTO detail) {
        if (detail != null && detail.getBusinessName() != null && !detail.getBusinessName().isBlank()) {
            return detail.getBusinessName().trim();
        }
        return safeTrim(batch.getBusinessName());
    }

    private static String normalizeIban(String iban) {
        if (iban == null) {
            return "";
        }
        return iban.replace(" ", "").toUpperCase(Locale.ROOT);
    }

    private static String safeTrim(String value) {
        return value == null ? "" : value.trim();
    }

    private static boolean isValidUuid(String value) {
        try {
            return UUID.fromString(value).toString().equals(value);
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static List<List<RewardBatch>> partition(List<RewardBatch> items, int chunkSize) {
        List<List<RewardBatch>> partitions = new ArrayList<>();
        for (int i = 0; i < items.size(); i += chunkSize) {
            partitions.add(items.subList(i, Math.min(i + chunkSize, items.size())));
        }
        return partitions;
    }
}

