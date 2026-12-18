package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.dto.DownloadRefundExportResponseDTO;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import it.gov.pagopa.idpay.transactions.storage.RefundExportBlobService;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import it.gov.pagopa.idpay.transactions.utils.Utilities;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.REFUND_EXPORT_MISSING_FILENAME;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.REFUND_EXPORT_NOT_FOUND;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_REFUND_EXPORT_MISSING_FILENAME;
import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionMessage.ERROR_MESSAGE_REFUND_EXPORT_NOT_FOUND;

import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

@Slf4j
@Service
public class RefundExportServiceImpl implements RefundExportService {

    private static final String CREATION_DATE_SORT_FIELD = "creationDate";

    private static final String REFUND_EXPORT_PATH_STORAGE_FORMAT = "initiative/%s/refund-exports/%s/%s";

    private final RefundExportPersistencePort refundExportPersistencePort;
    private final RefundExportBlobService refundExportBlobService;

    public RefundExportServiceImpl(RefundExportPersistencePort refundExportPersistencePort,
                                   RefundExportBlobService refundExportBlobService) {
        this.refundExportPersistencePort = refundExportPersistencePort;
        this.refundExportBlobService = refundExportBlobService;
    }

    @Override
    public Mono<DownloadRefundExportResponseDTO> downloadRefundExport(String initiativeId, String exportId, String organizationRole) {
        log.info("[DOWNLOAD_REFUND_EXPORT] Download requested for export {} of initiative {}",
                Utilities.sanitizeString(exportId), Utilities.sanitizeString(initiativeId));

        return refundExportPersistencePort.findByIdAndInitiativeId(exportId, initiativeId)
                .switchIfEmpty(Mono.error(new ClientExceptionWithBody(
                        HttpStatus.NOT_FOUND,
                        REFUND_EXPORT_NOT_FOUND,
                        ERROR_MESSAGE_REFUND_EXPORT_NOT_FOUND.formatted(exportId, initiativeId))))
                .flatMap(refundExport -> {
                    if (refundExport.getFileName() == null || refundExport.getFileName().isBlank()) {
                        return Mono.error(new ClientExceptionWithBody(
                                HttpStatus.INTERNAL_SERVER_ERROR,
                                REFUND_EXPORT_MISSING_FILENAME,
                                ERROR_MESSAGE_REFUND_EXPORT_MISSING_FILENAME.formatted(exportId)));
                    }
                    return registerFirstDownload(refundExport, organizationRole)
                            .flatMap(updated -> refundExportBlobService.getFileSignedUrl(
                                            REFUND_EXPORT_PATH_STORAGE_FORMAT.formatted(
                                                    initiativeId, exportId, updated.getFileName()))
                                    .map(url -> DownloadRefundExportResponseDTO.builder()
                                            .url(url)
                                            .status(updated.getStatus())
                                            .firstDownloadDate(updated.getFirstDownloadDate())
                                            .build()));
                });
    }

    // Only the first download made by an operator changes the state; any other role just downloads
    private Mono<RefundExport> registerFirstDownload(RefundExport refundExport, String organizationRole) {
        RewardBatchAssignee operatorLevel = resolveOperatorLevel(organizationRole);
        if (operatorLevel == null || RefundExportStatus.DOWNLOADED.equals(refundExport.getStatus())) {
            return Mono.just(refundExport);
        }
        refundExport.setStatus(RefundExportStatus.DOWNLOADED);
        refundExport.setOperatorLevel(operatorLevel);
        refundExport.setFirstDownloadDate(LocalDateTime.now());
        return refundExportPersistencePort.save(refundExport);
    }

    private static RewardBatchAssignee resolveOperatorLevel(String organizationRole) {
        if ("operator1".equalsIgnoreCase(organizationRole)) return RewardBatchAssignee.L1;
        if ("operator2".equalsIgnoreCase(organizationRole)) return RewardBatchAssignee.L2;
        if ("operator3".equalsIgnoreCase(organizationRole)) return RewardBatchAssignee.L3;
        return null;

    private final RefundExportPersistencePort refundExportPersistencePort;

    public RefundExportServiceImpl(RefundExportPersistencePort refundExportPersistencePort) {
        this.refundExportPersistencePort = refundExportPersistencePort;
    }

    @Override
    public Mono<Page<RefundExport>> getRefundExports(String initiativeId, Pageable pageable) {
        log.info("[GET_REFUND_EXPORTS] Fetching refund exports for initiative: {}", Utilities.sanitizeString(initiativeId));

        Pageable sortedPageable = PageRequest.of(
                pageable.getPageNumber(),
                pageable.getPageSize(),
                Sort.by(Sort.Direction.DESC, CREATION_DATE_SORT_FIELD));

        return refundExportPersistencePort.findByInitiativeId(initiativeId, sortedPageable)
                .collectList()
                .zipWith(refundExportPersistencePort.countByInitiativeId(initiativeId))
                .map(tuple -> new PageImpl<>(tuple.getT1(), sortedPageable, tuple.getT2()));
    }
}
