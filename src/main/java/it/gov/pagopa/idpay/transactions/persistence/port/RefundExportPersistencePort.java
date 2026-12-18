package it.gov.pagopa.idpay.transactions.persistence.port;

import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import java.util.List;
import java.time.LocalDateTime;
import org.springframework.data.domain.Pageable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface RefundExportPersistencePort {

    Mono<RefundExport> save(RefundExport refundExport);

    Mono<RefundExport> findByIdAndInitiativeId(String id, String initiativeId);

    /**
     * Atomically moves the export from NOT_DOWNLOADED to DOWNLOADED, storing operator level and date.
     * If another request already performed the transition nothing is overwritten.
     * Emits the persisted export in both cases, or nothing if it does not exist.
     */
    Mono<RefundExport> registerFirstDownload(String id, String initiativeId, RewardBatchAssignee operatorLevel, LocalDateTime firstDownloadDate);

    /** Ordered by creationDate DESC (then id) unless the pageable carries its own sort. */
    Flux<RefundExport> findByInitiativeId(String initiativeId, Pageable pageable);

    Mono<Long> countByInitiativeId(String initiativeId);

    Mono<Integer> nextDischargeNumber();

    Mono<RefundExport> completeExportAndTransitionBatches(RefundExport refundExport, List<String> batchIds);
}
