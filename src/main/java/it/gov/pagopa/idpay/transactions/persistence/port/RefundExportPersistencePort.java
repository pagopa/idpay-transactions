package it.gov.pagopa.idpay.transactions.persistence.port;

import it.gov.pagopa.idpay.transactions.model.RefundExport;
import java.util.List;
import org.springframework.data.domain.Pageable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface RefundExportPersistencePort {

    Mono<RefundExport> save(RefundExport refundExport);

    Mono<RefundExport> findByIdAndInitiativeId(String id, String initiativeId);

    /** Ordered by creationDate DESC (then id) unless the pageable carries its own sort. */
    Flux<RefundExport> findByInitiativeId(String initiativeId, Pageable pageable);

    Mono<Long> countByInitiativeId(String initiativeId);

    Mono<Integer> nextDischargeNumber();

    Mono<RefundExport> completeExportAndTransitionBatches(RefundExport refundExport, List<String> batchIds);
}
