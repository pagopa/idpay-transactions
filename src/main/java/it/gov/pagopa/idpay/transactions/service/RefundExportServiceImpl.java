package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import it.gov.pagopa.idpay.transactions.utils.Utilities;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

@Slf4j
@Service
public class RefundExportServiceImpl implements RefundExportService {

    private static final String CREATION_DATE_SORT_FIELD = "creationDate";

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
