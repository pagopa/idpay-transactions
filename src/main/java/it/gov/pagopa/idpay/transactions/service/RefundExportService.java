package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.idpay.transactions.dto.DownloadRefundExportResponseDTO;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import reactor.core.publisher.Mono;

public interface RefundExportService {

    Mono<Page<RefundExport>> getRefundExports(String initiativeId, Pageable pageable);

    Mono<DownloadRefundExportResponseDTO> downloadRefundExport(String initiativeId, String exportId, String organizationRole);

}
