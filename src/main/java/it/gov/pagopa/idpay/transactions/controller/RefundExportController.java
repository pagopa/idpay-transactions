package it.gov.pagopa.idpay.transactions.controller;

import it.gov.pagopa.idpay.transactions.dto.RefundExportListDTO;
import org.springframework.data.domain.Pageable;
import org.springframework.data.web.PageableDefault;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import reactor.core.publisher.Mono;

@RequestMapping("/idpay/merchant/portal")
public interface RefundExportController {

    @GetMapping("/initiatives/{initiativeId}/refund-exports")
    Mono<RefundExportListDTO> getRefundExports(
            @PathVariable("initiativeId") String initiativeId,
            @PageableDefault Pageable pageable
    );
}
