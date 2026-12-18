package it.gov.pagopa.idpay.transactions.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class RefundExportListDTO {
    private List<RefundExportDTO> refundExports;
    private int page;
    private int size;
    private long totalElements;
    private int totalPages;
}
