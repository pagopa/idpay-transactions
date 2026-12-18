package it.gov.pagopa.idpay.transactions.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class RefundExportDTO {

    private String id;
    private RefundExportStatus status;
    private String fileName;
    private LocalDateTime creationDate;
    private LocalDateTime firstDownloadDate;
    private Long numberOfBatches;
    private Long refundAmountCents;
    private String initiativeId;
    private Integer progressive;
    private RewardBatchAssignee operatorLevel;
}
