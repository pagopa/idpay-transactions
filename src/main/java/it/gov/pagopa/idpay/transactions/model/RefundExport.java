package it.gov.pagopa.idpay.transactions.model;

import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.experimental.FieldNameConstants;

import java.time.LocalDateTime;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@FieldNameConstants
@EqualsAndHashCode(of = {"id"}, callSuper = false)
public class RefundExport {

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
