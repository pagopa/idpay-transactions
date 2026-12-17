package it.gov.pagopa.idpay.transactions.persistence.sql;

import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.persistence.sql.generated.tables.records.RefundExportsRecord;
import org.springframework.stereotype.Component;

@Component
public class RefundExportSqlMapper {

    RefundExportEntity toEntity(RefundExport refundExport) {
        return new RefundExportEntity(
                refundExport.getId(),
                refundExport.getStatus().name(),
                refundExport.getFileName(),
                refundExport.getCreationDate(),
                refundExport.getFirstDownloadDate(),
                refundExport.getNumberOfBatches(),
                refundExport.getRefundAmountCents(),
                refundExport.getInitiativeId(),
                refundExport.getProgressive(),
                refundExport.getOperatorLevel() == null ? null : refundExport.getOperatorLevel().name()
        );
    }

    RefundExport fromEntity(RefundExportEntity entity) {
        return RefundExport.builder()
                .id(entity.id())
                .status(RefundExportStatus.valueOf(entity.status()))
                .fileName(entity.fileName())
                .creationDate(entity.creationDate())
                .firstDownloadDate(entity.firstDownloadDate())
                .numberOfBatches(entity.numberOfBatches())
                .refundAmountCents(entity.refundAmountCents())
                .initiativeId(entity.initiativeId())
                .progressive(entity.progressive())
                .operatorLevel(entity.operatorLevel() == null ? null : RewardBatchAssignee.valueOf(entity.operatorLevel()))
                .build();
    }

    RefundExport fromRecord(RefundExportsRecord refundExportsRecord) {
        return fromEntity(new RefundExportEntity(
                refundExportsRecord.getId(),
                refundExportsRecord.getStatus(),
                refundExportsRecord.getFileName(),
                refundExportsRecord.getCreationDate(),
                refundExportsRecord.getFirstDownloadDate(),
                refundExportsRecord.getNumberOfBatches(),
                refundExportsRecord.getRefundAmountCents(),
                refundExportsRecord.getInitiativeId(),
                refundExportsRecord.getProgressive(),
                refundExportsRecord.getOperatorLevel()
        ));
    }
}
