package it.gov.pagopa.idpay.transactions.persistence.sql;

import java.time.LocalDateTime;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

@Table("refund_exports")
public record RefundExportEntity(
        @Id String id,
        @Column("status") String status,
        @Column("file_name") String fileName,
        @Column("creation_date") LocalDateTime creationDate,
        @Column("first_download_date") LocalDateTime firstDownloadDate,
        @Column("number_of_batches") Long numberOfBatches,
        @Column("refund_amount_cents") Long refundAmountCents,
        @Column("initiative_id") String initiativeId,
        @Column("progressive") Integer progressive,
        @Column("operator_level") String operatorLevel
        ) {
}
