package it.gov.pagopa.idpay.transactions.storage;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@Data
@ConfigurationProperties(prefix = "blobstorage")
public class BlobStorageProperties {

  private String storageAccountName;
  private String containerReference;
  private String fileProcessingContainerReference;
  private String csvContainerReference;
  private Integer invoiceTokenDurationSeconds;
  private String reportsTransactionsContainerReference;
  private String reportsUserDetailsContainerReference;
  private String reportsMerchantBatchContainerReference;
  private String refundExportsContainerReference;
}
