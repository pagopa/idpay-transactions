package it.gov.pagopa.idpay.transactions.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class FileProcessingRequestDTO {
    private String id;
    private String requestType;
    private String initiativeId;
    private String status;
    private String requestFileName;
    private LocalDateTime requestDate;
    private LocalDateTime elaborationDate;
    private String merchantId;
    private String businessName;
    private Long requestedItemsCount;
    private Long processedItemsCount;
    private String operatorLevel;
    private String originalFileName;
    private String reportFileName;
}

