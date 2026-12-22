package it.gov.pagopa.idpay.transactions.dto.refundexport;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;
public record CompleteRefundExportRequest(
        @NotNull @Min(1) @Max(9999999) Integer numeroScarico,
        @NotBlank String fileName,
        String blobPath,
        @NotNull @Min(1) @Max(900) Long numberOfBatches,
        @NotNull @Min(1) Long refundAmountCents,
        @NotEmpty @Size(max = 900) List<@NotBlank String> batchIds,
        @NotBlank String exportId
) {
    public CompleteRefundExportRequest(
            Integer numeroScarico,
            String fileName,
            String blobPath,
            Long numberOfBatches,
            Long refundAmountCents,
            List<String> batchIds
    ) {
        this(numeroScarico, fileName, blobPath, numberOfBatches, refundAmountCents, batchIds, null);
    }
}
