package it.gov.pagopa.idpay.transactions.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor(onConstructor_ = @JsonCreator(mode = JsonCreator.Mode.DISABLED))
public class ChecksError {

    private boolean cfError;
    private boolean productEligibilityError;
    private boolean disposalRaeeError;
    private boolean priceError;
    private boolean bonusError;
    private boolean sellerReferenceError;
    private boolean accountingDocumentError;
    private boolean genericError;
}
