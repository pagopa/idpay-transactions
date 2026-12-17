package it.gov.pagopa.idpay.transactions.exception;

public class AzureConnectingErrorException extends RuntimeException{

    private final boolean definitiveRejection;

    public AzureConnectingErrorException(String message, Throwable failure) {
        this(message, failure, false);
    }

    public AzureConnectingErrorException(String message, Throwable failure, boolean definitiveRejection) {
        super(message, failure);
        this.definitiveRejection = definitiveRejection;
    }

    public boolean isDefinitiveRejection() {
        return definitiveRejection;
    }
}
