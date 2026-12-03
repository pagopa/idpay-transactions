package it.gov.pagopa.common.web.exception;

public class FileProcessingInvalidPageRequestException extends ServiceException {
    public FileProcessingInvalidPageRequestException(String message) {
        super("INVALID_REQUEST", message);
    }
}

