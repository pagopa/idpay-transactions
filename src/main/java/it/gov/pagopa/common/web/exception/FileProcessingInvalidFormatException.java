package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_FORMAT;

public class FileProcessingInvalidFormatException extends ServiceException {
    public FileProcessingInvalidFormatException(String message) {
        super(FILE_PROCESSING_INVALID_FORMAT, message);
    }
}

