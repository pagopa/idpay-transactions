package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_REQUEST;

public class FileProcessingInvalidPageRequestException extends ServiceException {
    public FileProcessingInvalidPageRequestException(String message) {
        super(FILE_PROCESSING_INVALID_REQUEST, message);
    }
}

