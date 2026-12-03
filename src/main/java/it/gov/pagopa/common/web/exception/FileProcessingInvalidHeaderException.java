package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_HEADER;

public class FileProcessingInvalidHeaderException extends ServiceException {
    public FileProcessingInvalidHeaderException(String message) {
        super(FILE_PROCESSING_INVALID_HEADER, message);
    }
}

