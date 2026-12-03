package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INVALID_REQUEST_TYPE;

public class FileProcessingInvalidReportTypeException extends ServiceException {
    public FileProcessingInvalidReportTypeException(String message) {
        super(FILE_PROCESSING_INVALID_REQUEST_TYPE, message);
    }
}

