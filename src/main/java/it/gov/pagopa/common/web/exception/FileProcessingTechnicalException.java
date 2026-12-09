package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_TECHNICAL_ERROR;

public class FileProcessingTechnicalException extends ServiceException {
    public FileProcessingTechnicalException(String message, Throwable ex) {
        super(FILE_PROCESSING_TECHNICAL_ERROR, message, false, ex);
    }
}

