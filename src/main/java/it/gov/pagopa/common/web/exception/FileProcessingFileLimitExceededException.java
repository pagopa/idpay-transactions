package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_FILE_LIMIT_EXCEEDED;

public class FileProcessingFileLimitExceededException extends ServiceException {
    public FileProcessingFileLimitExceededException(String message) {
        super(FILE_PROCESSING_FILE_LIMIT_EXCEEDED, message);
    }
}

