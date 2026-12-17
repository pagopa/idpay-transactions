package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_EMPTY_FILE;

public class FileProcessingEmptyFileException extends ServiceException {
    public FileProcessingEmptyFileException(String message) {
        super(FILE_PROCESSING_EMPTY_FILE, message);
    }
}

