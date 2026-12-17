package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REQUEST_MISSING_FILENAME;

public class FileProcessingRequestMissingFilenameException extends ServiceException {
    public FileProcessingRequestMissingFilenameException(String message) {
        super(FILE_PROCESSING_REQUEST_MISSING_FILENAME, message);
    }
}

