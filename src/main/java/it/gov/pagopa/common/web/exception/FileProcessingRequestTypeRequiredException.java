package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REQUEST_TYPE_REQUIRED;

public class FileProcessingRequestTypeRequiredException extends ServiceException {
    public FileProcessingRequestTypeRequiredException(String message) {
        super(FILE_PROCESSING_REQUEST_TYPE_REQUIRED, message);
    }
}

