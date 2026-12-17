package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REQUEST_NOT_FOUND;

public class FileProcessingRequestNotFoundException extends ServiceException {
    public FileProcessingRequestNotFoundException(String message) {
        super(FILE_PROCESSING_REQUEST_NOT_FOUND, message);
    }
}

