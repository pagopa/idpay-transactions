package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.REPORT_TYPE_REQUIRED;

public class FileProcessingRequestTypeRequiredException extends ServiceException {
    public FileProcessingRequestTypeRequiredException(String message) {
        super(REPORT_TYPE_REQUIRED, message);
    }
}

