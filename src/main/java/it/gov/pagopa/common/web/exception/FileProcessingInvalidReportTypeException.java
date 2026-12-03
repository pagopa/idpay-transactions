package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.INVALID_REPORT_TYPE;

public class FileProcessingInvalidReportTypeException extends ServiceException {
    public FileProcessingInvalidReportTypeException(String message) {
        super(INVALID_REPORT_TYPE, message);
    }
}

