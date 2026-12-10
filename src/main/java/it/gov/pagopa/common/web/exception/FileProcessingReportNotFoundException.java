package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_REPORT_NOT_FOUND;

public class FileProcessingReportNotFoundException extends ServiceException {
    public FileProcessingReportNotFoundException(String message) {
        super(FILE_PROCESSING_REPORT_NOT_FOUND, message);
    }
}

