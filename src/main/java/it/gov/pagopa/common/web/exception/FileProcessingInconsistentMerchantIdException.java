package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_INCONSISTENT_MERCHANT_ID;

public class FileProcessingInconsistentMerchantIdException extends ServiceException {
    public FileProcessingInconsistentMerchantIdException(String message) {
        super(FILE_PROCESSING_INCONSISTENT_MERCHANT_ID, message);
    }
}

