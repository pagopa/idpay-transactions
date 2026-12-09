package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.FILE_PROCESSING_MERCHANT_NOT_FOUND;

public class FileProcessingMerchantNotFoundException extends ServiceException {
    public FileProcessingMerchantNotFoundException(String message) {
        super(FILE_PROCESSING_MERCHANT_NOT_FOUND, message);
    }
}

