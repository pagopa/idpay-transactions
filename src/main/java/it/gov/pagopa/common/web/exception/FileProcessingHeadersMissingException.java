package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.ORGANIZATION_ROLE_ARE_MANDATORY;

public class FileProcessingHeadersMissingException extends ServiceException {
    public FileProcessingHeadersMissingException(String message) {
        super(ORGANIZATION_ROLE_ARE_MANDATORY, message);
    }
}


