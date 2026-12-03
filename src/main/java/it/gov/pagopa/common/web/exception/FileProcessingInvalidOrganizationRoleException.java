package it.gov.pagopa.common.web.exception;

import static it.gov.pagopa.idpay.transactions.utils.ExceptionConstants.ExceptionCode.INVALID_ORGANIZATION_ROLE;

public class FileProcessingInvalidOrganizationRoleException extends ServiceException {
    public FileProcessingInvalidOrganizationRoleException(String message) {
        super(INVALID_ORGANIZATION_ROLE, message);
    }
}

