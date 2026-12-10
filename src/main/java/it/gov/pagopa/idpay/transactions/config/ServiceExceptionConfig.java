package it.gov.pagopa.idpay.transactions.config;

import it.gov.pagopa.common.web.exception.*;
import it.gov.pagopa.common.web.exception.ServiceException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class ServiceExceptionConfig {
    @Bean
    public Map<Class<? extends ServiceException>, HttpStatus> serviceExceptionMapper() {
        Map<Class<? extends ServiceException>, HttpStatus> exceptionMap = new HashMap<>();

        // NOT FOUND
        exceptionMap.put(RewardBatchNotFound.class, HttpStatus.NOT_FOUND);
        exceptionMap.put(FileProcessingRequestNotFoundException.class, HttpStatus.NOT_FOUND);
        exceptionMap.put(FileProcessingReportNotFoundException.class, HttpStatus.NOT_FOUND);

        // FORBIDDEN
        exceptionMap.put(RoleNotAllowedForL1PromotionException.class, HttpStatus.FORBIDDEN);
        exceptionMap.put(RoleNotAllowedForL2PromotionException.class, HttpStatus.FORBIDDEN);

        // BAD REQUEST
        exceptionMap.put(BatchNotElaborated15PercentException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(BatchControlThresholdNotMetException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(InvalidBatchStateForPromotionException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(RewardBatchInvalidRequestException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(InvalidChecksErrorException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingRequestTypeRequiredException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingInvalidReportTypeException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingInvalidPageRequestException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingHeadersMissingException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingInvalidOrganizationRoleException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingInvalidFormatException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingEmptyFileException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingInvalidHeaderException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingFileLimitExceededException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingInconsistentMerchantIdException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingMerchantNotFoundException.class, HttpStatus.BAD_REQUEST);
        exceptionMap.put(FileProcessingInvalidRequestTypeException.class, HttpStatus.BAD_REQUEST);

        // INTERNAL SERVER ERROR
        exceptionMap.put(FileProcessingRequestMissingFilenameException.class, HttpStatus.INTERNAL_SERVER_ERROR);
        exceptionMap.put(FileProcessingTechnicalException.class, HttpStatus.INTERNAL_SERVER_ERROR);

        return exceptionMap;
    }
}
