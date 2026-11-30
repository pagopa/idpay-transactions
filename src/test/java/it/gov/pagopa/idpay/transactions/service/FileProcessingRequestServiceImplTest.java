package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import it.gov.pagopa.idpay.transactions.persistence.port.FileProcessingRequestPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Pageable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FileProcessingRequestServiceImplTest {

    private static final String REQUEST_TYPE = "TRANSACTIONS_REVOKE";

    @Mock
    private FileProcessingRequestPort fileProcessingRequestPort;

    private FileProcessingRequestServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new FileProcessingRequestServiceImpl(fileProcessingRequestPort);
    }

    @Test
    void shouldReturnPagedRequestsForMerchantCaller() {
        FileProcessingRequest row = FileProcessingRequest.builder()
                .id("id-1")
                .requestType(REQUEST_TYPE)
                .initiativeId("initiative")
                .status("PARTIAL")
                .requestFileName("input.csv")
                .requestDate(LocalDateTime.now())
                .reportFileName("output.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq("merchant-1"), eq(null), eq("initiative"), eq(REQUEST_TYPE), eq("PARTIAL"), any(Pageable.class)
        )).thenReturn(Flux.just(row));
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "merchant-1", null, "initiative", REQUEST_TYPE, "PARTIAL"
        )).thenReturn(Mono.just(1L));

        StepVerifier.create(service.getFileProcessingRequests(
                        "merchant-1", null, "initiative", REQUEST_TYPE, "PARTIAL",
                        0, 20, "requestDate", "DESC"
                ))
                .assertNext(result -> {
                    assertEquals(1, result.getTotalElements());
                    assertEquals(1, result.getFileProcessingRequests().size());
                    assertEquals("output.csv", result.getFileProcessingRequests().getFirst().getReportFileName());
                })
                .verifyComplete();

        verify(fileProcessingRequestPort).findFileProcessingRequests(
                eq("merchant-1"), eq(null), eq("initiative"), eq(REQUEST_TYPE), eq("PARTIAL"), any(Pageable.class)
        );
    }

    @Test
    void shouldHideReportFileWhenStatusIsNotPartial() {
        FileProcessingRequest row = FileProcessingRequest.builder()
                .id("id-2")
                .requestType(REQUEST_TYPE)
                .initiativeId("initiative")
                .status("COMPLETED")
                .requestFileName("input.csv")
                .requestDate(LocalDateTime.now())
                .reportFileName("output.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq("merchant-1"), eq(null), eq("initiative"), eq(REQUEST_TYPE), eq(null), any(Pageable.class)
        )).thenReturn(Flux.just(row));
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "merchant-1", null, "initiative", REQUEST_TYPE, null
        )).thenReturn(Mono.just(1L));

        StepVerifier.create(service.getFileProcessingRequests(
                        "merchant-1", null, "initiative", REQUEST_TYPE, null,
                        0, 20, null, null
                ))
                .assertNext(result -> assertEquals(null, result.getFileProcessingRequests().getFirst().getReportFileName()))
                .verifyComplete();
    }

    @Test
    void shouldThrowWhenRequestTypeIsNotSupported() {
        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(
                "merchant-1", null, "initiative", "TRANSACTIONS_FORFEIT", null,
                0, 20, null, null
        ));
    }

    @Test
    void shouldThrowWhenHeadersAreMissing() {
        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(
                null, null, "initiative", REQUEST_TYPE, null,
                0, 20, null, null
        ));
    }
}

