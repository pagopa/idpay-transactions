package it.gov.pagopa.idpay.transactions.service;

import it.gov.pagopa.common.web.exception.ClientExceptionWithBody;
import it.gov.pagopa.idpay.transactions.model.FileProcessingRequest;
import it.gov.pagopa.idpay.transactions.persistence.port.FileProcessingRequestPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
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
                .originalFileName("input-original.csv")
                .requestDate(LocalDateTime.now())
                .reportFileName("output.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq("merchant-1"), eq(null), eq("initiative"), eq(REQUEST_TYPE), eq("PARTIAL"), any(Pageable.class)
        )).thenReturn(Flux.just(row));
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "merchant-1", null, "initiative", REQUEST_TYPE, "PARTIAL"
        )).thenReturn(Mono.just(1L));

        StepVerifier.create(service.getFileProcessingRequests(query(
                        "merchant-1", null, "initiative", REQUEST_TYPE, "PARTIAL",
                        0, 20, "requestDate", "DESC"
                )))
                .assertNext(result -> {
                    assertEquals(1, result.getTotalElements());
                    assertEquals(1, result.getFileProcessingRequests().size());
                    assertEquals("input-original.csv", result.getFileProcessingRequests().getFirst().getOriginalFileName());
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
                .originalFileName("input-original.csv")
                .requestDate(LocalDateTime.now())
                .reportFileName("output.csv")
                .build();

        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq("merchant-1"), eq(null), eq("initiative"), eq(REQUEST_TYPE), eq(null), any(Pageable.class)
        )).thenReturn(Flux.just(row));
        when(fileProcessingRequestPort.countFileProcessingRequests(
                "merchant-1", null, "initiative", REQUEST_TYPE, null
        )).thenReturn(Mono.just(1L));

        StepVerifier.create(service.getFileProcessingRequests(query(
                        "merchant-1", null, "initiative", REQUEST_TYPE, null,
                        0, 20, null, null
                )))
                .assertNext(result -> assertEquals(null, result.getFileProcessingRequests().getFirst().getReportFileName()))
                .verifyComplete();
    }

    @Test
    void shouldThrowWhenRequestTypeIsNotSupported() {
        FileProcessingRequestQuery request = query(
                "merchant-1", null, "initiative", "TRANSACTIONS_FORFEIT", null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldThrowWhenRequestTypeIsMissing() {
        FileProcessingRequestQuery request = query(
                "merchant-1", null, "initiative", "   ", null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldThrowWhenHeadersAreMissing() {
        FileProcessingRequestQuery request = query(
                null, null, "initiative", REQUEST_TYPE, null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldThrowWhenMerchantAndOrganizationRoleCoexist() {
        FileProcessingRequestQuery request = query(
                "merchant-1", "operator1", "initiative", REQUEST_TYPE, null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldThrowWhenOrganizationRoleIsInvalid() {
        FileProcessingRequestQuery request = query(
                null, "invalid-role", "initiative", REQUEST_TYPE, null,
                0, 20, null, null
        );

        assertThrows(ClientExceptionWithBody.class, () -> service.getFileProcessingRequests(request));
    }

    @Test
    void shouldUseDefaultSortAndDirectionWhenMissing() {
        when(fileProcessingRequestPort.findFileProcessingRequests(
                eq(null), eq("OpErAtOr1"), eq("initiative"), eq(REQUEST_TYPE), eq(null), any(Pageable.class)
        )).thenReturn(Flux.empty());
        when(fileProcessingRequestPort.countFileProcessingRequests(
                null, "OpErAtOr1", "initiative", REQUEST_TYPE, null
        )).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getFileProcessingRequests(query(
                        null, "OpErAtOr1", "initiative", REQUEST_TYPE, null,
                        0, 10, null, "unexpected"
                )))
                .assertNext(result -> {
                    assertEquals(0, result.getTotalElements());
                    assertEquals(0, result.getTotalPages());
                })
                .verifyComplete();

        ArgumentCaptor<Pageable> pageableCaptor = ArgumentCaptor.forClass(Pageable.class);
        verify(fileProcessingRequestPort, times(1)).findFileProcessingRequests(
                eq(null), eq("OpErAtOr1"), eq("initiative"), eq(REQUEST_TYPE), eq(null), pageableCaptor.capture()
        );

        Pageable captured = pageableCaptor.getValue();
        Sort.Order order = captured.getSort().getOrderFor("requestDate");
        assertEquals(0, captured.getPageNumber());
        assertEquals(10, captured.getPageSize());
        assertEquals(Sort.Direction.DESC, order.getDirection());
    }

    private static FileProcessingRequestQuery query(
            String merchantId,
            String organizationRole,
            String initiativeId,
            String requestType,
            String status,
            int page,
            int size,
            String sort,
            String direction
    ) {
        return new FileProcessingRequestQuery(
                merchantId,
                organizationRole,
                initiativeId,
                requestType,
                status,
                page,
                size,
                sort,
                direction
        );
    }
}

