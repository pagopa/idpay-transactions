package it.gov.pagopa.idpay.transactions.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import it.gov.pagopa.idpay.transactions.persistence.port.RefundExportPersistencePort;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
class RefundExportServiceImplTest {

    private static final String INITIATIVE_ID = "initiative1";

    @Mock
    private RefundExportPersistencePort refundExportPersistencePort;

    @InjectMocks
    private RefundExportServiceImpl service;

    @Test
    void getRefundExports_ReturnsPageSortedByCreationDateDesc() {
        RefundExport first = RefundExport.builder().id("e1").status(RefundExportStatus.NOT_DOWNLOADED).build();
        RefundExport second = RefundExport.builder().id("e2").status(RefundExportStatus.DOWNLOADED).build();

        when(refundExportPersistencePort.findByInitiativeId(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Flux.just(first, second));
        when(refundExportPersistencePort.countByInitiativeId(INITIATIVE_ID)).thenReturn(Mono.just(12L));

        StepVerifier.create(service.getRefundExports(INITIATIVE_ID, PageRequest.of(1, 2)))
                .assertNext(page -> {
                    assertEquals(List.of(first, second), page.getContent());
                    assertEquals(1, page.getNumber());
                    assertEquals(2, page.getSize());
                    assertEquals(12L, page.getTotalElements());
                    assertEquals(6, page.getTotalPages());
                })
                .verifyComplete();

        ArgumentCaptor<Pageable> captor = ArgumentCaptor.forClass(Pageable.class);
        verify(refundExportPersistencePort).findByInitiativeId(eq(INITIATIVE_ID), captor.capture());
        assertEquals(1, captor.getValue().getPageNumber());
        assertEquals(2, captor.getValue().getPageSize());
        assertEquals(Sort.by(Sort.Direction.DESC, "creationDate"), captor.getValue().getSort());
    }

    @Test
    void getRefundExports_IgnoresClientSort() {
        when(refundExportPersistencePort.findByInitiativeId(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Flux.empty());
        when(refundExportPersistencePort.countByInitiativeId(INITIATIVE_ID)).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getRefundExports(INITIATIVE_ID,
                        PageRequest.of(0, 10, Sort.by(Sort.Direction.ASC, "fileName"))))
                .assertNext(page -> assertEquals(Sort.by(Sort.Direction.DESC, "creationDate"), page.getPageable().getSort()))
                .verifyComplete();

        ArgumentCaptor<Pageable> captor = ArgumentCaptor.forClass(Pageable.class);
        verify(refundExportPersistencePort).findByInitiativeId(eq(INITIATIVE_ID), captor.capture());
        assertEquals(Sort.by(Sort.Direction.DESC, "creationDate"), captor.getValue().getSort());
    }

    @Test
    void getRefundExports_NoResults_ReturnsEmptyPage() {
        when(refundExportPersistencePort.findByInitiativeId(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Flux.empty());
        when(refundExportPersistencePort.countByInitiativeId(INITIATIVE_ID)).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getRefundExports(INITIATIVE_ID, PageRequest.of(0, 10)))
                .assertNext(page -> {
                    assertEquals(0, page.getContent().size());
                    assertEquals(0L, page.getTotalElements());
                    assertEquals(0, page.getTotalPages());
                })
                .verifyComplete();
    }

    @Test
    void getRefundExports_PersistenceFails_PropagatesError() {
        when(refundExportPersistencePort.findByInitiativeId(eq(INITIATIVE_ID), any(Pageable.class)))
                .thenReturn(Flux.error(new IllegalStateException("db error")));
        when(refundExportPersistencePort.countByInitiativeId(INITIATIVE_ID)).thenReturn(Mono.just(0L));

        StepVerifier.create(service.getRefundExports(INITIATIVE_ID, PageRequest.of(0, 10)))
                .expectErrorMatches(error -> error instanceof IllegalStateException
                        && "db error".equals(error.getMessage()))
                .verify();
    }
}
