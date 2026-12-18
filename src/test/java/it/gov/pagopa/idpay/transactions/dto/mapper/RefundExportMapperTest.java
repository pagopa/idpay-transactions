package it.gov.pagopa.idpay.transactions.dto.mapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import it.gov.pagopa.idpay.transactions.dto.RefundExportDTO;
import it.gov.pagopa.idpay.transactions.dto.RefundExportListDTO;
import it.gov.pagopa.idpay.transactions.enums.RefundExportStatus;
import it.gov.pagopa.idpay.transactions.enums.RewardBatchAssignee;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import java.time.LocalDateTime;
import java.time.Month;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;

class RefundExportMapperTest {

    private final RefundExportMapper mapper = new RefundExportMapper();

    @Test
    void toDTO_AllFieldsPopulated() {
        LocalDateTime creationDate = LocalDateTime.of(2026, Month.DECEMBER, 15, 15, 34);
        LocalDateTime firstDownloadDate = LocalDateTime.of(2026, Month.DECEMBER, 16, 9, 0);
        RefundExport refundExport = RefundExport.builder()
                .id("export1")
                .status(RefundExportStatus.DOWNLOADED)
                .fileName("121226-141226")
                .creationDate(creationDate)
                .firstDownloadDate(firstDownloadDate)
                .numberOfBatches(223L)
                .refundAmountCents(225078900L)
                .initiativeId("initiative1")
                .progressive(2)
                .operatorLevel(RewardBatchAssignee.L3)
                .build();

        RefundExportDTO dto = mapper.toDTO(refundExport);

        assertNotNull(dto);
        assertEquals("export1", dto.getId());
        assertEquals(RefundExportStatus.DOWNLOADED, dto.getStatus());
        assertEquals("121226-141226", dto.getFileName());
        assertEquals(creationDate, dto.getCreationDate());
        assertEquals(firstDownloadDate, dto.getFirstDownloadDate());
        assertEquals(223L, dto.getNumberOfBatches());
        assertEquals(225078900L, dto.getRefundAmountCents());
        assertEquals("initiative1", dto.getInitiativeId());
        assertEquals(2, dto.getProgressive());
        assertEquals(RewardBatchAssignee.L3, dto.getOperatorLevel());
    }

    @Test
    void toDTO_NullableFieldsNull() {
        RefundExport refundExport = RefundExport.builder()
                .id("export1")
                .status(RefundExportStatus.NOT_DOWNLOADED)
                .build();

        RefundExportDTO dto = mapper.toDTO(refundExport);

        assertNotNull(dto);
        assertEquals(RefundExportStatus.NOT_DOWNLOADED, dto.getStatus());
        assertNull(dto.getFirstDownloadDate());
        assertNull(dto.getOperatorLevel());
    }

    @Test
    void toDTO_NullRefundExport_ReturnsNull() {
        assertNull(mapper.toDTO(null));
    }

    @Test
    void toListDTO_PopulatedPage() {
        RefundExport first = RefundExport.builder().id("e1").status(RefundExportStatus.NOT_DOWNLOADED).build();
        RefundExport second = RefundExport.builder().id("e2").status(RefundExportStatus.DOWNLOADED).build();
        Page<RefundExport> page = new PageImpl<>(List.of(first, second), PageRequest.of(1, 2), 5);

        RefundExportListDTO listDTO = mapper.toListDTO(page);

        assertNotNull(listDTO);
        assertEquals(2, listDTO.getRefundExports().size());
        assertEquals("e1", listDTO.getRefundExports().get(0).getId());
        assertEquals("e2", listDTO.getRefundExports().get(1).getId());
        assertEquals(1, listDTO.getPage());
        assertEquals(2, listDTO.getSize());
        assertEquals(5L, listDTO.getTotalElements());
        assertEquals(3, listDTO.getTotalPages());
    }

    @Test
    void toListDTO_EmptyPage() {
        Page<RefundExport> emptyPage = new PageImpl<>(List.of(), PageRequest.of(0, 10), 0);

        RefundExportListDTO listDTO = mapper.toListDTO(emptyPage);

        assertNotNull(listDTO);
        assertTrue(listDTO.getRefundExports().isEmpty());
        assertEquals(0L, listDTO.getTotalElements());
        assertEquals(0, listDTO.getTotalPages());
    }
}
