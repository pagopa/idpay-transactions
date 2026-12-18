package it.gov.pagopa.idpay.transactions.dto.mapper;

import it.gov.pagopa.idpay.transactions.dto.RefundExportDTO;
import it.gov.pagopa.idpay.transactions.dto.RefundExportListDTO;
import it.gov.pagopa.idpay.transactions.model.RefundExport;
import org.springframework.data.domain.Page;
import org.springframework.stereotype.Service;

@Service
public class RefundExportMapper {

    public RefundExportDTO toDTO(RefundExport refundExport) {
        if (refundExport == null) {
            return null;
        }

        return RefundExportDTO.builder()
                .id(refundExport.getId())
                .status(refundExport.getStatus())
                .fileName(refundExport.getFileName())
                .creationDate(refundExport.getCreationDate())
                .firstDownloadDate(refundExport.getFirstDownloadDate())
                .numberOfBatches(refundExport.getNumberOfBatches())
                .refundAmountCents(refundExport.getRefundAmountCents())
                .initiativeId(refundExport.getInitiativeId())
                .progressive(refundExport.getProgressive())
                .operatorLevel(refundExport.getOperatorLevel())
                .build();
    }

    public RefundExportListDTO toListDTO(Page<RefundExport> page) {
        return RefundExportListDTO.builder()
                .refundExports(page.getContent().stream().map(this::toDTO).toList())
                .page(page.getNumber())
                .size(page.getSize())
                .totalElements(page.getTotalElements())
                .totalPages(page.getTotalPages())
                .build();
    }
}
