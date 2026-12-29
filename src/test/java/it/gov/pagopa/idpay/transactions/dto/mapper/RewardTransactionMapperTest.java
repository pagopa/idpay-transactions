package it.gov.pagopa.idpay.transactions.dto.mapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import it.gov.pagopa.common.utils.TestUtils;
import it.gov.pagopa.idpay.transactions.dto.RewardTransactionDTO;
import it.gov.pagopa.idpay.transactions.enums.OrganizationRole;
import it.gov.pagopa.idpay.transactions.model.ChecksError;
import it.gov.pagopa.idpay.transactions.model.Reward;
import it.gov.pagopa.idpay.transactions.model.RewardTransaction;
import it.gov.pagopa.idpay.transactions.test.fakers.RewardTransactionDTOFaker;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.time.ZoneId;
import java.util.Map;


class RewardTransactionMapperTest {
    @Test
    void mapFromDTO() {
        //Given
        RewardTransactionMapper rewardTransactionMapper = new RewardTransactionMapper();

        //When
        RewardTransaction result = rewardTransactionMapper.mapFromDTO(null);

        //Then
        Assertions.assertNull(result);
    }

    @Test
    void dtoReaderShouldKeepMissingChecksErrorNull() throws Exception {
        JsonMapper reader = JsonMapper.builder().build();

        RewardTransactionDTO dto = reader.readValue("{}", RewardTransactionDTO.class);

        Assertions.assertNull(dto.getChecksError());
    }

    @Test
    void dtoReaderShouldAcceptEmptyChecksError() throws Exception {
        JsonMapper reader = JsonMapper.builder().build();

        RewardTransactionDTO dto = reader.readValue("{\"checksError\":{}}", RewardTransactionDTO.class);

        Assertions.assertEquals(new ChecksError(), dto.getChecksError());
    }

    @Test
    void dtoReaderShouldPreservePartialChecksError() throws Exception {
        JsonMapper reader = JsonMapper.builder().build();

        RewardTransactionDTO dto = reader.readValue(
                "{\"checksError\":{\"priceError\":true}}",
                RewardTransactionDTO.class
        );

        Assertions.assertEquals(
                new ChecksError(false, false, false, true, false, false, false, false),
                dto.getChecksError()
        );
    }

    @Test
    void mapFromDTOTransaction() {
        RewardTransactionMapper rewardTransactionMapper = new RewardTransactionMapper();

        RewardTransactionDTO refundTrx = RewardTransactionDTOFaker.mockInstanceRefund(1);
        RewardTransactionDTO rejectedTrx = RewardTransactionDTOFaker.mockInstanceRejected(2);

        if (refundTrx.getChecksError() == null) refundTrx.setChecksError(new ChecksError());
        if (rejectedTrx.getChecksError() == null) rejectedTrx.setChecksError(new ChecksError());

        RewardTransaction resultRefund = rewardTransactionMapper.mapFromDTO(refundTrx);
        RewardTransaction resultRejected = rewardTransactionMapper.mapFromDTO(rejectedTrx);

        assertNotNull(resultRefund);
        assertCommonFields(resultRefund, refundTrx);
        checkNotNullRewardField(resultRefund.getRewards());
        assertRefundFields(resultRefund, refundTrx);
        TestUtils.checkNotNullFields(resultRefund, "rejectionReasons", "initiativeRejectionReasons", "checksError",
                "additionalProperties", "invoiceData", "creditNoteData", "trxCode", "rewardBatchId",
                "rewardBatchTrxStatus", "rewardBatchRejectionReason", "rewardBatchOfficialNotes", "rewardBatchInclusionDate",
                "franchiseName", "pointOfSaleType", "businessName", "invoiceUploadDate", "updateDate",
                "extendedAuthorization", "voucherAmountCents","initiativeId", "rewardBatchLastMonthElaborated");

        assertNotNull(resultRejected);
        assertCommonFields(resultRejected, rejectedTrx);
        assertRejectedFields(resultRejected, rejectedTrx);
        TestUtils.checkNotNullFields(resultRejected, "initiatives","rewards", "operationTypeTranscoded",
                "effectiveAmountCents","trxChargeDate","refundInfo", "checksError", "additionalProperties",
                "invoiceData", "creditNoteData", "trxCode", "rewardBatchId", "rewardBatchTrxStatus",
                "rewardBatchRejectionReason", "rewardBatchOfficialNotes", "rewardBatchInclusionDate", "franchiseName", "pointOfSaleType",
                "businessName", "invoiceUploadDate", "updateDate", "extendedAuthorization",
                "voucherAmountCents","initiativeId", "rewardBatchLastMonthElaborated");
    }

    @Test
    void mapFromDTOTransactionWithoutId() {
        RewardTransactionMapper rewardTransactionMapper = new RewardTransactionMapper();

        RewardTransactionDTO rewardTrx = RewardTransactionDTOFaker.mockInstanceRefund(1);
        if (rewardTrx.getChecksError() == null) rewardTrx.setChecksError(new ChecksError());

        RewardTransaction result = rewardTransactionMapper.mapFromDTO(rewardTrx);

        assertNotNull(result);
        assertCommonFields(result, rewardTrx);
        TestUtils.checkNotNullFields(result, "rejectionReasons", "initiativeRejectionReasons", "checksError",
                "additionalProperties", "invoiceData", "creditNoteData", "trxCode", "rewardBatchId",
                "rewardBatchTrxStatus", "rewardBatchRejectionReason", "rewardBatchOfficialNotes", "rewardBatchInclusionDate",
                "franchiseName", "pointOfSaleType", "businessName", "invoiceUploadDate", "updateDate",
                "extendedAuthorization", "voucherAmountCents","initiativeId", "rewardBatchLastMonthElaborated");

        String expectedId = rewardTrx.getIdTrxAcquirer()
                .concat(rewardTrx.getAcquirerCode())
                .concat(String.valueOf(rewardTrx.getTrxDate().atZoneSameInstant(ZoneId.of("Europe/Rome")).toLocalDateTime()))
                .concat(rewardTrx.getOperationType())
                .concat(rewardTrx.getAcquirerId());

        assertEquals(expectedId, result.getId());
    }

    @Test
    void mapFromDTOTransactionWithRefund() {
        RewardTransactionMapper rewardTransactionMapper = new RewardTransactionMapper();
        RewardTransactionDTO rewardTrx = RewardTransactionDTOFaker.mockInstanceRefund(1);
        if (rewardTrx.getChecksError() == null) rewardTrx.setChecksError(new ChecksError());

        RewardTransaction result = rewardTransactionMapper.mapFromDTO(rewardTrx);

        assertNotNull(result);
        assertCommonFields(result, rewardTrx);
        checkNotNullRewardField(result.getRewards());
        TestUtils.checkNotNullFields(result, "rejectionReasons", "initiativeRejectionReasons", "checksError",
                "additionalProperties", "invoiceData", "creditNoteData", "trxCode", "rewardBatchId",
                "rewardBatchTrxStatus", "rewardBatchRejectionReason", "rewardBatchOfficialNotes", "rewardBatchInclusionDate",
                "franchiseName", "pointOfSaleType", "businessName", "invoiceUploadDate", "updateDate",
                "extendedAuthorization", "voucherAmountCents","initiativeId", "rewardBatchLastMonthElaborated");
        TestUtils.checkNotNullFields(result.getRefundInfo());
    }

    private void checkNotNullRewardField(Map<String, Reward> rewardMap) {
        rewardMap.forEach(
                (s,r) -> {
                    assertNotNull(s);
                    assertNotNull(r);
                    TestUtils.checkNotNullFields(r);
        });
    }

    private void assertCommonFields(RewardTransaction result, RewardTransactionDTO rewardTrx) {
        Assertions.assertSame(result.getIdTrxAcquirer(), rewardTrx.getIdTrxAcquirer());
        Assertions.assertSame(result.getAcquirerCode(), rewardTrx.getAcquirerCode());
        assertEquals(result.getTrxDate(), rewardTrx.getTrxDate().toLocalDateTime());
        Assertions.assertSame(result.getHpan(), rewardTrx.getHpan());
        Assertions.assertSame(result.getOperationType(), rewardTrx.getOperationType());
        Assertions.assertSame(result.getCircuitType(), rewardTrx.getCircuitType());
        Assertions.assertSame(result.getIdTrxIssuer(), rewardTrx.getIdTrxIssuer());
        Assertions.assertSame(result.getCorrelationId(), rewardTrx.getCorrelationId());
        assertEquals(result.getAmountCents(), rewardTrx.getAmountCents());
        Assertions.assertSame(result.getAmountCents(), rewardTrx.getAmountCents());
        Assertions.assertSame(result.getAmountCurrency(), rewardTrx.getAmountCurrency());
        Assertions.assertSame(result.getMcc(), rewardTrx.getMcc());
        Assertions.assertSame(result.getAcquirerId(), rewardTrx.getAcquirerId());
        Assertions.assertSame(result.getMerchantId(), rewardTrx.getMerchantId());
        Assertions.assertSame(result.getTerminalId(), rewardTrx.getTerminalId());
        Assertions.assertSame(result.getBin(), rewardTrx.getBin());
        Assertions.assertSame(result.getSenderCode(), rewardTrx.getSenderCode());
        Assertions.assertSame(result.getFiscalCode(), rewardTrx.getFiscalCode());
        Assertions.assertSame(result.getVat(), rewardTrx.getVat());
        Assertions.assertSame(result.getPosType(), rewardTrx.getPosType());
        Assertions.assertSame(result.getPar(), rewardTrx.getPar());
        Assertions.assertSame(result.getStatus(), rewardTrx.getStatus());
        Assertions.assertSame(result.getInitiatives(), rewardTrx.getInitiatives());
        Assertions.assertSame(result.getRewards(), rewardTrx.getRewards());
        Assertions.assertSame(result.getUserId(), rewardTrx.getUserId());
        Assertions.assertSame(result.getMaskedPan(), rewardTrx.getMaskedPan());
        Assertions.assertSame(result.getBrandLogo(), rewardTrx.getBrandLogo());
        Assertions.assertSame(result.getChannel(), rewardTrx.getChannel());
    }

    private void assertRefundFields(RewardTransaction resultRefunded, RewardTransactionDTO refundedTrx) {
        Assertions.assertSame(resultRefunded.getOperationTypeTranscoded(), refundedTrx.getOperationTypeTranscoded());
        Assertions.assertSame(resultRefunded.getEffectiveAmountCents(), refundedTrx.getEffectiveAmountCents());
        assertEquals(resultRefunded.getTrxChargeDate(), refundedTrx.getTrxChargeDate().toLocalDateTime());
        Assertions.assertSame(resultRefunded.getRefundInfo(), refundedTrx.getRefundInfo());
        Assertions.assertSame(resultRefunded.getRewards(), refundedTrx.getRewards());
        checkNotNullRewardField(resultRefunded.getRewards());

    }

    private void assertRejectedFields(RewardTransaction resultRejected, RewardTransactionDTO rejectedTrx) {
        Assertions.assertSame(resultRejected.getRejectionReasons(), rejectedTrx.getRejectionReasons());
        Assertions.assertSame(resultRejected.getInitiativeRejectionReasons(), rejectedTrx.getInitiativeRejectionReasons());
    }

  @Test
  void enumValues_shouldContainAllRoles() {
    OrganizationRole[] roles = OrganizationRole.values();
    assertNotNull(roles);
    assertEquals(2, roles.length);

    assertEquals(OrganizationRole.INVITALIA, roles[0]);
    assertEquals(OrganizationRole.MERCHANT, roles[1]);
  }

  @Test
  void valueOf_shouldReturnCorrectEnum() {
    assertEquals(OrganizationRole.INVITALIA, OrganizationRole.valueOf("INVITALIA"));
    assertEquals(OrganizationRole.MERCHANT, OrganizationRole.valueOf("MERCHANT"));
  }
}
