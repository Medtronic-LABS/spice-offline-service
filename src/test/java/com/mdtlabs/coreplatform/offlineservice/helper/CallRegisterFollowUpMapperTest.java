package com.mdtlabs.coreplatform.offlineservice.helper;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.CallRegisterDetailDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDetailDTO;
import com.mdtlabs.coreplatform.offlineservice.common.enumeration.CallStatus;
import org.junit.jupiter.api.Test;

import java.util.Date;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CallRegisterFollowUpMapperTest {

    @Test
    void prepareForCallRegisterSync_mapsMobileFields() {
        FollowUpDetailDTO detail = new FollowUpDetailDTO();
        detail.setStatus(CallStatus.SUCCESSFUL);
        detail.setCallDate(new Date(1_700_000_000_000L));
        detail.setDurationMinutes(0.5);
        detail.setLatitudeFromMobile(12.97);
        detail.setLongitudeFromMobile(77.64);
        detail.setVisitRejectReason("Other");
        detail.setOtherVisitRejectReason("testing");

        FollowUpDTO followUp = new FollowUpDTO();
        followUp.setId(38L);
        followUp.setPatientStatus("Referred");
        followUp.setFollowUpDetails(List.of(detail));

        CallRegisterFollowUpMapper.prepareForCallRegisterSync(followUp);

        assertEquals("Referred", followUp.getCurrentPatientStatus());
        assertEquals(38L, followUp.getCallRegisterId());
        assertEquals("Other", detail.getReason());
        assertEquals("testing", detail.getOtherReason());
        assertEquals(0.5, detail.getDurationMinutes());
        assertTrue(CallRegisterFollowUpMapper.hasCallRegisterDetails(followUp));

        List<CallRegisterDetailDTO> callRegisterDetails =
                CallRegisterFollowUpMapper.toCallRegisterDetailDTOs(followUp);
        assertEquals(1, callRegisterDetails.size());
        assertEquals(38L, callRegisterDetails.get(0).getCallRegisterId());
        assertEquals(Constants.SUCCESSFUL, callRegisterDetails.get(0).getStatus());
        assertEquals("Other", callRegisterDetails.get(0).getReason());
        assertEquals(0.5, callRegisterDetails.get(0).getDuration());
    }

    @Test
    void toCallRegisterDetailDTOs_keepsUnsuccessfulStatusForWrongNumber() {
        FollowUpDetailDTO detail = new FollowUpDetailDTO();
        detail.setId(1L);
        detail.setStatus(CallStatus.UNSUCCESSFUL);
        detail.setWrongNumber(true);
        detail.setVisitRejectReason(Constants.WRONG_NUMBER);
        detail.setOtherVisitRejectReason("Testing");

        FollowUpDTO followUp = new FollowUpDTO();
        followUp.setId(38L);
        followUp.setFollowUpDetails(List.of(detail));

        CallRegisterFollowUpMapper.prepareForCallRegisterSync(followUp);

        CallRegisterDetailDTO dto = CallRegisterFollowUpMapper.toCallRegisterDetailDTOs(followUp).get(0);
        assertEquals(Constants.UN_SUCCESSFUL, dto.getStatus());
        assertTrue(dto.isWrongNumber());
        assertEquals(Constants.WRONG_NUMBER, dto.getReason());
        assertEquals("Testing", dto.getOtherReason());
    }

    @Test
    void prepareForCallRegisterSync_normalizesWrongNumberDisplayLabel() {
        FollowUpDetailDTO detail = new FollowUpDetailDTO();
        detail.setId(1L);
        detail.setStatus(CallStatus.UNSUCCESSFUL);
        detail.setWrongNumber(true);
        detail.setReason("Wrong Number");

        FollowUpDTO followUp = new FollowUpDTO();
        followUp.setId(1L);
        followUp.setIsWrongNumber(true);
        followUp.setFollowUpDetails(List.of(detail));

        CallRegisterFollowUpMapper.prepareForCallRegisterSync(followUp);

        CallRegisterDetailDTO dto = CallRegisterFollowUpMapper.toCallRegisterDetailDTOs(followUp).get(0);
        assertTrue(dto.isWrongNumber());
        assertEquals(Constants.WRONG_NUMBER, dto.getReason());
        assertEquals(Constants.UN_SUCCESSFUL, dto.getStatus());
    }

    @Test
    void toCallRegisterDetailDTOs_usesParentWrongNumberWhenDetailFlagMissing() {
        FollowUpDetailDTO detail = new FollowUpDetailDTO();
        detail.setId(1L);
        detail.setStatus(CallStatus.UNSUCCESSFUL);
        detail.setReason("Long Distance");

        FollowUpDTO followUp = new FollowUpDTO();
        followUp.setId(1L);
        followUp.setIsWrongNumber(true);
        followUp.setFollowUpDetails(List.of(detail));

        CallRegisterFollowUpMapper.prepareForCallRegisterSync(followUp);

        CallRegisterDetailDTO dto = CallRegisterFollowUpMapper.toCallRegisterDetailDTOs(followUp).get(0);
        assertTrue(dto.isWrongNumber());
        assertEquals("Long Distance", dto.getReason());
    }
}
