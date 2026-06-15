package com.mdtlabs.coreplatform.offlineservice.helper;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;

import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.CallRegisterDetailDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDetailDTO;

/**
 * Maps mobile offline call-register payloads to the Spice v1.0 follow-up / call-register format.
 */
public final class CallRegisterFollowUpMapper {

    private CallRegisterFollowUpMapper() {
    }

    /**
     * Returns true when the follow-up carries offline call register details to sync.
     */
    public static boolean hasCallRegisterDetails(FollowUpDTO followUp) {
        return Objects.nonNull(followUp.getFollowUpDetails()) && !followUp.getFollowUpDetails().isEmpty();
    }

    /**
     * Normalizes a mobile follow-up payload before calling spice call-register update APIs.
     */
    public static FollowUpDTO prepareForCallRegisterSync(FollowUpDTO followUp) {
        if (Objects.isNull(followUp)) {
            return null;
        }
        if (StringUtil.isBlank(followUp.getCurrentPatientStatus()) && StringUtil.isNotBlank(followUp.getPatientStatus())) {
            followUp.setCurrentPatientStatus(followUp.getPatientStatus());
        }
        if (Objects.isNull(followUp.getCallRegisterId()) && Objects.nonNull(followUp.getId())) {
            followUp.setCallRegisterId(followUp.getId());
        }
        mapCallRegisterDetails(followUp.getFollowUpDetails());
        if (Objects.isNull(followUp.getCalledAt())) {
            followUp.getFollowUpDetails().stream()
                    .map(FollowUpDetailDTO::getCallDate)
                    .filter(Objects::nonNull)
                    .findFirst()
                    .ifPresent(callDate -> followUp.setCalledAt(callDate.getTime()));
        }
        if (Objects.isNull(followUp.getIsWrongNumber())) {
            boolean wrongNumber = followUp.getFollowUpDetails().stream()
                    .anyMatch(CallRegisterFollowUpMapper::isWrongNumberDetail);
            followUp.setIsWrongNumber(wrongNumber);
        }
        return followUp;
    }

    /**
     * Builds spice PUT /call-register payloads from an offline follow-up item.
     */
    public static List<CallRegisterDetailDTO> toCallRegisterDetailDTOs(FollowUpDTO followUp) {
        if (!hasCallRegisterDetails(followUp)) {
            return List.of();
        }
        Long callRegisterId = Objects.nonNull(followUp.getId()) ? followUp.getId() : followUp.getCallRegisterId();
        Long spiceUserId = Objects.nonNull(followUp.getProvenance()) ? followUp.getProvenance().getSpiceUserId() : null;
        return followUp.getFollowUpDetails().stream()
                .sorted(Comparator.comparing(detail -> detail.getAttempts() != null ? detail.getAttempts() : 0L))
                .map(detail -> toCallRegisterDetailDTO(callRegisterId, detail, spiceUserId))
                .toList();
    }

    public static CallRegisterDetailDTO toCallRegisterDetailDTO(Long callRegisterId, FollowUpDetailDTO detail,
                                                                Long spiceUserId) {
        CallRegisterDetailDTO dto = new CallRegisterDetailDTO();
        dto.setCallRegisterId(callRegisterId);
        dto.setCallDate(detail.getCallDate());
        dto.setDuration(detail.getDurationMinutes());
        dto.setReason(detail.getReason());
        dto.setOtherReason(detail.getOtherReason());
        dto.setPatientStatus(detail.getPatientStatus());
        dto.setLatitude(detail.getLatitude());
        dto.setLongitude(detail.getLongitude());
        dto.setVisitedFacilityId(detail.getVisitedFacilityId());
        dto.setOtherVisitedFacilityName(detail.getOtherVisitedFacilityName());
        dto.setStatus(mapDetailStatus(detail));
        dto.setWrongNumber(isWrongNumberDetail(detail));
        dto.setCallType(detail.getCallType());
        dto.setFollowUpId(detail.getFollowUpId());
        dto.setIsSynced(detail.getIsSynced());
        dto.setIsWillingToVisitUHC(detail.getIsWillingToVisitUHC());
        dto.setReferenceId(detail.getId());
        dto.setSpiceUserId(spiceUserId);
        return dto;
    }

    private static String mapDetailStatus(FollowUpDetailDTO detail) {
        if (detail.getStatus() == null) {
            return Constants.UN_ANSWERED;
        }
        return switch (detail.getStatus()) {
            case SUCCESSFUL -> Constants.SUCCESSFUL;
            case UNSUCCESSFUL -> Constants.UN_SUCCESSFUL;
        };
    }

    private static void mapCallRegisterDetails(List<FollowUpDetailDTO> followUpDetails) {
        if (Objects.isNull(followUpDetails)) {
            return;
        }
        followUpDetails.forEach(detail -> {
            if (StringUtil.isBlank(detail.getReason()) && StringUtil.isNotBlank(detail.getVisitRejectReason())) {
                detail.setReason(detail.getVisitRejectReason());
            }
            if (StringUtil.isBlank(detail.getOtherReason()) && StringUtil.isNotBlank(detail.getOtherVisitRejectReason())) {
                detail.setOtherReason(detail.getOtherVisitRejectReason());
            }
            if (isWrongNumberDetail(detail)) {
                detail.setWrongNumber(true);
                if (StringUtil.isBlank(detail.getReason())) {
                    detail.setReason(Constants.WRONG_NUMBER);
                }
            }
        });
    }

    private static boolean isWrongNumberDetail(FollowUpDetailDTO detail) {
        return Boolean.TRUE.equals(detail.getWrongNumber())
                || Constants.WRONG_NUMBER.equalsIgnoreCase(detail.getReason())
                || Constants.WRONG_NUMBER.equalsIgnoreCase(detail.getVisitRejectReason());
    }
}