package com.mdtlabs.coreplatform.offlineservice.helper;

import java.util.Comparator;
import java.util.List;
import java.util.Locale;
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

    private static final String WRONG_NUMBER_LABEL = "wrong number";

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
        mapCallRegisterDetails(followUp.getFollowUpDetails(), Boolean.TRUE.equals(followUp.getIsWrongNumber()));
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
        boolean parentWrongNumber = Boolean.TRUE.equals(followUp.getIsWrongNumber());
        return followUp.getFollowUpDetails().stream()
                .sorted(Comparator.comparing(detail -> detail.getAttempts() != null ? detail.getAttempts() : 0L))
                .map(detail -> toCallRegisterDetailDTO(callRegisterId, detail, spiceUserId, parentWrongNumber))
                .toList();
    }

    public static CallRegisterDetailDTO toCallRegisterDetailDTO(Long callRegisterId, FollowUpDetailDTO detail,
                                                                Long spiceUserId) {
        return toCallRegisterDetailDTO(callRegisterId, detail, spiceUserId, false);
    }

    public static CallRegisterDetailDTO toCallRegisterDetailDTO(Long callRegisterId, FollowUpDetailDTO detail,
                                                                Long spiceUserId, boolean parentWrongNumber) {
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
        dto.setWrongNumber(parentWrongNumber || isWrongNumberDetail(detail));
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

    private static void mapCallRegisterDetails(List<FollowUpDetailDTO> followUpDetails, boolean parentWrongNumber) {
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
            if (parentWrongNumber || isWrongNumberDetail(detail)) {
                detail.setWrongNumber(true);
                if (StringUtil.isBlank(detail.getReason()) || isWrongNumberReason(detail.getReason())
                        || isWrongNumberReason(detail.getVisitRejectReason())) {
                    detail.setReason(Constants.WRONG_NUMBER);
                }
            }
        });
    }

    private static boolean isWrongNumberDetail(FollowUpDetailDTO detail) {
        return Boolean.TRUE.equals(detail.getWrongNumber())
                || isWrongNumberReason(detail.getReason())
                || isWrongNumberReason(detail.getVisitRejectReason());
    }

    private static boolean isWrongNumberReason(String reason) {
        if (StringUtil.isBlank(reason)) {
            return false;
        }
        String normalized = reason.trim().toLowerCase(Locale.ROOT).replace('_', ' ');
        return WRONG_NUMBER_LABEL.equals(normalized)
                || Constants.WRONG_NUMBER.equalsIgnoreCase(reason.trim());
    }
}
