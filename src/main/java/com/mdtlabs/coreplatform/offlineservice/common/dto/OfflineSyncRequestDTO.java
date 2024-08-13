package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.List;

/**
 * <p>
 * This is a DTO class for offline sync request.
 * </p>
 *
 */
@Data
public class OfflineSyncRequestDTO {

    private List<HouseholdDTO> households;

    private List<HouseholdMemberDTO> householdMembers;

    private List<AssessmentDTO> assessments;

    private List<FollowUpDTO> followUps;

    private long villageId;

    private long userId;

    private String requestId;

    private String appVersionName;

    private String appVersionCode;

    private String deviceId;

}