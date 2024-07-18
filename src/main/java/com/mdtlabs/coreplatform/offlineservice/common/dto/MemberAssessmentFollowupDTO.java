package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

/**
 * <p>
 * This is a DTO class for HouseholdMember entity.
 * </p>
 *
 * @author Gopinath Created on Feb 14, 2024.
 */
@Data
public class MemberAssessmentFollowupDTO implements Serializable {

    private String householdMemberId;

    private List<AssessmentDTO> assessments = new ArrayList<>();

    private List<FollowUpDTO> followUps = new ArrayList<>();

}
