package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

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
public class HouseholdMemberDTO {

    private String id;
    private String referenceId;
    private String householdReferenceId;
    private String name;
    private String householdId;
    private String phoneNumber;
    private String phoneNumberCategory;
    private String patientId;
    private String gender;
    private String village;
    private String householdHeadRelationship;
    private List<AssessmentDTO> assessments;
    private Date dateOfBirth;
    private String type;
    private ProvenanceDTO provenance;

}
