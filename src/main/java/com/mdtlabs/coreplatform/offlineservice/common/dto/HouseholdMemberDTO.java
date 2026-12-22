package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.io.Serializable;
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
public class HouseholdMemberDTO implements Serializable {

    private String id;

    private String referenceId;

    private String txnId;

    private String baseEntityId;

    private String householdReferenceId;

    private String name;

    private String householdId;

    private String phoneNumber;

    /** Category of the phone number (e.g. PERSONAL, FAMILY_MEMBER, FRIEND). */
    private String phoneNumberCategory;

    private String patientId;

    private String gender;


    private String village;

    private Long villageId;

    private String otherVillage;

    private List<AssessmentDTO> assessments;

    private Date dateOfBirth;

    private List<HouseholdMemberDTO> children;

    private String type;

    private Boolean isChild;

    private List<RxBuddyDTO> rxBuddies;

    private String motherPatientId;

    private String version;

    private Date lastUpdated;

    private ProvenanceDTO provenance;

    private Boolean isActive;


    //to remove
    private Boolean assignHousehold;

    private String deceasedReason;

    private Double latitude;

    private Double longitude;

    /** Identity document type (e.g. national-id). Stored in FHIR RelatedPerson identifier. */
    private String idType;

    /** National/identity document number. Stored in FHIR RelatedPerson identifier. */
    private String nationalId;

    /** Whether this member is the household head. Stored in FHIR RelatedPerson identifier. */
    private Boolean isHouseholdHead;

    /** Disability status: "present" or "absent". Stored in FHIR RelatedPerson extension. */
    private String disability;

    /** Marital status: "married", "single", or "unmarried". Stored in FHIR RelatedPerson extension. */
    private String maritalStatus;

    /** Guardian RelatedPerson FHIR id when synced, or full reference when resolved from guardianId in same bundle. */
    private String guardianFhirId;
    /** Local/offline guardian id when household not yet synced; resolved to guardianFhirId in batch sync. */
    private Long guardianId;

    /**
     * Guardian referenceId — the guardian member's baseEntityId/referenceId (a UUID). Used by
     * data migration to link a child to its mother by UUID when {@code guardianId} (the numeric
     * in-app local id) is absent; resolved to guardianFhirId in batch sync.
     */
    private String guardianReferenceId;

    private Long subVillageId;

    private String subVillage;

    private Long createdAt;

    private Long updatedAt;

    private Long shasthyaShebikaId;

    private Long shasthyaKormiId;

    /** Spice user id who created this member (optional; spice-service may enrich from token). */
    private Long createdBySpiceUserId;

    /** Role name at member creation (optional). */
    private String createdByRoleName;

    private String qrCode;

    /**
     * UHIS-3826 (WB1-B8, PRD UC-07): the registration form and version this record was captured on; optional (null
     * from older apps). Passed on to spice-service, which checks it.
     */
    private List<FormVersionRefDTO> formVersions;
}
