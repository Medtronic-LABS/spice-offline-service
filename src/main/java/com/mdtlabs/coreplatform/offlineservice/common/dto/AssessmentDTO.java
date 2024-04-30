package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.Date;

import lombok.Data;

/**
 * <p>
 * This is a DTO class for AssessmentDTO entity.
 * </p>
 *
 * @author Praveen created on Mar 26, 2024
 */
@Data
public class AssessmentDTO {

    private String id;

    private String householdId;

    private String assessmentType;

    private String patientStatus;

    private AssessmentDetailsDTO assessmentDetails;

    private String patientId;

    private String patientReference;

    private String referenceId;

    private String memberId;

    private Date startTime;

    private Date endTime;

    private boolean referred;

    private String referredSiteId;

    private String referredReasons;

    private Date referredDate;

    private String visitCount;

    private ProvenanceDTO provenance;

    private Double latitude;

    private Double longitude;

    private SummaryDTO summary;

    private String villageId;

}