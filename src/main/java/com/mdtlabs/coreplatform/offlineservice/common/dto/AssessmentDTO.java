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

    private String assessmentType;

    /**
     * UHIS-3826/UHIS-3836: the version of the form this record was captured on, as the phone got it with the form. Only
     * passed on; spice-service resolves it. Null for records from an older app or a form built into the app.
     */
    private Long version;

    private String patientStatus;

    private AssessmentDetailsDTO assessmentDetails;

    private String referenceId;

    private String txnId;

    private Long followUpId;

    private String referredSiteId;

    private String referredReasons;

    private Date referredDate;

    private SummaryDTO summary;

    private EncounterDetailsDTO encounter;

    private String villageId;

    private String shasthyaShebikaId;

    private long updatedAt;

    private Long peerSupervisorId;

}