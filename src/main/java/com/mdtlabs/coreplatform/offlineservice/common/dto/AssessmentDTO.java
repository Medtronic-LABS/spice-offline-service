package com.mdtlabs.coreplatform.offlineservice.common.dto;

import com.mdtlabs.coreplatform.commonservice.common.model.entity.MetaCodeDetails;
import lombok.Data;

import java.util.Date;
import java.util.List;
import java.util.Map;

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

    private String visitCount;

    private ProvenanceDTO provenance;

    private Double latitude;

    private Double longitude;

    private Map<String, List<MetaCodeDetails>> codes;

    private SummaryDTO summary;

}