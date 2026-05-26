package com.mdtlabs.coreplatform.offlineservice.common.dto;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.mdtlabs.coreplatform.offlineservice.common.YesNoBooleanDeserializer;
import com.mdtlabs.coreplatform.offlineservice.common.YesNoBooleanSerializer;
import lombok.Data;

import java.util.Date;
import java.util.List;

/**
 * This DTO class for Glucose log details.
 *
 * @author vigneshkumar created on March 05, 2026
 */
@Data
public class GlucoseLogDTO {
    private String createdBy;

    private String updatedBy;

    private String diabetesOtherSymptoms;

    private String glucoseUnit;

    private Date glucoseDateTime;

    private String glucoseType;

    private Double glucoseValue;

    @JsonDeserialize(using = YesNoBooleanDeserializer.class)
    @JsonSerialize(using = YesNoBooleanSerializer.class)
    private Boolean isBeforeDiabetesDiagnosis;

    private Date lastMealTime;

    private Double hba1c;

    private String hba1cUnit;

    private Date hba1cDateTime;

    private String type;

    private Date bgTakenOn;

    private Date createdAt;

    private String patientId;

    private String relatedPersonFhirId;

    private String assessmentOrganizationId;

    private String encounterId;

    private List<String> symptoms;

    private ProvenanceDTO provenance;

    private Double glucose;

    private String medicationFrequencyBg;

    private String diagnosedGlucose;

    private String diagnosedGlucoseMedication;

}

