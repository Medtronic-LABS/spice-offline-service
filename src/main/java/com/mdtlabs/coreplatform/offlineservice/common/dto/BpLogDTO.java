package com.mdtlabs.coreplatform.offlineservice.common.dto;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.mdtlabs.coreplatform.offlineservice.common.YesNoBooleanDeserializer;
import com.mdtlabs.coreplatform.offlineservice.common.YesNoBooleanSerializer;
import lombok.Data;

import java.util.Date;
import java.util.List;

/**
 * This DTO class for BP log.
 *
 * @author vigneshkumar created on March 05, 2026
 */
@Data
public class BpLogDTO {
    private double avgSystolic;

    @JsonDeserialize(using = YesNoBooleanDeserializer.class)
    @JsonSerialize(using = YesNoBooleanSerializer.class)
    private Boolean isBeforeHtnDiagnosis;

    private double avgDiastolic;

    private String avgBloodPressure;

    private List<BpLogDetailsDTO> bpLogDetails;

    private Integer avgPulse;

    private Double height;

    private Double weight;

    private Double bmi;

    private String bmiCategory;

    private Double temperature;

    private String cvdRiskLevel;

    private String cvdRiskScore;

    private String cvdRiskScoreDisplay;

    @JsonDeserialize(using = YesNoBooleanDeserializer.class)
    @JsonSerialize(using = YesNoBooleanSerializer.class)
    private Boolean isRegularSmoker;

    private String type;

    private String patientId;

    private String riskLevel;

    private Date bpTakenOn;

    private Date createdAt;

    private String relatedPersonFhirId;

    private String assessmentOrganizationId;

    private String encounterId;

    private List<String> symptoms;

    private ProvenanceDTO provenance;

    private String medicationFrequencyBp;

    private String diagnosedBP;

    private String diagnosedBPMedication;

}

 