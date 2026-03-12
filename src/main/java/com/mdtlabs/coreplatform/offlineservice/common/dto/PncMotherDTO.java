package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.Date;
import java.util.List;

import lombok.Data;

/**
 * This DTO class for PNC mother observation.
 * 
 * @author Praveen created on Mar 26, 2024
 */
@Data
public class PncMotherDTO {
    
    private List<String> pncMotherSigns;

    private String otherSigns;

    private Date dateOfDelivery;

    private String noOfNeonates;

    private String neonatePatientId;

    private String neonatePatientReferenceId;

    private Boolean fatherPresent;

    private Boolean exclusivelyBreastfeeding;

    private Boolean sleepsUnderBedNet;

    private Boolean chlorhexidine;

    private long visitNo;

    private String neonateOutcome;

    /**
     * Nested pregnancy history for PNC mother flow.
     * JSON path: assessmentDetails.pncMother.pregnancyHistory.{gravida, parity, livingChildren}
     */
    private PregnancyHistory pregnancyHistory;

    /**
     * Nested maternal health assessment for PNC mother flow.
     * JSON path: assessmentDetails.pncMother.maternalHealthAssessment.{...}
     */
    private MaternalHealthAssessment maternalHealthAssessment;

    /**
     * Nested postpartum contraception for PNC mother flow.
     * JSON path: assessmentDetails.pncMother.postpartumContraception.familyPlanningMethods
     */
    private PostpartumContraception postpartumContraception;

    @Data
    public static class PregnancyHistory {
        private Integer gravida;
        private Integer parity;
        private Integer livingChildren;
    }

    @Data
    public static class MaternalHealthAssessment {
        private String gdmPatient;
        private String bloodSugar;
        private String edema;
        private String diastolicUnit;
        private List<String> postpartumDangerSigns;
        private String hemoglobinUnit;
        private Double hemoglobin;
        private String pulseUnit;
        private String systolicUnit;
        private Double randomBloodSugar;
        private String vitaminAConsumed;
        private String temperatureUnit;
        private String urinaryBilirubin;
        private Double temperature;
        private String dmPatient;
        private String onTreatmentHtnEclampsia;
        private Integer daysSinceDelivery;
        private String urinaryAlbumin;
        private String htnPatient;
        private String ifaTabletsProvided;
        private String calciumTabletsConsumed;
        private String fastingBloodSugarUnit;
        private Double weight;
        private String calciumTabletsProvided;
        private String systolic;
        private String diastolic;
        private String pulse;
        private String randomBloodSugarUnit;
        private String eclampsia;
        private String onTreatmentDmGdm;
        private String ifaTabletsConsumed;
        private String weightUnit;
    }

    @Data
    public static class PostpartumContraception {
        private String familyPlanningMethods;
    }
}
