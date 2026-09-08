package com.mdtlabs.coreplatform.offlineservice.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.mdtlabs.coreplatform.offlineservice.common.FlexibleStringDeserializer;
import lombok.Data;
import java.util.Map;

/**
 * <p>
 * This is a DTO class for AssessmentDTO Details entity.
 * </p>
 *
 * @author Praveen created on Mar 26, 2024
 */
@Data
public class AssessmentDetailsDTO {

    @JsonDeserialize(using = FlexibleStringDeserializer.class)
    private Map<String, Object> generalInformation;

    private ICCMDTO iccm;

    private OtherSymptomsDTO otherSymptoms;

    private AncDTO anc;

    private FamilyPlanningDTO familyPlanning;

    private PncMotherDTO pncMother;

    private PncNeonatalDTO pncNeonatal;

    private PncChildDTO pncChild;

    private TbDTO tb;

    private CBSDTO cbs;

    private NCDDTO ncd;

    private EyeCareDTO eyeCare;

    @JsonProperty("eye_care")
    private EyeCareSectionDTO eyeCareSection;

    private CataractDTO cataract;

    private PwProfileDTO pwProfile;

    private PregnancyOutcomeDTO pregnancyOutcome;

    private ChildImmunizationDTO childImmunization;

    @JsonProperty("other_services")
    private OtherServicesDTO otherServices;
}
