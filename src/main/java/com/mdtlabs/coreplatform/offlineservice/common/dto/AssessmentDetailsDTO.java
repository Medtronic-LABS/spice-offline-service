package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

/**
 * <p>
 * This is a DTO class for AssessmentDTO Details entity.
 * </p>
 *
 * @author Praveen created on Mar 26, 2024
 */
@Data
public class AssessmentDetailsDTO {

    private String generalInformation;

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

    private CataractDTO cataract;

    private PwProfileDTO pwProfile;

    private PregnancyOutcomeDTO pregnancyOutcome;
}
