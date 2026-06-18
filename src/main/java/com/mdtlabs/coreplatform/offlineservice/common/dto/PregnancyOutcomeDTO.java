package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.List;

/**
 * DTO for pregnancy outcome assessment (assessmentDetails.pregnancyOutcome).
 */
@Data
public class PregnancyOutcomeDTO {

    private PregnancyOutcomeAbortionDTO abortion;
    private PregnancyOutcomeDeliveryDTO deliveryOutcomes;
    private PregnancyOutcomeMaternalDeathDTO maternalDeath;
    private List<PregnancyOutcomeNewbornDTO> newbornDetails;
    private AncServicesBirthPreparednessDTO ancServicesBirthPreparedness;
}
