package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

/**
 * DTO for ANC vaccination and supplements section.
 */
@Data
public class VaccinationAndSupplementsDTO {

    private String ttTdCompleted;
    private Integer folicAcidTotalConsumed;
    private Integer folicAcidProvided;
    private Integer ifaTotalConsumed;
    private Integer ifaProvided;
    private Integer calciumTotalConsumed;
    private Integer calciumProvided;
}
