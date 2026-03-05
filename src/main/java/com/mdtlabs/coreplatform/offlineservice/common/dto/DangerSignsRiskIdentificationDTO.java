package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.List;

/**
 * DTO for ANC danger signs and risk identification section.
 */
@Data
public class DangerSignsRiskIdentificationDTO {

    private List<String> dangerSignsExperienced13To27;
    private List<String> dangerSignsExperienced12;
    private List<String> dangerSignsExperienced28To40;
}
