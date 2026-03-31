package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.List;
import java.util.Map;

/**
 * DTO for ANC summary (highRiskPregnantWoman, gapsInAnc) used for next-visit summary on mobile.
 */
@Data
public class AncSummaryDTO {

    private Map<String, List<String>> highRiskPregnantWoman;
    private List<String> gapsInAnc;
}
