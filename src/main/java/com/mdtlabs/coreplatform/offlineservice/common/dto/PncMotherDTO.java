package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.List;

/**
 * This DTO class for PNC mother observation.
 * 
 * @author Praveen created on Mar 26, 2024
 */
@Data
public class PncMotherDTO {
    
    private List<String> dangerSigns;

    private Boolean fatherPresent;

    private Boolean exclusivelyBreastfeeding;

    private Boolean sleepsUnderBedNet;

    private Boolean chlorhexidine;

    private long visitNo;
}
