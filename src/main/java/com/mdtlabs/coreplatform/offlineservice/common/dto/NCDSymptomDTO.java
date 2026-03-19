package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

/**
 * This DTO class for NCD Symptoms Log observation.
 *
 * @author Vigneshkumar created on March 04, 2026
 */
@Data
public class NCDSymptomDTO {

    private String name;

    private String cultureValue;

    private String id;

    private String value;
} 