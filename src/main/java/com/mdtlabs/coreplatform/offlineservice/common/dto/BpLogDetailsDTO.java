package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

/**
 * This DTO class for Bp log details.
 *
 * @author vigneshkumar created on March 05, 2026
 */
@Data
public class BpLogDetailsDTO {

    private Integer systolic;

    private Integer diastolic;

    private Integer pulse;
}
