package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.Map;

import lombok.Data;

/**
 * DTO for Cataract assessment details.
 */
@Data
public class CataractDTO {

    private CataractDetailsDTO cataract;

    private ReferralInformationDTO referralInformation;

    private NCDDTO ncd;

    private Map<String, Object> generalInformation;
}

