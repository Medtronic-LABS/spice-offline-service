package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.Date;
import java.util.List;

/**
 * <p>
 * This is a DTO class for a Household sequence
 * </p>
 *
 * @author Praveen created on Aprils 16, 2024
 */
@Data
public class HouseholdSequenceDTO {

    private String villageId;
    private Long sequence;

}
