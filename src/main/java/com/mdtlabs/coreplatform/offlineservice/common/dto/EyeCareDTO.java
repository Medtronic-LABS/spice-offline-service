package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

/**
 * DTO for Eye Care assessment details.
 */
@Data
public class EyeCareDTO {

    private String eyeTestOutcome;

    private String typeOfFrame;

    private String haveTheGlassesBeenSold;

    private String firstTimeUser;
    
    private String glassPower;
    
    private String typeOfGlass;
}

