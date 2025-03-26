package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.Date;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class PrescriptionDTO {

    private Long prescribedDays;

    private String medicationName;

    private int frequency;

    private String frequencyName;

    private Date prescribedSince;

    private Date endDate;

    private Boolean isActive;

    private Boolean isDeleted;

}
