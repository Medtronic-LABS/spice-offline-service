package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.List;

import lombok.Data;

/**
 * This DTO class for NCD Symptoms Log observation.
 *
 * @author vigneshkumar created on March 05, 2026
 */
@Data
public class SymptomsLogDTO {

    private List<String> ncdSymptoms;

    private String newWorseningSymptoms;

    private String hasSymptoms;

    private String compliance;

    private String ncdSymptomsMedication;
}
