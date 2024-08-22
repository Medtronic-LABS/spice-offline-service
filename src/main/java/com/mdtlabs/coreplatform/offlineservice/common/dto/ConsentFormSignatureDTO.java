package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;


/**
 * This DTO class for Consent form signature
 *
 * @author Praveen created on Aug 20, 2024
 */
@Data
public class ConsentFormSignatureDTO {

    public ConsentFormSignatureDTO(String patientId, String signature) {
        this.patientId = patientId;
        this.signature = signature;
    }

    private String patientId;

    private String signature;
}
