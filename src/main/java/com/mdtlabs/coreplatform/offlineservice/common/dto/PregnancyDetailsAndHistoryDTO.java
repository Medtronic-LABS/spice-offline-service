package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.io.Serializable;
import java.util.Date;

/**
 * Pregnancy details and history for PWPROFILE assessment (e.g. LMP, gravida, parity).
 */
@Data
public class PregnancyDetailsAndHistoryDTO implements Serializable {

    private Date lmp;

    private Double gravida;

    private Double parity;

    private Double livingChildren;

    private String pregnancyTest;

    private Date ageOfLastChild;
}
