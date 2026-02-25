package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.io.Serializable;

/**
 * Pregnant women profiling assessment details.
 */
@Data
public class PwProfileDTO implements Serializable {

    private PregnancyDetailsAndHistoryDTO pregnancyDetailsAndHistory;
}
