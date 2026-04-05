package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.io.Serializable;

import lombok.Data;

/**
 * Response row for {@code POST /offline-sync/get-hh-data-by-referenceIds}.
 */
@Data
public class HouseholdMemberReferenceDataDTO implements Serializable {

    private static final long serialVersionUID = 1L;

    private String referenceId;
    private String householdReferenceId;
    private String memberId;
    private String householdId;
}
