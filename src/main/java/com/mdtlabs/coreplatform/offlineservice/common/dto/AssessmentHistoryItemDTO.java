package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.io.Serializable;
import java.util.Date;
import java.util.HashMap;

import lombok.Data;

/**
 * DTO for a single item in member assessment history list.
 * Flat structure tagged with householdMemberId, consistent with PregnancyInfo pattern.
 */
@Data
public class AssessmentHistoryItemDTO implements Serializable {

    private String householdMemberId;
    private Date visitDate;
    private String serviceProvided;
    private String referralStatus;
    private String referralReason;
    private String encounterId;
    private Date nextFollowUpDate;
    private boolean isLatestVisit;
    private HashMap<String, Serializable> currentStatus;
}
