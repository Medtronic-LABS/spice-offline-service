package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.Date;
import java.util.List;

/**
 * <p>
 * This is a DTO class for a common request.
 * </p>
 *
 */
@Data
public class RequestDTO {

    private String appType;

    private String requestId;

    private String patientId;

    private String memberId;

    /** Household member IDs (RelatedPerson). When set, assessment history is scoped to these members only. */
    private List<String> memberIds;

    private List<String> villageIds;

    private String villageId;

    private List<String> types;

    private List<String> statuses;

    private Long userId;

    private int skip;

    private int limit;

    private boolean isDataRequired;

    private Date currentSyncTime;

    private Date lastSyncTime;

    private String appVersionName;

    private String deviceId;

    /**
     * Resync token the device is applying, sent on every fetch until its scoped download succeeds.
     * Not used for serving; recorded in offline_sync_log.request_data so support can tell which
     * devices have applied a reset (UHIS-3301).
     */
    private String resyncToken;

    /**
     * Scope of {@link #resyncToken}: HOUSEHOLDS, MEMBERS or ASSESSMENT_HISTORY.
     */
    private String resyncScope;

    private String signature;

    private ProvenanceDTO provenance;

    private String roleName;

    /**
     * Optional FHIR Practitioner resource id (numeric part of Practitioner/{id} on Encounter.participant).
     * When set, results are limited to encounters that practitioner participated in.
     */
    private String practitionerId;

}
