package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.Date;
import java.util.List;

/**
 * One Failed offline_sync row as returned by {@code GET /offline-sync/failed}. Deliberately has no
 * request_data, so the listing carries no patient or household details.
 *
 * @param id             offline_sync id
 * @param type           Household, Assessment or HouseholdMember
 * @param status         Failed, or InProgress when stuck past the threshold
 * @param retryAttempts  attempts already used
 * @param manualRetryCount how many times an admin has queued a manual retry for this row; never reset, so it
 *                       keeps counting across failures and survives to Success
 * @param txnId          device transaction id
 * @param requestId      sync request id shared by everything ingested together
 * @param appVersion     app version that sent it
 * @param deviceId       device id
 * @param createdBy      spice user id that synced it
 * @param createdByUsername username of that user, null if the user no longer exists
 * @param createdByRoles    that user's role names
 * @param errorMessage   stored error, truncated
 * @param category       TRANSIENT, BLANK, DETERMINISTIC, UNKNOWN, or STUCK for an InProgress row
 * @param retryable      true when a plain retry (no ids, no force) would pick it up
 * @param parentId       for an Assessment or a HouseholdMember, the parent row that gets replayed instead
 *                       (null means no parent was found, so the row cannot be retried); otherwise null
 * @param updatedAt      when it was last marked Failed
 */
public record FailedSyncDTO(Long id, String type, String status, Integer retryAttempts, Integer manualRetryCount,
                            String txnId, String requestId,
                            String appVersion, String deviceId, Long createdBy, String createdByUsername,
                            List<String> createdByRoles, String errorMessage,
                            String category, boolean retryable, Long parentId, Date updatedAt) {
}
