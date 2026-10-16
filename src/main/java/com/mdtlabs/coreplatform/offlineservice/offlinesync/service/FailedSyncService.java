package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import java.util.List;

import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryRequest;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryResult;

/**
 * Finds offline_sync rows that ended in Failed and re-queues them, so support does not need
 * database or RabbitMQ credentials to recover them.
 */
public interface FailedSyncService {

    /**
     * Lists Failed rows that have no FHIR id yet. request_data is never returned.
     *
     * @param sinceDays look-back window in days (default 7, max 90)
     * @param type      Household, Assessment or HouseholdMember, null for all three
     * @param category  TRANSIENT, BLANK, DETERMINISTIC or UNKNOWN, null for all
     * @param limit     maximum rows (default 100, max 500)
     * @return the matching rows, oldest first
     */
    List<FailedSyncDTO> listFailed(Integer sinceDays, String type, String category, Integer limit);

    /**
     * Re-queues Failed rows, either the given ids or every row a plain retry would pick up.
     *
     * @param request what to retry
     * @return one result per row considered
     */
    List<FailedSyncRetryResult> retry(FailedSyncRetryRequest request);
}
