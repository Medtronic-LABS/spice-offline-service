package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import java.util.List;

import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryRequest;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryResult;

/**
 * Finds offline_sync rows that ended in Failed and re-queues them, so support does not need
 * database or RabbitMQ credentials to recover them.
 */
public interface FailedSyncService {

    /**
     * Lists one page of Failed rows that have no FHIR id yet. request_data is never returned.
     * <p>
     * {@code category} is derived in Java from the stored error, so it cannot be filtered in SQL. A
     * category-filtered call therefore scans a bounded window of the look-back period rather than paging
     * the table, and its {@code totalCount} counts only the matches inside that window. Unfiltered calls
     * are paged in SQL and their {@code totalCount} is exact.
     * </p>
     *
     * @param sinceDays look-back window in days (default 7, max 90)
     * @param type      Household, Assessment or HouseholdMember, null for all three
     * @param category  TRANSIENT, BLANK, DETERMINISTIC, UNKNOWN or STUCK, null for all
     * @param skip      rows to skip (default 0). Resolved through
     *                  {@link com.mdtlabs.coreplatform.commonservice.common.util.Pagination}, as everywhere
     *                  else on the platform, so it moves in whole pages: pass a multiple of {@code limit}
     * @param limit     rows per page (default 100, max 500)
     * @return the requested page, oldest first, with the number of rows that match the filters
     */
    ResponseListDTO<FailedSyncDTO> listFailed(Integer sinceDays, String type, String category, Integer skip,
                                              Integer limit);

    /**
     * Re-queues Failed rows, either the given ids or every row a plain retry would pick up.
     *
     * @param request what to retry
     * @return one result per row considered
     */
    List<FailedSyncRetryResult> retry(FailedSyncRetryRequest request);
}
