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
     * Lists one page of Failed rows that have no FHIR id yet. request_data is never returned. Each row
     * carries {@code updatedByUsername}, the username behind {@code updated_by} - on a row that has already
     * been retried by hand, the person who triggered that retry.
     * <p>
     * {@code category} is derived in Java from the stored error, so it cannot be filtered in SQL. A
     * category-filtered call therefore scans a bounded window of the look-back period rather than paging
     * the table, and its {@code totalCount} counts only the matches inside that window. Unfiltered calls
     * are paged in SQL and their {@code totalCount} is exact.
     * </p>
     *
     * @param sinceDays look-back window in days (default 7, max 90)
     * @param type      Household, Assessment or HouseholdMember, null for all three
     * @param category  TRANSIENT, BLANK, DETERMINISTIC, DUPLICATE, UNKNOWN or STUCK, null for all
     * @param skip      rows to skip (default 0). Resolved through
     *                  {@link com.mdtlabs.coreplatform.commonservice.common.util.Pagination}, as everywhere
     *                  else on the platform, so it moves in whole pages: pass a multiple of {@code limit}
     * @param limit     rows per page (default 100, max 500)
     * @return the requested page, oldest first, with the number of rows that match the filters
     */
    default ResponseListDTO<FailedSyncDTO> listFailed(Integer sinceDays, String type, String category, Integer skip,
                                                      Integer limit) {
        return listFailed(sinceDays, type, category, skip, limit, null);
    }

    /**
     * {@link #listFailed(Integer, String, String, Integer, Integer)} narrowed to the rows one user uploaded.
     *
     * @param spiceUserId created_by to match, null for all users
     */
    ResponseListDTO<FailedSyncDTO> listFailed(Integer sinceDays, String type, String category, Integer skip,
                                              Integer limit, Long spiceUserId);

    /**
     * Lists one page of rows that reached Success only because somebody retried them by hand, most recently
     * recovered first. request_data is never returned, and no row here is retryable.
     * <p>
     * Selected by {@code status = Success and manualRetryCount > 0}: the count is written only by a manual
     * claim and is never reset, so it survives to Success. A row that succeeded on its own, or through an
     * automatic re-queue, is not listed. Here {@code updatedByUsername} always names the person who
     * triggered the manual retry the row then completed. Paging, the category filter and its bounded scan
     * behave exactly as in {@link #listFailed}.
     * </p>
     * <p>
     * {@code category} is classified from the error the row still carries from before it succeeded, read at
     * list time. Nothing clears {@code error_message} on success, but an automatic re-queue between the
     * manual retry and the success can overwrite it, so the category is the last failure recorded rather
     * than necessarily the one the admin retried. A row that was stuck rather than Failed usually carries no
     * error at all and so reads as BLANK.
     * </p>
     *
     * @param sinceDays look-back window in days on updated_at, i.e. when the row succeeded (default 7, max 90)
     * @param type      Household, Assessment or HouseholdMember, null for all three
     * @param category  TRANSIENT, BLANK, DETERMINISTIC, DUPLICATE or UNKNOWN, null for all. STUCK never matches here,
     *                  because it only describes an InProgress row
     * @param skip      rows to skip (default 0), a multiple of {@code limit}
     * @param limit     rows per page (default 100, max 500)
     * @return the requested page, with the number of rows that match the filters
     */
    default ResponseListDTO<FailedSyncDTO> listRecovered(Integer sinceDays, String type, String category,
                                                         Integer skip, Integer limit) {
        return listRecovered(sinceDays, type, category, skip, limit, null);
    }

    /**
     * {@link #listRecovered(Integer, String, String, Integer, Integer)} narrowed to the rows one user uploaded.
     *
     * @param spiceUserId created_by to match, null for all users
     */
    ResponseListDTO<FailedSyncDTO> listRecovered(Integer sinceDays, String type, String category, Integer skip,
                                                 Integer limit, Long spiceUserId);

    /**
     * Re-queues Failed rows, either the given ids or every row a plain retry would pick up. When
     * {@code request.ids()} is empty and {@code request.spiceUserId()} is set, only that user's rows are
     * considered - the same scoping {@link #listFailed} applies when it is given a {@code spiceUserId}.
     *
     * @param request what to retry
     * @return one result per row considered
     */
    List<FailedSyncRetryResult> retry(FailedSyncRetryRequest request);
}
