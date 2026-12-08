package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.ParentRowProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.DailyCountProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.FailedSyncProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.HouseholdMemberReferenceDataProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.OfflineSyncStatusProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.OfflineSyncSummaryProjection;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;

import java.util.Date;
import java.util.List;

/**
 * <p>
 * This class is a repository class to perform operation on offline sync repositories
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
@Repository
public interface OfflineSyncRepository extends JpaRepository<OfflineSync, Long> {

    public static final String GET_OFFLINE_SYNC_BY_IDS = "select offlineSync from OfflineSync offlineSync "
            + "where offlineSync.id in (:ids) and offlineSync.isDeleted = false";

    public static final String GET_OFFLINE_SYNC = "select offlineSync from OfflineSync offlineSync"
            + " WHERE (COALESCE(:requestId) is null OR (offlineSync.requestId = :requestId))"
            + " AND (COALESCE(:userId) is null OR (offlineSync.createdBy = :userId))"
            + " AND (COALESCE(:statuses) is null OR (offlineSync.status in (:statuses)))"
            + " AND (COALESCE(:types) is null OR (offlineSync.type in (:types)))"
            + " AND offlineSync.isDeleted = false";

    public static final String GET_LATEST_OFFLINE_SYNC_STATUS = "SELECT os.id AS id, os.status AS status, "
            + "os.updated_at AS updatedAt FROM public.offline_sync os "
            + "WHERE os.is_deleted = false ORDER BY os.id DESC LIMIT 1";

    /**
     * The projection every {@code FailedSyncProjection} query selects, so the Failed listing and the
     * recovered listing always carry the same columns - {@code updatedBy} and {@code updatedByUsername}
     * included, which both listings now report. Never includes request_data.
     */
    public static final String SYNC_SUMMARY_SELECT = "select o.id as id, o.type as type, o.status as status, "
            + "o.retryAttempts as retryAttempts, o.manualRetryCount as manualRetryCount, "
            + "o.txnId as txnId, o.requestId as requestId, "
            + "o.appVersion as appVersion, o.deviceId as deviceId, o.createdBy as createdBy, "
            + "o.errorMessage as errorMessage, o.updatedAt as updatedAt, "
            + "o.updatedBy as updatedBy, u.username as updatedByUsername ";

    /**
     * The source both listings select from. The left join resolves {@code updated_by} to a username and is
     * on the user's primary key, so it can never multiply rows; a row whose user no longer exists keeps a
     * null username instead of dropping out. The counts deliberately use the joinless sources below.
     */
    public static final String SYNC_SUMMARY_SOURCE = "from OfflineSync o left join User u on u.id = o.updatedBy "
            + "where ";

    /**
     * Shared by the Failed listing and its count, so a page and its total can never be taken over
     * different sets of rows.
     */
    public static final String FAILED_SUMMARY_PREDICATE = "(o.status = :failed "
            + "or (o.status = :inProgress and o.updatedAt < :stuckBefore)) and o.isDeleted = false "
            + "and o.fhirId is null and o.updatedAt >= :since and o.type in (:types)";

    public static final String FAILED_SUMMARY_SOURCE = "from OfflineSync o where " + FAILED_SUMMARY_PREDICATE;

    public static final String FAILED_SUMMARIES = SYNC_SUMMARY_SELECT + SYNC_SUMMARY_SOURCE
            + FAILED_SUMMARY_PREDICATE + " order by o.id";

    public static final String COUNT_FAILED_SUMMARIES = "select count(o) " + FAILED_SUMMARY_SOURCE;

    /**
     * Rows that only reached Success because somebody retried them by hand, shared by the recovered listing
     * and its count so a page and its total can never be taken over different sets of rows.
     * <p>
     * {@code manualRetryCount > 0} is the whole discriminator: it is written only by
     * {@link #claimForRetry}, is never reset, and so survives into Success. A row that succeeded on its own,
     * or through an automatic re-queue, sits at 0 and is excluded. {@code fhirId} is deliberately not tested
     * - Success is the authoritative outcome, and a type whose success path stores no FHIR id would
     * otherwise drop out of the listing.
     * </p>
     */
    public static final String RECOVERED_SUMMARY_PREDICATE = "o.status = :success "
            + "and o.manualRetryCount > 0 and o.isDeleted = false and o.updatedAt >= :since "
            + "and o.type in (:types)";

    public static final String RECOVERED_SUMMARY_SOURCE = "from OfflineSync o where " + RECOVERED_SUMMARY_PREDICATE;

    /**
     * Most recently recovered first: an admin opens this to confirm the retry they just ran worked. The
     * username on each row comes from {@link #SYNC_SUMMARY_SOURCE}: {@link #claimForRetry} writes the id of
     * the person who queued the retry, and the job that later marks the row Success keeps that id.
     */
    public static final String RECOVERED_SUMMARIES = SYNC_SUMMARY_SELECT + SYNC_SUMMARY_SOURCE
            + RECOVERED_SUMMARY_PREDICATE + " order by o.updatedAt desc, o.id desc";

    public static final String COUNT_RECOVERED_SUMMARIES = "select count(o) " + RECOVERED_SUMMARY_SOURCE;

    /** The listings above narrowed to one uploading user (created_by), for the per-user Sync health page. */
    String BY_USER = " and o.createdBy = :createdBy";

    public static final String FAILED_SUMMARIES_BY_USER = SYNC_SUMMARY_SELECT + SYNC_SUMMARY_SOURCE
            + FAILED_SUMMARY_PREDICATE + BY_USER + " order by o.id";

    public static final String COUNT_FAILED_SUMMARIES_BY_USER = COUNT_FAILED_SUMMARIES + BY_USER;

    public static final String RECOVERED_SUMMARIES_BY_USER = SYNC_SUMMARY_SELECT + SYNC_SUMMARY_SOURCE
            + RECOVERED_SUMMARY_PREDICATE + BY_USER + " order by o.updatedAt desc, o.id desc";

    public static final String COUNT_RECOVERED_SUMMARIES_BY_USER = COUNT_RECOVERED_SUMMARIES + BY_USER;

    public static final String GET_NEXT_OFFLINE_SYNC_STATUS = "SELECT os.id AS id, os.status AS status, "
            + "os.updated_at AS updatedAt FROM public.offline_sync os "
            + "WHERE os.id > :id AND os.is_deleted = false ORDER BY os.id ASC LIMIT 1";

    public static final String GET_OFFLINE_SYNC_SUMMARY = "SELECT "
            + "CAST(COALESCE(request_data -> 'provenance' ->> 'spiceUserId', "
            + "request_data -> 'encounter' -> 'provenance' ->> 'spiceUserId') AS int) AS spiceUserId, "
            + "type AS type, "
            + "CASE WHEN type = 'Assessment' THEN request_data ->> 'assessmentType' ELSE 'NA' END AS assessmentType, "
            + "status AS status, "
            + "COUNT(*) AS count "
            + "FROM public.offline_sync "
            + "WHERE type IN ('Household', 'HouseholdMember', 'Assessment') "
            + "AND is_deleted = false "
            + "AND (CAST(:startDate AS timestamp) IS NULL OR updated_at >= CAST(:startDate AS timestamp)) "
            + "AND (CAST(:endDate AS timestamp) IS NULL OR updated_at <= CAST(:endDate AS timestamp)) "
            + "AND (COALESCE(:spiceUserIds) IS NULL OR CAST(COALESCE(request_data -> 'provenance' ->> 'spiceUserId', "
            + "request_data -> 'encounter' -> 'provenance' ->> 'spiceUserId') AS int) IN (:spiceUserIds)) "
            + "AND (CAST(:status AS text) IS NULL OR status = :status) "
            + "GROUP BY spiceUserId, type, assessmentType, status "
            + "ORDER BY spiceUserId, type, assessmentType, status";

    public static final String GET_IN_PROGRESS_COUNT = "select count(*) from public.offline_sync "
            + "where status = :status and is_deleted = false";

    /**
     * Count behind {@code GET /offline-sync/count}. The user of a row is read from the first of: its own
     * provenance (Household, HouseholdMember, FollowUps), encounter provenance (Assessment), then, for the
     * batched map rows that carry no provenance of their own, the first element of {@code householdMembers}
     * (HouseholdMemberMap), {@code assessments} or {@code followUps} (MemberAssessmentFollowUpMap).
     * Those arrays are set to null once a map row is processed, so only unprocessed map rows are attributable.
     */
    public static final String GET_IN_PROGRESS_COUNT_FILTERED = "SELECT count(*) FROM public.offline_sync "
            + "WHERE is_deleted = false "
            + "AND (CAST(:status AS text) IS NULL OR status = :status) "
            + "AND (CAST(:type AS text) IS NULL OR type = :type) "
            + "AND (CAST(:assessmentType AS text) IS NULL OR type != 'Assessment' OR request_data ->> 'assessmentType' = :assessmentType) "
            + "AND (COALESCE(:spiceUserIds) IS NULL OR CAST(COALESCE(request_data -> 'provenance' ->> 'spiceUserId', "
            + "request_data -> 'encounter' -> 'provenance' ->> 'spiceUserId', "
            + "request_data -> 'householdMembers' -> 0 -> 'provenance' ->> 'spiceUserId', "
            + "request_data -> 'assessments' -> 0 -> 'encounter' -> 'provenance' ->> 'spiceUserId', "
            + "request_data -> 'followUps' -> 0 -> 'provenance' ->> 'spiceUserId') AS int) IN (:spiceUserIds)) "
            + "AND (CAST(:deviceId AS text) IS NULL OR device_id = :deviceId)";

    public static final String GET_HH_DATA_BY_REFERENCE_IDS = "WITH input_refs AS ("
            + " SELECT trim(ref_id) AS ref_id, ord"
            + " FROM unnest(string_to_array(:referenceIds, ',')) WITH ORDINALITY AS t(ref_id, ord)"
            + " WHERE trim(ref_id) <> ''"
            + ")"
            + " SELECT"
            + " i.ref_id AS referenceId,"
            + " CASE"
            + " WHEN m.reference_id IS NOT NULL THEN m.request_data ->> 'householdReferenceId'"
            + " WHEN hh_input.reference_id IS NOT NULL THEN i.ref_id"
            + " ELSE NULL"
            + " END AS householdReferenceId,"
            + " CASE"
            + " WHEN m.reference_id IS NOT NULL THEN m.fhir_id"
            + " ELSE NULL"
            + " END AS memberId,"
            + " CASE"
            + " WHEN m.reference_id IS NOT NULL THEN hh_member.fhir_id"
            + " WHEN hh_input.reference_id IS NOT NULL THEN hh_input.fhir_id"
            + " ELSE NULL"
            + " END AS householdId"
            + " FROM input_refs i"
            + " LEFT JOIN LATERAL ("
            + " SELECT reference_id, fhir_id, request_data"
            + " FROM offline_sync m"
            + " WHERE m.reference_id = i.ref_id"
            + " AND m.type = 'HouseholdMember'"
            + " AND m.is_deleted = false"
            + " AND m.fhir_id IS NOT NULL"
            + " ORDER BY m.id DESC"
            + " LIMIT 1"
            + " ) m ON true"
            + " LEFT JOIN LATERAL ("
            + " SELECT reference_id, fhir_id"
            + " FROM offline_sync h"
            + " WHERE h.reference_id = i.ref_id"
            + " AND h.type = 'Household'"
            + " AND h.is_deleted = false"
            + " AND h.fhir_id IS NOT NULL"
            + " AND NOT EXISTS ("
            + " SELECT 1 FROM offline_sync mem_only"
            + " WHERE mem_only.reference_id = i.ref_id"
            + " AND mem_only.type = 'HouseholdMember'"
            + " AND mem_only.is_deleted = false"
            + " )"
            + " ORDER BY h.id DESC"
            + " LIMIT 1"
            + " ) hh_input ON true"
            + " LEFT JOIN LATERAL ("
            + " SELECT fhir_id"
            + " FROM offline_sync hh"
            + " WHERE m.reference_id IS NOT NULL"
            + " AND hh.reference_id = (m.request_data ->> 'householdReferenceId')"
            + " AND hh.type = 'Household'"
            + " AND hh.is_deleted = false"
            + " AND hh.fhir_id IS NOT NULL"
            + " ORDER BY hh.id DESC"
            + " LIMIT 1"
            + " ) hh_member ON true"
            + " ORDER BY i.ord";

    /**
     * Get offline sync requests based on id.
     *
     * @param id - ID of the offline sync request.
     * @return - Offline sync requests
     */
    public OfflineSync findByIdAndIsDeletedFalse(Long id);

    /**
     * Get offline sync requests based on ids.
     *
     * @param ids - Offline Sync IDS.
     * @return - Offline sync requests
     */
    @Query(value = GET_OFFLINE_SYNC_BY_IDS)
    public List<OfflineSync> findByIds(@Param(Constants.IDS) List<Long> ids);

    /**
     * Get offline sync requests based on id.
     *
     * @param id - ID of the offline sync request.
     * @return - Offline sync requests
     */
    public OfflineSync findByRequestIdAndReferenceIdAndType(String id, String referenceId, String type);

    /**
     * Whether any non-deleted offline_sync row already exists for this batch requestId.
     *
     * @param requestId client-generated batch id
     * @return true if this request was already ingested
     */
    boolean existsByRequestIdAndIsDeletedFalse(String requestId);

    /**
     * Return the offline_sync row for a txnId, if any.
     *
     * @param txnId client-generated item txn id
     * @return matching row or null
     */
    OfflineSync findByTxnIdAndIsDeletedFalse(String txnId);

    /**
     * Return txn_ids from the given set that are already present on non-deleted rows.
     *
     * @param txnIds candidate txn ids from an incoming sync payload
     * @return existing txn ids
     */
    @Query("select offlineSync.txnId from OfflineSync offlineSync "
            + "where offlineSync.txnId in :txnIds and offlineSync.isDeleted = false")
    List<String> findExistingTxnIds(@Param("txnIds") List<String> txnIds);

    /**
     * Return txn_ids from the given set that any row holds, deleted or not. {@code idx_offline_sync_txn_id_unique}
     * also covers deleted rows, so this is exactly the set an insert would collide with. Used inside the single
     * create-request ingest transaction, where a collision rolls back the whole request instead of one row.
     *
     * @param txnIds candidate txn ids about to be inserted
     * @return txn ids already held by a row
     */
    @Query("select offlineSync.txnId from OfflineSync offlineSync where offlineSync.txnId in :txnIds")
    List<String> findClaimedTxnIds(@Param("txnIds") List<String> txnIds);

    /**
     * Get offline sync requests based on request.
     *
     * @param requestId - Request id.
     * @param userId - User id.
     * @param types - Types.
     * @param statuses - Statuses.
     * @return - List of Offline sync requests
     */
    @Query(value = GET_OFFLINE_SYNC)
    public List<OfflineSync> getOfflineSync(@Param(Constants.REQUEST_ID) String requestId,
                                             @Param(Constants.USER_ID) Long userId,
                                             @Param(Constants.TYPES) List<String> types,
                                             @Param(Constants.STATUSES) List<String> statuses);

    /**
     * Fetch household/member FHIR IDs for reference IDs. Type is inferred from {@code offline_sync}:
     * {@code HouseholdMember} rows use JSON {@code householdReferenceId}; {@code Household} rows
     * return {@code memberId} null and {@code householdReferenceId} equal to input.
     *
     * @param referenceIds comma-separated reference IDs (no commas inside an ID)
     * @return mapping rows preserving input order
     */
    @Query(value = GET_HH_DATA_BY_REFERENCE_IDS, nativeQuery = true)
    List<HouseholdMemberReferenceDataProjection> getHhDataByReferenceIds(@Param("referenceIds") String referenceIds);

    /**
     * Get the latest offline sync record (by highest id).
     *
     * @return projection with id, status, updatedAt
     */
    @Query(value = GET_LATEST_OFFLINE_SYNC_STATUS, nativeQuery = true)
    OfflineSyncStatusProjection getLatestOfflineSyncStatus();

    /**
     * Get the next offline sync record after a given id.
     *
     * @param id - the id to search after
     * @return projection with id, status, updatedAt
     */
    @Query(value = GET_NEXT_OFFLINE_SYNC_STATUS, nativeQuery = true)
    OfflineSyncStatusProjection getNextOfflineSyncStatus(@Param("id") Long id);

    /**
     * Get aggregated counts of offline sync records grouped by spiceUserId, type, assessmentType, status.
     *
     * @param spiceUserIds filter to a list of spice users
     * @return list of summary projections
     */
    @Query(value = GET_OFFLINE_SYNC_SUMMARY, nativeQuery = true)
    List<OfflineSyncSummaryProjection> getOfflineSyncSummary(@Param("startDate") Date startDate,
                                                                @Param("endDate") Date endDate, 
                                                                @Param("spiceUserIds") List<Integer> spiceUserIds,  
                                                                @Param("status") String status);

    /**
     * Get count of offline sync records with a specific status.
     *
     * @param status status to filter by
     * @return count of records
     */
    @Query(value = GET_IN_PROGRESS_COUNT, nativeQuery = true)
    Long getInProgressCount(@Param("status") String status);

    /**
     * Get count of offline sync records filtered by status, type, assessment type, and spice user IDs.
     *
     * @param status         status to filter by (optional)
     * @param type           type to filter by (optional)
     * @param assessmentType assessment type to filter by, only applies when type is 'Assessment' (optional)
     * @param spiceUserIds   list of spice user IDs to filter by (optional)
     * @param deviceId       device ID to filter by (optional)
     * @return count of matching records
     */
    @Query(value = GET_IN_PROGRESS_COUNT_FILTERED, nativeQuery = true)
    Long getInProgressCountFiltered(@Param("status") String status,
                                    @Param("type") String type,
                                    @Param("assessmentType") String assessmentType,
                                    @Param("spiceUserIds") List<Integer> spiceUserIds,
                                    @Param("deviceId") String deviceId);

    /**
     * Failed rows, plus InProgress rows untouched since {@code stuckBefore}, that never produced a FHIR
     * resource, oldest id first, without request_data.
     *
     * @param failed      the failed status value
     * @param inProgress  the in-progress status value
     * @param stuckBefore an InProgress row counts as stuck when it was last updated before this time
     * @param since    only rows updated on or after this time
     * @param types    row types to include (never empty)
     * @param pageable which page to read, and how many rows it holds
     * @return failed rows
     */
    @Query(FAILED_SUMMARIES)
    List<FailedSyncProjection> findFailedSummaries(@Param("failed") String failed,
                                                   @Param("inProgress") String inProgress,
                                                   @Param("stuckBefore") Date stuckBefore,
                                                   @Param("since") Date since,
                                                   @Param("types") List<String> types, Pageable pageable);

    /**
     * How many rows {@link #findFailedSummaries} would return were it not paged. Takes the same arguments,
     * and the caller must pass the same {@code stuckBefore} and {@code since} instants it passed there, or
     * the total will not describe the page.
     *
     * @param failed      the failed status value
     * @param inProgress  the in-progress status value
     * @param stuckBefore an InProgress row counts as stuck when it was last updated before this time
     * @param since       only rows updated on or after this time
     * @param types       row types to include (never empty)
     * @return the matching row count
     */
    @Query(COUNT_FAILED_SUMMARIES)
    long countFailedSummaries(@Param("failed") String failed,
                              @Param("inProgress") String inProgress,
                              @Param("stuckBefore") Date stuckBefore,
                              @Param("since") Date since,
                              @Param("types") List<String> types);

    /**
     * Rows that reached Success only after a manual retry, most recently recovered first, without
     * request_data.
     *
     * @param success  the success status value
     * @param since    only rows updated on or after this time
     * @param types    row types to include (never empty)
     * @param pageable which page to read, and how many rows it holds
     * @return recovered rows
     */
    @Query(RECOVERED_SUMMARIES)
    List<FailedSyncProjection> findRecoveredSummaries(@Param("success") String success,
                                                      @Param("since") Date since,
                                                      @Param("types") List<String> types, Pageable pageable);

    /**
     * How many rows {@link #findRecoveredSummaries} would return were it not paged. Takes the same
     * arguments, and the caller must pass the same {@code since} instant it passed there, or the total will
     * not describe the page.
     *
     * @param success the success status value
     * @param since   only rows updated on or after this time
     * @param types   row types to include (never empty)
     * @return the matching row count
     */
    @Query(COUNT_RECOVERED_SUMMARIES)
    long countRecoveredSummaries(@Param("success") String success,
                                 @Param("since") Date since,
                                 @Param("types") List<String> types);

    /**
     * Parent rows of the given type, one per request_id (the lowest id).
     *
     * @param parentType the parent row type, e.g. MemberAssessmentFollowUpMap or HouseholdMemberMap
     * @param requestIds request ids of the child rows
     * @return parent id per request id
     */
    @Query("select p.requestId as requestId, min(p.id) as id from OfflineSync p "
            + "where p.type = :parentType and p.isDeleted = false and p.requestId in (:requestIds) "
            + "group by p.requestId")
    List<ParentRowProjection> findParentsByRequestId(@Param("parentType") String parentType,
                                                     @Param("requestIds") List<String> requestIds);

    /**
     * Atomically takes ownership of a Failed row for a retry, so two concurrent retry requests can never
     * both re-queue it (a replayed household that already succeeded would be created twice).
     * <p>
     * Resets {@code retryAttempts} - the automatic budget - so the replay gets a full set of auto re-queues
     * and the in-process HAPI index-lag backoff, and bumps {@code manualRetryCount}, which is never reset and
     * so survives to {@code Success} as the record that a human had to step in.
     * <p>
     * Also writes {@code updated_by} to the id of the person who triggered the retry. The replay itself runs
     * later, on the job user, and {@code BaseEntity} keeps a non-null {@code updatedBy} in that case, so the
     * id set here is still the id on the row once it reaches Success.
     * </p>
     *
     * @param updatedBy id of the user who triggered the retry
     * @return 1 when this caller now owns the retry, 0 when the row was no longer Failed
     */
    @Modifying
    @Transactional
    @Query("update OfflineSync o set o.status = :to, o.retryAttempts = 0, "
            + "o.manualRetryCount = o.manualRetryCount + 1, o.updatedAt = CURRENT_TIMESTAMP, "
            + "o.updatedBy = :updatedBy "
            + "where o.id = :id and o.fhirId is null and o.isDeleted = false and (o.status = :failed "
            + "or (o.status = :to and o.updatedAt < :stuckBefore))")
    int claimForRetry(@Param("id") Long id, @Param("failed") String failed, @Param("to") String to,
                      @Param("stuckBefore") Date stuckBefore, @Param("updatedBy") Long updatedBy);

    /**
     * Stamps a txnId on a row that has none, in both the txn_id column and request_data, so a replay is matched
     * to this row instead of creating a second one. Only touches an unfinished row (no FHIR id).
     *
     * @param id    row id
     * @param txnId  the new transaction id
     * @param status the status the row must have, so it is only stamped while claimed
     * @return 1 when the row was updated
     */
    @Modifying
    @Transactional
    @Query(value = "update offline_sync set txn_id = :txnId, "
            + "request_data = jsonb_set(coalesce(request_data::jsonb, '{}'::jsonb), '{txnId}', "
            + "to_jsonb(cast(:txnId as text))), updated_at = now() "
            + "where id = :id and fhir_id is null and status = :status", nativeQuery = true)
    int assignTxnId(@Param("id") Long id, @Param("txnId") String txnId, @Param("status") String status);

    /**
     * Gives a claimed row back to Failed when it could not be queued.
     * <p>
     * Also takes back the {@code manualRetryCount} the claim added: nothing was queued, so no manual retry
     * happened. Floored at 0 rather than decremented blindly, because the {@code status = :from} guard means a
     * concurrent change can skip the release, and the count must never read as negative.
     * <p>
     * Also puts back the {@code updated_at} the row had before the claim. The claim stamps it with now, and a
     * stuck InProgress row is only claimable while that timestamp is older than the stuck window, so leaving
     * the claim's stamp would hide the row from the next retry for the whole window.
     * </p>
     *
     * @param updatedAt the row's {@code updated_at} before it was claimed
     * @return 1 when the claim was released
     */
    @Modifying
    @Transactional
    @Query("update OfflineSync o set o.status = :to, "
            + "o.manualRetryCount = case when o.manualRetryCount > 0 then o.manualRetryCount - 1 else 0 end, "
            + "o.updatedAt = :updatedAt "
            + "where o.id = :id and o.status = :from")
    int releaseClaim(@Param("id") Long id, @Param("from") String from, @Param("to") String to,
                     @Param("updatedAt") Date updatedAt);

    /**
     * Queueable InProgress rows with no recent write and no recent processing claim, and no pending outbox.
     * The outbox count must already be at least one, so a row saved before the outbox existed is not
     * selected and is not given its first entry here ({@link #findStuckQueueableWithoutOutbox} covers the
     * direct-publish mode). A stored FHIR id is still selected: household
     * creation can finish before member updates, and the consumer resumes that household. Does not
     * include ledger-only types. Bounded by how many outbox rows already exist for the id.
     * <p>
     * {@code status} and {@code publish_status} are inlined from {@link Constants#IN_PROGRESS} and
     * {@link Constants#OUTBOX_PENDING}. The matching indexes are partial on those literals, and a generic
     * prepared plan cannot prove that a bind parameter equals the index predicate.
     * <p>
     * Lane (UHIS-3069): a row is migration traffic when its trimmed, lower-cased {@code device_id} is in
     * {@code migrationDeviceIds} - the same rule as {@code ProducerService#isMigrationDevice}. The query
     * returns only the rows whose lane equals {@code migrationLane}. {@code hasMigrationDevices} is false
     * when no migration device is configured, which puts every row in the field lane; the list is then
     * only a placeholder, because an empty IN list is not valid SQL.
     */
    @Query(value = "SELECT * FROM offline_sync o "
            + "WHERE o.status = '" + Constants.IN_PROGRESS + "' AND o.is_deleted = false "
            + "AND o.type IN (:types) "
            + "AND (o.updated_at IS NULL OR o.updated_at < :cutoff) "
            + "AND (o.processing_started_at IS NULL OR o.processing_started_at < :cutoff) "
            + "AND (SELECT COUNT(*) FROM offline_sync_outbox x WHERE x.offline_sync_id = o.id) "
            + "BETWEEN 1 AND (:maxRecoveries - 1) "
            + "AND ((:hasMigrationDevices AND o.device_id IS NOT NULL "
            + "AND LOWER(TRIM(o.device_id)) IN (:migrationDeviceIds)) = :migrationLane) "
            + "AND NOT EXISTS (SELECT 1 FROM offline_sync_outbox x "
            + "WHERE x.offline_sync_id = o.id AND x.publish_status = '" + Constants.OUTBOX_PENDING + "') "
            + "ORDER BY o.id", nativeQuery = true)
    List<OfflineSync> findStuckQueueable(@Param("types") List<String> types, @Param("cutoff") Date cutoff,
                                         @Param("maxRecoveries") int maxRecoveries,
                                         @Param("migrationLane") boolean migrationLane,
                                         @Param("hasMigrationDevices") boolean hasMigrationDevices,
                                         @Param("migrationDeviceIds") List<String> migrationDeviceIds,
                                         Pageable pageable);

    /**
     * Direct-publish mode only: the same idle, queueable InProgress rows of one lane as
     * {@link #findStuckQueueable}, but those with no {@code offline_sync_outbox} row at all. A row published
     * directly and confirmed has none; one whose publish was lost (the pod died between commit and publish)
     * has none either and would otherwise stay InProgress forever. Only rows created at or after
     * {@code createdAfter} are returned, so an old row that predates the outbox (pre-UHIS-3190) is still
     * left alone. With no outbox row there is no pending one, and the recovery cap cannot have been reached.
     * <p>
     * Kept as its own query rather than an extra branch of {@link #findStuckQueueable}, so that query and its
     * recovery cap stay exactly as they were, and each selects its own page.
     */
    @Query(value = "SELECT * FROM offline_sync o "
            + "WHERE o.status = '" + Constants.IN_PROGRESS + "' AND o.is_deleted = false "
            + "AND o.type IN (:types) "
            + "AND (o.updated_at IS NULL OR o.updated_at < :cutoff) "
            + "AND (o.processing_started_at IS NULL OR o.processing_started_at < :cutoff) "
            + "AND o.created_at >= :createdAfter "
            + "AND ((:hasMigrationDevices AND o.device_id IS NOT NULL "
            + "AND LOWER(TRIM(o.device_id)) IN (:migrationDeviceIds)) = :migrationLane) "
            + "AND NOT EXISTS (SELECT 1 FROM offline_sync_outbox x WHERE x.offline_sync_id = o.id) "
            + "ORDER BY o.id", nativeQuery = true)
    List<OfflineSync> findStuckQueueableWithoutOutbox(@Param("types") List<String> types, @Param("cutoff") Date cutoff,
                                                      @Param("createdAfter") Date createdAfter,
                                                      @Param("migrationLane") boolean migrationLane,
                                                      @Param("hasMigrationDevices") boolean hasMigrationDevices,
                                                      @Param("migrationDeviceIds") List<String> migrationDeviceIds,
                                                      Pageable pageable);

    /**
     * Same idle queueable rows as {@link #findStuckQueueable}, once the outbox count has reached the
     * recovery cap. The sweeper marks these Failed instead of publishing another message.
     * {@code status} and {@code publish_status} stay inlined so the partial indexes remain usable.
     */
    @Query(value = "SELECT * FROM offline_sync o "
            + "WHERE o.status = '" + Constants.IN_PROGRESS + "' AND o.is_deleted = false "
            + "AND o.type IN (:types) "
            + "AND (o.updated_at IS NULL OR o.updated_at < :cutoff) "
            + "AND (o.processing_started_at IS NULL OR o.processing_started_at < :cutoff) "
            + "AND (SELECT COUNT(*) FROM offline_sync_outbox x WHERE x.offline_sync_id = o.id) >= :maxRecoveries "
            + "AND ((:hasMigrationDevices AND o.device_id IS NOT NULL "
            + "AND LOWER(TRIM(o.device_id)) IN (:migrationDeviceIds)) = :migrationLane) "
            + "AND NOT EXISTS (SELECT 1 FROM offline_sync_outbox x "
            + "WHERE x.offline_sync_id = o.id AND x.publish_status = '" + Constants.OUTBOX_PENDING + "') "
            + "ORDER BY o.id", nativeQuery = true)
    List<OfflineSync> findExhaustedQueueable(@Param("types") List<String> types, @Param("cutoff") Date cutoff,
                                             @Param("maxRecoveries") int maxRecoveries,
                                             @Param("migrationLane") boolean migrationLane,
                                             @Param("hasMigrationDevices") boolean hasMigrationDevices,
                                             @Param("migrationDeviceIds") List<String> migrationDeviceIds,
                                             Pageable pageable);

    /**
     * Moves an InProgress row to Failed. A row that has already left InProgress, including Success, is
     * left unchanged. {@code error} is the message to store; the caller keeps a useful existing message
     * when the new one is blank.
     *
     * @return 1 when this call recorded the failure, 0 when the row was no longer InProgress
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Transactional
    @Query("update OfflineSync o set o.status = :failed, o.errorMessage = :error, "
            + "o.updatedAt = CURRENT_TIMESTAMP "
            + "where o.id = :id and o.status = :inProgress and o.isDeleted = false")
    int failIfInProgress(@Param("id") Long id, @Param("inProgress") String inProgress,
                         @Param("failed") String failed, @Param("error") String error);

    /**
     * InProgress rows the consumer never reads (ledgers and unknown types). Logged, not republished.
     * {@code status} is inlined so {@code idx_offline_sync_stuck_in_progress} stays usable for a generic plan.
     */
    @Query(value = "SELECT o.id FROM offline_sync o "
            + "WHERE o.status = '" + Constants.IN_PROGRESS + "' AND o.is_deleted = false AND o.fhir_id IS NULL "
            + "AND o.type NOT IN (:types) "
            + "AND (o.updated_at IS NULL OR o.updated_at < :cutoff) "
            + "ORDER BY o.id", nativeQuery = true)
    List<Number> findStuckNonQueueableIds(@Param("types") List<String> types, @Param("cutoff") Date cutoff,
                                          Pageable pageable);

    /** {@link #findFailedSummaries} for one uploading user. */
    @Query(FAILED_SUMMARIES_BY_USER)
    List<FailedSyncProjection> findFailedSummariesByUser(@Param("failed") String failed,
                                                         @Param("inProgress") String inProgress,
                                                         @Param("stuckBefore") Date stuckBefore,
                                                         @Param("since") Date since,
                                                         @Param("types") List<String> types,
                                                         @Param("createdBy") Long createdBy, Pageable pageable);

    /** {@link #countFailedSummaries} for one uploading user. */
    @Query(COUNT_FAILED_SUMMARIES_BY_USER)
    long countFailedSummariesByUser(@Param("failed") String failed,
                                    @Param("inProgress") String inProgress,
                                    @Param("stuckBefore") Date stuckBefore,
                                    @Param("since") Date since,
                                    @Param("types") List<String> types,
                                    @Param("createdBy") Long createdBy);

    /** {@link #findRecoveredSummaries} for one uploading user. */
    @Query(RECOVERED_SUMMARIES_BY_USER)
    List<FailedSyncProjection> findRecoveredSummariesByUser(@Param("success") String success,
                                                            @Param("since") Date since,
                                                            @Param("types") List<String> types,
                                                            @Param("createdBy") Long createdBy, Pageable pageable);

    /** {@link #countRecoveredSummaries} for one uploading user. */
    @Query(COUNT_RECOVERED_SUMMARIES_BY_USER)
    long countRecoveredSummariesByUser(@Param("success") String success,
                                       @Param("since") Date since,
                                       @Param("types") List<String> types,
                                       @Param("createdBy") Long createdBy);

    /** Uploads per day and status for one user since {@code from}. Days are UTC. */
    @Query(value = "select cast(created_at at time zone 'UTC' as date) as day, status as label, count(*) as total,"
            + " 0 as firstTime from offline_sync where created_by = :userId and created_at >= :from"
            + " and is_deleted = false group by 1, 2 order by 1", nativeQuery = true)
    List<DailyCountProjection> findDailyUploads(@Param("userId") Long userId, @Param("from") Date from);

    /** When the user's newest upload with the given status was received. */
    @Query("select max(o.createdAt) from OfflineSync o where o.createdBy = :userId and o.isDeleted = false"
            + " and o.status = :status")
    Date findLastUploadWithStatus(@Param("userId") Long userId, @Param("status") String status);
}
