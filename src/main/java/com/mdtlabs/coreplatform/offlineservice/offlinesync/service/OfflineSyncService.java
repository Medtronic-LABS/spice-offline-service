package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import com.mdtlabs.coreplatform.commonservice.common.model.dto.OfflineSyncLogDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberReferenceDataDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncStatusDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncSummaryDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncCandidate;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncOutcome;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncResponsePayload;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
import org.springframework.messaging.MessageHeaders;

import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

public interface OfflineSyncService {

    /**
     * Push the request to the request queue.
     *
     * @param request - Offline sync DTO
     */
    public void createOfflineSync(Map<String, Object> request);

    /**
     * Save offline sync log
     * @param offlineSyncLogDTO The DTO containing offline sync log details.
     * @return {@code true} if the log was saved successfully, {@code false} otherwise.
     */
    public Boolean saveOfflineSyncLog(OfflineSyncLogDTO offlineSyncLogDTO);

    /**
     * Process request queue
     *
     * @param data - Content of the request
     * @param headers - Headers of the request
     */
    public void processRequestQueue(String data, MessageHeaders headers);

    /**
     * Generate the response based on uuid.
     *
     * @param request - Request DTO
     */
    public void generateResponse(RequestDTO request);

    /**
     * Load messages from response queue
     *
     * @param data - Content of the request
     * @param headers - Headers of the request
     */
    public void processResponseQueue(String data, MessageHeaders headers);

    /**
     * Get offline sync status list
     *
     * @param request - Request DTO
     * @return List of offline sync
     */
    public ResponseListDTO<OfflineSyncDTO> getOfflineSyncStatusList(RequestDTO request);

    /**
     * Stream JSON file from S3 bucket
     *
     * @param request - Request DTO
     * @return File DTO
     */
    public FileDTO getJsonFile(RequestDTO request);

    /**
     * Fetch synced data for Household, Household Member, ...etc.
     * <p>
     * A first-time sync is served from its pre-generated file when one is available, in which case
     * the result carries already-gzipped bytes to stream straight through; otherwise the payload is
     * assembled live as before and returned for serialization.
     *
     * @param request - Request DTO
     * @return - synced data response, either assembled or pre-generated
     */
    public OfflineSyncResponseDTO fetchSyncedData(RequestDTO request) throws ExecutionException, InterruptedException;

    /**
     * Bring one user's pre-generated first-sync file up to date, refreshing it with deltas or
     * rebuilding it from scratch as required. Called by the nightly scheduler, once per user.
     *
     * @param candidate - the user to generate for, with the scope their payload is built under
     * @return what was done, for per-run reporting
     */
    PreSyncOutcome refreshPreSyncFile(PreSyncCandidate candidate);

    /**
     * Fetch synced household data only, scoped by villageIds/lastSyncTime. Does not affect
     * {@link #fetchSyncedData}.
     *
     * @param request - Request DTO
     * @return - synced household data response
     */
    SyncResponsePayload fetchSyncedHouseholds(RequestDTO request);

    /**
     * Fetch synced household member data only, scoped by villageIds/lastSyncTime. Does not
     * affect {@link #fetchSyncedData}.
     *
     * @param request - Request DTO
     * @return - synced household member data response
     */
    SyncResponsePayload fetchSyncedMembers(RequestDTO request);

    /**
     * Fetch synced pregnancy info data only, scoped by villageIds/lastSyncTime. Does not affect
     * {@link #fetchSyncedData}.
     *
     * @param request - Request DTO
     * @return - synced pregnancy info data response
     */
    SyncResponsePayload fetchSyncedPregnancyInfo(RequestDTO request);

    /**
     * Fetch synced follow-up data (plus follow-up criteria) only, scoped by
     * villageIds/lastSyncTime. Does not affect {@link #fetchSyncedData}.
     *
     * @param request - Request DTO
     * @return - synced follow-up data response
     */
    SyncResponsePayload fetchSyncedFollowUps(RequestDTO request);

    /**
     * Gets member assessment history for all members in the given villages.
     * <p>
     * A village-scoped first sync ({@code lastSyncTime == null}, no {@code memberId}) is served
     * from the pre-generated slice file when one exists, so the return type mirrors the other
     * first-sync endpoints: either an already-gzipped stream (cache hit) or a freshly assembled
     * {@code List<AssessmentHistoryItemDTO>} still needing serialization. A member-scoped or
     * incremental request is always assembled live.
     *
     * @param request request with villageIds and/or memberId, optional lastSyncTime, currentSyncTime
     * @return the assessment-history payload to stream back
     */
    SyncResponsePayload getMemberAssessmentHistory(RequestDTO request);

    /**
     * Fetch household/member mapping details by household member reference IDs.
     *
     * @param referenceIds household member reference IDs
     * @return mapping response rows preserving request order
     */
    List<HouseholdMemberReferenceDataDTO> getHhDataByReferenceIds(List<String> referenceIds);

    /**
     * Get cached/fresh job-user access token for internal API calls.
     *
     * @return bearer token
     */
    String getAccessToken();

    /**
     * fetch offline sync details of user
     *
     * @param userId
     */
    public OfflineSyncLog fetchUserOfflineSyncDetails(Long userId);

    /**
     * <p>
     *     This method used to retrieve the linked organization ids bsed on userId.
     * </p>
     *
     * @param userId    user id.
     * @return          linked organization ids.
     */
    List<Long> getOrganizationIdsBasedOnUserId(Long userId);

    /**
     * Get the latest offline sync record status.
     *
     * @return OfflineSyncStatusDTO with id, status, updatedAt
     */
    OfflineSyncStatusDTO getLatestOfflineSyncStatus();

    /**
     * Get the next offline sync record after a given id.
     *
     * @param id the id to search after
     * @return OfflineSyncStatusDTO with id, status, updatedAt
     */
    OfflineSyncStatusDTO getNextOfflineSyncStatus(Long id);

    /**
     * Get count of offline sync records with 'InProgress' status.
     *
     * @return count of records
     */
    Long getInProgressCount();

    /**
     * Get count of offline sync records with a specific status.
     *
     * @param status status to filter by
     * @return count of records
     */
    Long getInProgressCount(String status);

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
    Long getStatusCountFiltered(String status, String type, String assessmentType, List<Integer> spiceUserIds,
                                String deviceId);

    /**
     * Get aggregated summary of offline sync records grouped by spice user, type, assessment type, and status.
     *
     * @param startDate filter to a start date
     * @param endDate filter to a end date
     * @param spiceUserIds filter to a list of spice users
     * @param status filter to a list of status
     * @return list of OfflineSyncSummaryDTO
     */
    List<OfflineSyncSummaryDTO> getOfflineSyncSummary(Date startDate, Date endDate, List<Integer> spiceUserIds, String status);

    /**
     * Soft-deletes the pre-generated first-sync slices of the given users, so their next full fetch
     * is assembled live. Called by user-service when a remote resync is triggered or released.
     *
     * @param usernames the users whose slices to drop; null or empty is a no-op
     * @return number of slice rows invalidated
     */
    int invalidatePreSyncFiles(List<String> usernames);
}
