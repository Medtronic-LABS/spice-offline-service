package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import com.mdtlabs.coreplatform.commonservice.common.model.dto.OfflineSyncLogDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberReferenceDataDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentHistoryItemDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ProvenanceDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
import org.springframework.messaging.MessageHeaders;

import org.springframework.web.multipart.MultipartFile;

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
     *
     * @param request - Request DTO
     * @return - synced data response
     */
    public OfflineSyncResponseDTO fetchSyncedData(RequestDTO request) throws ExecutionException, InterruptedException;

    /**
     * Gets member assessment history for all members in the given villages.
     *
     * @param request request with villageIds, optional lastSyncTime, currentSyncTime
     * @return flat list of assessment history items tagged with householdMemberId
     */
    List<AssessmentHistoryItemDTO> getMemberAssessmentHistory(RequestDTO request);

    /**
     * Fetch household/member mapping details by household member reference IDs.
     *
     * @param referenceIds household member reference IDs
     * @return mapping response rows preserving request order
     */
    List<HouseholdMemberReferenceDataDTO> getHhDataByReferenceIds(List<String> referenceIds);

    /**
     * Upload the signature files to the S3 bucket.
     *
     * @param signatureFiles - Signature files
     * @param provenance - Provenance DTO
     */
    public void uploadSignatures(List<MultipartFile> signatureFiles, ProvenanceDTO provenance);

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
}
