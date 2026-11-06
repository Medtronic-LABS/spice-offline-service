package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.zip.GZIPOutputStream;

import jakarta.servlet.http.HttpServletResponse;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResyncDetailsDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.OfflineSyncLogDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HealthFacilityDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberReferenceDataDTO;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.SearchRequestDTO;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.AdminServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncStatusDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncSummaryDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ReferenceIdsRequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncResponsePayload;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
import com.mdtlabs.coreplatform.offlineservice.message.SuccessCode;
import com.mdtlabs.coreplatform.offlineservice.message.SuccessResponse;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;


/**
 * <p>
 * This class is a controller class to perform operation offline synchronization
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
@RestController
@RequestMapping(value = "/offline-sync")
public class OfflineSyncController {

    ObjectMapper objectMapper;

    private OfflineSyncService offlineSyncService;

    private AdminServiceApiInterface adminServiceApiInterface;

    public OfflineSyncController(ObjectMapper objectMapper, OfflineSyncService offlineSyncService, AdminServiceApiInterface adminServiceApiInterface){
        this.offlineSyncService = offlineSyncService;
        this.objectMapper = objectMapper;
        this.adminServiceApiInterface =adminServiceApiInterface;
    }

    /**
     * Handles HTTP POST requests to save an offline sync log.
     *
     * @param offlineSyncLogDTO The DTO containing offline sync log details.
     * @return {@code true} if the log was saved successfully, {@code false} otherwise.
     */
    @PostMapping("/save")
    public Boolean saveOfflineSyncLog(@RequestBody OfflineSyncLogDTO offlineSyncLogDTO) {
        return offlineSyncService.saveOfflineSyncLog(offlineSyncLogDTO);
    }

    /**
     * Push the request to the request queue.
     *
     * @param request - Offline sync DTO
     * @return - Success message
     */
    @PostMapping("/create")
    public SuccessResponse<Boolean> createOfflineSync(@RequestBody Map<String, Object> request) {
        if (!Constants.NON_COMMUNITY.equalsIgnoreCase((String) request.get(Constants.APP_TYPE))) {
            updateOrganization(request);
        }
        offlineSyncService.createOfflineSync(request);
        return new SuccessResponse<>(SuccessCode.OFFLINE_SYNC_REQUEST_SAVE, HttpStatus.CREATED);
    }

    /**
     * Generate the response based on uuid.
     *
     * @param request - Request DTO
     * @return - Success message
     */
    @PostMapping("/generate-response")
    public SuccessResponse<Boolean> createResponse(@RequestBody RequestDTO request) {
        offlineSyncService.generateResponse(request);
        return new SuccessResponse<>(SuccessCode.OFFLINE_SYNC_GENERATE_RESPONSE, HttpStatus.CREATED);
    }

    /**
     * Get all status of the offline sync data.
     *
     * @param request - Request DTO
     * @return - Success message
     */
    @PostMapping("/status")
    public SuccessResponse<OfflineSyncDTO> getOfflineSyncStatusList(@RequestBody RequestDTO request) {
        ResponseListDTO<OfflineSyncDTO> responseList = offlineSyncService.getOfflineSyncStatusList(request);
        return new SuccessResponse<>(SuccessCode.OFFLINE_SYNC_GET_STATUS, responseList.getData(),
                responseList.getTotalCount(), HttpStatus.OK);
    }

    /**
     * Stream JSON file from S3 bucket
     *
     * @param request - Request DTO
     * @return - InputStreamResource
     */
    @GetMapping("/get-json-file")
    public InputStreamResource getFile(HttpServletResponse response, @RequestBody RequestDTO request) {
        FileDTO file = offlineSyncService.getJsonFile(request);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setHeader(Constants.CONTENT_DISPOSITION_HEADER, StringUtil.concatString("attachment;filename=", file.getName()));
        response.setHeader(Constants.CONTENT_LENGTH_HEADER, Long.toString(file.getContentLength()));
        return new InputStreamResource(file.getInputStream());
    }

    /**
     * Fetch synced data for Household, Household Member, ...etc.
     *
     * @param response - HTTP Servlet response
     * @param request  - Request DTO
     * @return - Success message of synced data
     */
    @PostMapping("/fetch-synced-data")
    public void fetchSyncedData(HttpServletResponse response, @RequestBody RequestDTO request) throws IOException, ExecutionException, InterruptedException {
        rejectIfResyncFrozen();
        OfflineSyncResponseDTO data = offlineSyncService.fetchSyncedData(request);
        response.setHeader(Constants.CONTENT_ENCODING_HEADER, Constants.GZIP);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);

        try (GZIPOutputStream gzipOutputStream = new GZIPOutputStream(response.getOutputStream())) {
            objectMapper.writeValue(gzipOutputStream, data);
        }
    }

    /**
     * Gzip-writes a JSON response body, matching the framing used by {@link #fetchSyncedData}.
     * Used only by the domain-scoped fetch-synced-* endpoints below; {@link #fetchSyncedData}
     * keeps its own inline copy of this logic untouched.
     *
     * @param response - HTTP Servlet response
     * @param data     - payload to serialize
     */
    private void writeGzipJson(HttpServletResponse response, Object data) throws IOException {
        response.setHeader(Constants.CONTENT_ENCODING_HEADER, Constants.GZIP);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        try (GZIPOutputStream gzipOutputStream = new GZIPOutputStream(response.getOutputStream())) {
            objectMapper.writeValue(gzipOutputStream, data);
        }
    }

    /**
     * Writes a sync slice, streaming a pre-generated one through without re-encoding it.
     * <p>
     * Re-serializing and re-gzipping a payload that can reach tens of megabytes would give back a
     * meaningful share of the latency pre-generation exists to remove. The framing the client sees
     * is identical either way.
     *
     * @param response - HTTP Servlet response
     * @param payload  - either an assembled payload or already-gzipped bytes
     */
    private void writeSyncSlice(HttpServletResponse response, SyncResponsePayload payload) throws IOException {
        if (!payload.isAlreadyGzipped()) {
            writeGzipJson(response, payload.data());
            return;
        }
        response.setHeader(Constants.CONTENT_ENCODING_HEADER, Constants.GZIP);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        try (InputStream gzippedStream = payload.gzippedStream()) {
            gzippedStream.transferTo(response.getOutputStream());
        }
    }

    /**
     * Fetch synced household data only. See {@link OfflineSyncService#fetchSyncedHouseholds}.
     *
     * @param response - HTTP Servlet response
     * @param request  - Request DTO
     */
    @PostMapping("/households")
    public void fetchSyncedHouseholds(HttpServletResponse response, @RequestBody RequestDTO request) throws IOException {
        rejectIfResyncFrozen();
        writeSyncSlice(response, offlineSyncService.fetchSyncedHouseholds(request));
    }

    /**
     * Fetch synced household member data only. See {@link OfflineSyncService#fetchSyncedMembers}.
     *
     * @param response - HTTP Servlet response
     * @param request  - Request DTO
     */
    @PostMapping("/members")
    public void fetchSyncedMembers(HttpServletResponse response, @RequestBody RequestDTO request) throws IOException {
        rejectIfResyncFrozen();
        writeSyncSlice(response, offlineSyncService.fetchSyncedMembers(request));
    }

    /**
     * Fetch synced pregnancy info data only. See {@link OfflineSyncService#fetchSyncedPregnancyInfo}.
     *
     * @param response - HTTP Servlet response
     * @param request  - Request DTO
     */
    @PostMapping("/pregnancy-info")
    public void fetchSyncedPregnancyInfo(HttpServletResponse response, @RequestBody RequestDTO request) throws IOException {
        rejectIfResyncFrozen();
        writeSyncSlice(response, offlineSyncService.fetchSyncedPregnancyInfo(request));
    }

    /**
     * Fetch synced follow-up data (plus follow-up criteria) only. See
     * {@link OfflineSyncService#fetchSyncedFollowUps}.
     *
     * @param response - HTTP Servlet response
     * @param request  - Request DTO
     */
    @PostMapping("/follow-ups")
    public void fetchSyncedFollowUps(HttpServletResponse response, @RequestBody RequestDTO request) throws IOException {
        rejectIfResyncFrozen();
        writeSyncSlice(response, offlineSyncService.fetchSyncedFollowUps(request));
    }

    /**
     * Gets member assessment history scoped by villageIds, memberId, and/or optional practitionerId.
     * <p>
     * A village-scoped first sync is streamed from its pre-generated slice file when available (see
     * {@link OfflineSyncService#getMemberAssessmentHistory}); otherwise it is assembled live. Either
     * way the body is a gzipped JSON array, streamed verbatim on a cache hit to avoid re-encoding a
     * payload that can be large.
     *
     * @param response - HTTP Servlet response
     * @param request  - request with villageIds and/or memberId and/or practitionerId, optional
     *                 lastSyncTime, currentSyncTime
     */
    @PostMapping("/member-assessment-history")
    public void getMemberAssessmentHistory(HttpServletResponse response, @RequestBody RequestDTO request)
            throws IOException {
        rejectIfResyncFrozen();
        writeSyncSlice(response, offlineSyncService.getMemberAssessmentHistory(request));
    }

    /**
     * Get household and member IDs by household member reference IDs.
     *
     * @param request request containing household member reference IDs
     * @return household/member mapping data
     */
    @PostMapping("/get-hh-data-by-referenceIds")
    public List<HouseholdMemberReferenceDataDTO> getHhDataByReferenceIds(@RequestBody ReferenceIdsRequestDTO request) {
        return offlineSyncService.getHhDataByReferenceIds(request.getReferenceIds());
    }

    /**
     * Drops the pre-generated first-sync slices of the given users. Called by user-service when a
     * remote resync is triggered, or a frozen one released (UHIS-3301).
     *
     * @param usernames the users whose slices to drop
     * @return number of slice rows invalidated
     */
    @PostMapping("/pre-sync/invalidate")
    public Integer invalidatePreSyncFiles(@RequestBody(required = false) List<String> usernames) {
        return offlineSyncService.invalidatePreSyncFiles(usernames);
    }

    /**
     * fetch offline sync details of user
     *
     * @param requestDTO
     */
    @PostMapping("/user-log")
    public Map<String, Date> fetchUserOfflineSyncDetails(@RequestBody SearchRequestDTO requestDTO) {
        OfflineSyncLog offlineSyncLog = offlineSyncService.fetchUserOfflineSyncDetails(requestDTO.getUserId());
        Map<String, Date> response = new HashMap<>();
        response.put(Constants.LAST_SYNC_DATE, !Objects.isNull(offlineSyncLog) ? offlineSyncLog.getCreatedAt() : null);
        return response;
    }

    /**
     * Get the latest offline sync record (highest id) with id, status, and updatedAt.
     *
     * @return 200 with OfflineSyncStatusDTO, or 404 if no records exist
     */
    @GetMapping("/latest-status")
    public ResponseEntity<OfflineSyncStatusDTO> getLatestOfflineSyncStatus() {
        OfflineSyncStatusDTO result = offlineSyncService.getLatestOfflineSyncStatus();
        if (Objects.isNull(result)) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(result);
    }

    /**
     * Get the next offline sync record after the given id, ordered ascending.
     *
     * @param id the id to search after
     * @return 200 with OfflineSyncStatusDTO, or 404 if no next record exists
     */
    @GetMapping("/next-status/{id}")
    public ResponseEntity<OfflineSyncStatusDTO> getNextOfflineSyncStatus(@PathVariable Long id) {
        OfflineSyncStatusDTO result = offlineSyncService.getNextOfflineSyncStatus(id);
        if (Objects.isNull(result)) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(result);
    }

    /**
     * Get aggregated summary of offline sync records grouped by spice user, type,
     * assessment type, and status for Household, HouseholdMember, and Assessment types.
     * All query parameters are optional and narrow the result set when provided.
     *
     * @param startDate   include rows updated on or after this date (ISO format, nullable)
     * @param endDate     include rows updated on or before this date (ISO format, nullable)
     * @param spiceUserId filter to a specific spice user id (nullable)
     * @param status      filter to a specific status value (nullable)
     * @return list of OfflineSyncSummaryDTO
     */
    @GetMapping("/summary")
    public List<OfflineSyncSummaryDTO> getOfflineSyncSummary(
            @RequestParam(required = false) Date startDate,
            @RequestParam(required = false) Date endDate,
            @RequestParam(required = false) List<Integer> spiceUserIds,
            @RequestParam(required = false) String status) {
        return offlineSyncService.getOfflineSyncSummary(startDate, endDate, spiceUserIds, status);
    }

    /**
     * Get count of offline sync records filtered by status, type, assessment type, and spice user IDs.
     *
     * @param spiceUserIds   list of spice user IDs to filter by (optional)
     * @param type           type to filter by (optional)
     * @param assessmentType assessment type to filter by, only applies when type is 'Assessment' (optional)
     * @param status         status to filter by (optional)
     * @param deviceId       device ID to filter by (optional)
     * @return count of matching records
     */
    @GetMapping("/count")
    public Long getStatusCountFiltered(
            @RequestParam(required = false) List<Integer> spiceUserIds,
            @RequestParam(required = false) String type,
            @RequestParam(required = false) String assessmentType,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String deviceId) {
        return offlineSyncService.getStatusCountFiltered(status, type, assessmentType, spiceUserIds, deviceId);
    }

    /**
     * Upload organization data in provenance
     *
     * @param request - Request object
     */
    private void updateOrganization(Map<String, Object> request) {
        try {
            Map<Long, String> villageFacilityMap = new HashMap<>();
            List<Long> organizationIds = getUserOrganizationIds(request);
            List<HealthFacilityDTO> healthFacilities = adminServiceApiInterface.getFacilityByTenants(CommonUtil.getAuthToken(),
                    CommonUtil.getClient(), organizationIds);
            healthFacilities.forEach(healthFacility ->
                healthFacility.getLinkedVillages().forEach(village -> villageFacilityMap.put(village.getId(), healthFacility.getFhirId())));
            List<Map<String, Object>> households = (List<Map<String, Object>>) request.get(Constants.HOUSEHOLDS);
            updateOrganizationForHouseholds(households, villageFacilityMap);
            List<Map<String, Object>> householdMembers = (List<Map<String, Object>>) request.get(Constants.HOUSEHOLD_MEMBERS);
            updateOrganizationForHouseholdMembers(householdMembers, villageFacilityMap);
            List<Map<String, Object>> assessments = (List<Map<String, Object>>) request.get(Constants.ASSESSMENTS);
            updateOrganizationForAssessments(assessments, villageFacilityMap);
            List<Map<String, Object>> followUps = (List<Map<String, Object>>) request.get(Constants.FOLLOW_UPS);
            updateOrganizationForFollowups(followUps, villageFacilityMap);
        } catch (Exception e) {
            Logger.logError("Error occurred while updating organization");
            Logger.logError(e);
        }
    }
    /**
     * Upload organization data for household in provenance
     *
     * @param households         - households object
     * @param villageFacilityMap - villageFacilityMap
     */
    private void updateOrganizationForHouseholds(List<Map<String, Object>> households, Map<Long, String> villageFacilityMap) {
        if (Objects.nonNull(households)) {
            households.forEach(household -> {
                Map<String, Object> provenance = (Map<String, Object>) household.get(Constants.PROVENANCE);
                Long villageId = parseVillageId(household.get(Constants.VILLAGE_ID));
                logUnresolvedVillageId(Constants.HOUSEHOLD, household.get(Constants.REFERENCE_ID), villageId);
                String orgId = villageFacilityMap.get(villageId);
                if (Objects.nonNull(orgId)) {
                    provenance.put(Constants.ORGANIZATION_ID, orgId);
                }
                List<Map<String, Object>> householdMembers = (List<Map<String, Object>>) household.get(Constants.HOUSEHOLD_MEMBERS);
                updateOrganizationForHouseholdMembers(householdMembers, villageFacilityMap);
            });
        }
    }
    /**
     * Upload organization data for householdMember in provenance
     *
     * @param householdMembers   - householdMembers object
     * @param villageFacilityMap - villageFacilityMap
     */
    private void updateOrganizationForHouseholdMembers(List<Map<String, Object>> householdMembers, Map<Long, String> villageFacilityMap) {
        if (Objects.nonNull(householdMembers)) {
            householdMembers.forEach(householdMember -> {
                Map<String, Object> provenance = (Map<String, Object>) householdMember.get(Constants.PROVENANCE);
                Long villageId = parseVillageId(householdMember.get(Constants.VILLAGE_ID));
                logUnresolvedVillageId(Constants.HOUSEHOLD_MEMBER, householdMember.get(Constants.REFERENCE_ID), villageId);
                String orgId = villageFacilityMap.get(villageId);
                if (Objects.nonNull(orgId)) {
                    provenance.put(Constants.ORGANIZATION_ID, orgId);
                }
                List<Map<String, Object>> childMembers = (List<Map<String, Object>>) householdMember.get(Constants.CHILDREN);
                updateOrganizationForHouseholdMembers(childMembers, villageFacilityMap);
                List<Map<String, Object>> assessments = (List<Map<String, Object>>) householdMember.get(Constants.ASSESSMENTS);
                updateOrganizationForAssessments(assessments, villageFacilityMap);
            });
        }
    }
    /**
     * Upload organization data for assessment in provenance
     *
     * @param assessments        - assessments object
     * @param villageFacilityMap - villageFacilityMap
     */
    private void updateOrganizationForAssessments(List<Map<String, Object>> assessments, Map<Long, String> villageFacilityMap) {
        if (Objects.nonNull(assessments)) {
            assessments.forEach(assessment -> {
                Map<String, Object> provenance = (Map<String, Object>) ((Map<String, Object>) assessment.get(Constants.ENCOUNTER)).get(Constants.PROVENANCE);
                Long villageId = parseVillageId(assessment.get(Constants.VILLAGE_ID));
                logUnresolvedVillageId(Constants.ASSESSMENT, assessment.get(Constants.REFERENCE_ID), villageId);
                String orgId = villageFacilityMap.get(villageId);
                if (Objects.nonNull(orgId)) {
                    provenance.put(Constants.ORGANIZATION_ID, orgId);
                }
            });
        }
    }
    /**
     * Upload organization data for followUp in provenance
     *
     * @param followUps          - followUps object
     * @param villageFacilityMap - villageFacilityMap
     */
    private void updateOrganizationForFollowups(List<Map<String, Object>> followUps, Map<Long, String> villageFacilityMap) {
        if (Objects.nonNull(followUps)) {
            followUps.forEach(followUp -> {
                Map<String, Object> provenance = (Map<String, Object>) followUp.get(Constants.PROVENANCE);
                Long villageId = parseVillageId(followUp.get(Constants.VILLAGE_ID));
                logUnresolvedVillageId(Constants.FOLLOW_UP, followUp.get(Constants.REFERENCE_ID), villageId);
                String orgId = villageFacilityMap.get(villageId);
                if (Objects.nonNull(orgId)) {
                    provenance.put(Constants.ORGANIZATION_ID, orgId);
                }
            });
        }
    }
    /**
     * Logs a record so a missing/unparseable villageId can be traced back to the exact record later,
     * since the raw payload is not captured anywhere else once this method returns.
     *
     * @param recordType  - record type (Household/HouseholdMember/Assessment/FollowUp)
     * @param referenceId - the record's client referenceId, if present
     * @param villageId   - the already-parsed village id, null when parsing failed or the value was absent
     */
    private void logUnresolvedVillageId(String recordType, Object referenceId, Long villageId) {
        if (Objects.isNull(villageId)) {
            Logger.logWarn(StringUtil.concatString(recordType, " with referenceId=", String.valueOf(referenceId),
                    " has a missing/unparseable villageId; organization not stamped for this record"));
        }
    }
    /**
     * Parse village id object
     *
     * @param villageObject - village object
     * @return village Id, or {@code null} when the value is absent or cannot be parsed as a Long
     */
    private Long parseVillageId(Object villageObject) {
        if (Objects.isNull(villageObject)) {
            return null;
        }
        if (villageObject instanceof Long longValue) {
            return longValue;
        }
        try {
            return Long.parseLong(String.valueOf(villageObject));
        } catch (NumberFormatException _) {
            return null;
        }
    }


    /**
     * <p>
     *     This method used to get userId based on the request object.
     * </p>
     *
     * @param request   offline request.
     * @return userId.
     */
    private Long getUserId(Map<String, Object> request) {
        List<Map<String, Object>> households = (List<Map<String, Object>>) request.get(Constants.HOUSEHOLDS);
        if (Objects.nonNull(households) && !households.isEmpty()) {
            return getProvenanceUserId(households, Boolean.FALSE);
        }
        List<Map<String, Object>> householdMembers = (List<Map<String, Object>>) request.get(Constants.HOUSEHOLD_MEMBERS);
        if (Objects.nonNull(householdMembers) && !householdMembers.isEmpty()) {
            return getProvenanceUserId(householdMembers, Boolean.FALSE);
        }
        List<Map<String, Object>> assessments = (List<Map<String, Object>>) request.get(Constants.ASSESSMENTS);
        if (Objects.nonNull(assessments) && !assessments.isEmpty()) {
            return getProvenanceUserId(assessments, Boolean.TRUE);
        }
        List<Map<String, Object>> followUps = (List<Map<String, Object>>) request.get(Constants.FOLLOW_UPS);
        if (Objects.nonNull(followUps) && !followUps.isEmpty()) {
            return getProvenanceUserId(followUps, Boolean.FALSE);
        }
        return UserContextHolder.getUserDto().getId();
    }

    /**
     * <p>
     *    To retrieve used information from the provenance based on the request.
     * </p>
     *
     * @param dataList  the list of request.
     * @param isNested  boolean value.
     * @return user id.
     */
    private Long getProvenanceUserId(List<Map<String, Object>> dataList, boolean isNested) {
        Map<String, Object> data = dataList.getFirst();
        Map<String, Object> provenance = isNested ?
                (Map<String, Object>) ((Map<String, Object>) data.get(Constants.ENCOUNTER)).get(Constants.PROVENANCE)
                : (Map<String, Object>) data.get(Constants.PROVENANCE);
        Long spiceUserId = parseVillageId(provenance.get(Constants.SPICE_USER_ID));
        if (Objects.isNull(spiceUserId)) {
            Logger.logWarn("Unable to resolve spiceUserId from the first record's provenance in this offline-sync "
                    + "request; organization lookup for the whole request will be skipped");
        }
        return spiceUserId;
    }

    /**
     * <p>
     *     To get linked organizations ids based on the user Id. 
     * </p>
     *
     * @param request the request.
     * @return list of organizationsIds.
     */
    private List<Long> getUserOrganizationIds(Map<String, Object> request){
        Long userId =  getUserId(request);
        if(UserContextHolder.getUserDto().getId().equals(userId)){
            return Objects.isNull(UserContextHolder.getUserDto().getOrganizationIds()) ? new ArrayList<>() :
                    UserContextHolder.getUserDto().getOrganizationIds().stream().toList();
        } else {
            List<Long> ids = offlineSyncService.getOrganizationIdsBasedOnUserId(userId);
            return ids != null ? ids : new ArrayList<>();
        }
    }

    /**
     * Rejects a fetch while the caller's data is being corrected (UHIS-3301). Reads the frozen flag
     * from the request user context, i.e. the login-time USER_DATA claim, so no database call is made.
     * That snapshot is current because freezing and releasing both revoke the user's sessions.
     * Uploads (/create) and status polling (/status) are deliberately not blocked.
     */
    private void rejectIfResyncFrozen() {
        UserContextDTO user = UserContextHolder.getUserDto();
        ResyncDetailsDTO resyncDetails = Objects.nonNull(user) ? user.getResyncDetails() : null;
        if (Objects.nonNull(resyncDetails) && resyncDetails.isFrozen()) {
            Logger.logInfo(StringUtil.concatString("Offline sync fetch rejected: resync frozen for userId=",
                    String.valueOf(user.getId())));
            throw new ForbiddenException(Constants.RESYNC_FROZEN_ERROR_CODE);
        }
    }
}
