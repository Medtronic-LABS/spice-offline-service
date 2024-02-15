package com.mdtlabs.coreplatform.offlineservice.offlineSync.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.message.SuccessCode;
import com.mdtlabs.coreplatform.offlineservice.message.SuccessResponse;
import com.mdtlabs.coreplatform.offlineservice.offlineSync.service.OfflineSyncService;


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

    @Autowired
    private OfflineSyncService offlineSyncService;

    /**
     * Push the request to the request queue.
     *
     * @param request - Offline sync DTO
     * @return - Success message
     */
    @PostMapping("/create")
    public SuccessResponse<OfflineSyncDTO> createOfflineSync(@RequestBody OfflineSyncDTO request) {
        offlineSyncService.createOfflineSync(request);
        return new SuccessResponse<>(SuccessCode.OFFLINE_SYNC_REQUEST_SAVE, HttpStatus.CREATED);
    }

    /**
     * Generate the response based on uuid.
     *
     * @param request - Offline sync DTO
     * @return - Success message
     */
    @PostMapping("/generate-response")
    public SuccessResponse<OfflineSyncDTO> createResponse(@RequestBody OfflineSyncDTO request) {
        offlineSyncService.generateResponse(request);
        return new SuccessResponse<>(SuccessCode.OFFLINE_SYNC_GENERATE_RESPONSE, HttpStatus.CREATED);
    }

    /**
     * Get all status of the offline sync data.
     *
     * @param request - Offline sync DTO
     * @return - Success message
     */
    @PostMapping("/offline-sync-status-list")
    public SuccessResponse<OfflineSyncDTO> getOfflineSyncStatusList(@RequestBody OfflineSyncDTO request) {
        offlineSyncService.getOfflineSyncStatusList(request);
        return new SuccessResponse<>(SuccessCode.OFFLINE_SYNC_GET_STATUS,offlineSyncService.getOfflineSyncStatusList(request),
                HttpStatus.OK);
    }
}