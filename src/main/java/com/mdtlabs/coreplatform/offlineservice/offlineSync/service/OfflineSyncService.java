package com.mdtlabs.coreplatform.offlineservice.offlineSync.service;

import org.springframework.messaging.MessageHeaders;

import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;

import java.util.List;

public interface OfflineSyncService {

    /**
     * Push the request to the request queue.
     *
     * @param request - Offline sync DTO
     */
    public void createOfflineSync(OfflineSyncDTO request);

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
     * @param request - Offline sync DTO
     */
    public void generateResponse(OfflineSyncDTO request);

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
     * @param request - Offline sync DTO
     * @return List of offline sync
     */
    public List<OfflineSync> getOfflineSyncStatusList(OfflineSyncDTO request);
}
