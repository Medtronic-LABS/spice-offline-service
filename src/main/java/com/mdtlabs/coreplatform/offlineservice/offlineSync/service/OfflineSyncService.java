package com.mdtlabs.coreplatform.offlineservice.offlineSync.service;

import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.S3FileDTO;
import org.springframework.messaging.MessageHeaders;

import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncRequestDTO;

public interface OfflineSyncService {

    /**
     * Push the request to the request queue.
     *
     * @param request - Offline sync DTO
     */
    public void createOfflineSync(OfflineSyncRequestDTO request);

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
     * @return S3File DTO
     */
    public S3FileDTO getJsonFile(RequestDTO request);
}
