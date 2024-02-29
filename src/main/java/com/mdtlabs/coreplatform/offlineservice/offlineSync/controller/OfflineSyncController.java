package com.mdtlabs.coreplatform.offlineservice.offlineSync.controller;

import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.S3FileDTO;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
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
     * @param request - Request DTO
     * @return - Success message
     */
    @PostMapping("/generate-response")
    public SuccessResponse<OfflineSyncDTO> createResponse(@RequestBody RequestDTO request) {
        offlineSyncService.generateResponse(request);
        return new SuccessResponse<>(SuccessCode.OFFLINE_SYNC_GENERATE_RESPONSE, HttpStatus.CREATED);
    }

    /**
     * Get all status of the offline sync data.
     *
     * @param request - Request DTO
     * @return - Success message
     */
    @PostMapping("/offline-sync-status-list")
    public SuccessResponse<OfflineSyncDTO> getOfflineSyncStatusList(@RequestBody RequestDTO request) {
        return new SuccessResponse<>(SuccessCode.OFFLINE_SYNC_GET_STATUS,offlineSyncService.getOfflineSyncStatusList(request),
                HttpStatus.OK);
    }

    /**
     * Stream JSON file from S3 bucket
     *
     * @param request - Request DTO
     * @return - InputStreamResource
     */
    @GetMapping("/get-json-file")
    public InputStreamResource getFile(HttpServletResponse response, @RequestBody RequestDTO request) {
        S3FileDTO s3File = offlineSyncService.getJsonFile(request);
        String filaName = request.getUuid() + Constants.FILE_EXTENSION_JSON;
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setHeader(Constants.CONTENT_DISPOSITION_HEADER, StringUtil.concatString("attachment;filename=", filaName));
        response.setHeader(Constants.CONTENT_LENGTH_HEADER, Long.toString(s3File.getContentLength()));
        return new InputStreamResource(s3File.getInputStream());
    }
}
