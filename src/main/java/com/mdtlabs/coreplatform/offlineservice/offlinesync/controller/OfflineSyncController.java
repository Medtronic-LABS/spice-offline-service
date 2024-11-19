package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.zip.GZIPOutputStream;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.BaseEntity;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.AdminServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HealthFacilityDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ProvenanceDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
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

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    private OfflineSyncService offlineSyncService;

    @Autowired
    private AdminServiceApiInterface adminServiceApiInterface;

    /**
     * Push the request to the request queue.
     *
     * @param request - Offline sync DTO
     * @return - Success message
     */
    @PostMapping("/create")
    public SuccessResponse<Boolean> createOfflineSync(@RequestBody Map<String, Object> request) {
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
        OfflineSyncResponseDTO data = offlineSyncService.fetchSyncedData(request);
        response.setHeader(Constants.CONTENT_ENCODING_HEADER, Constants.GZIP);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);

        try (GZIPOutputStream gzipOutputStream = new GZIPOutputStream(response.getOutputStream())) {
            objectMapper.writeValue(gzipOutputStream, data);
        }
    }

    /**
     * Upload the signature files to the S3 bucket.
     *
     * @param provenanceRequest - Provenance
     * @param signatureFiles    - Signature files
     */
    @PostMapping("/upload-signatures")
    public SuccessResponse<Boolean> uploadSignatures(@RequestParam(Constants.PROVENANCE) String provenanceRequest,
                                                     @RequestParam(Constants.SIGNATURE_FILE) List<MultipartFile> signatureFiles) throws JsonProcessingException {
        ObjectMapper mapper = new ObjectMapper();
        ProvenanceDTO provenance = mapper.readValue(provenanceRequest, ProvenanceDTO.class);
        offlineSyncService.uploadSignatures(signatureFiles, provenance);
        return new SuccessResponse<>(SuccessCode.OFFLINE_SYNC_SIGNATURE_UPLOAD, HttpStatus.OK);
    }
}
