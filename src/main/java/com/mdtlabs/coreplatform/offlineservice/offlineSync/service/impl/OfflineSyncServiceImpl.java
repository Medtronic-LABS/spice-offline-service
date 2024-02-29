 package com.mdtlabs.coreplatform.offlineservice.offlineSync.service.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotAcceptableException;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotFoundException;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.S3FileDTO;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import com.mdtlabs.coreplatform.commonservice.apiinterface.AuthServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.commonservice.common.ErrorConstants;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SqsResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.helper.HelperService;
import com.mdtlabs.coreplatform.offlineservice.offlineSync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlineSync.service.OfflineSyncService;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.SpiceServiceApiInterface;

@Service
public class OfflineSyncServiceImpl implements OfflineSyncService {

    @Autowired
    ProducerService producerService;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    HelperService helperService;

    @Autowired
    OfflineSyncRepository offlineSyncRepository;

    @Autowired
    private SpiceServiceApiInterface spiceServiceApiInterface;

    @Autowired
    private AuthServiceApiInterface authServiceApiInterface;

    @Autowired
    private RedisTemplate<String, String> redisTemplate;

    @Value("${cloud.aws.sqs.url.requestQueue}")
    private String requestQueueURL;

    @Value("${cloud.aws.sqs.url.responseQueue}")
    private String responseQueueURL;

    @Value("${app.jobUserPassword}")
    private String ENCRYPTED_PASSWORD;


    /**
     * {@inheritDoc}
     */
    public void createOfflineSync(OfflineSyncDTO request) {
        Logger.logInfo("Constructing message queue");
        List<OfflineSync> createdOfflineSync = constructOfflineSync(request);
        List<Message<String>> messageEntries = constructMessageEntries(createdOfflineSync);
        if (Constants.TEN < messageEntries.size()) {
            processBatchRequest(messageEntries);
        } else {
            Logger.logInfo("Sending Bulk message");
            producerService.sendBulkMessage(messageEntries, requestQueueURL);
        }
    }

    /**
     * Construct request and save offline sync request.
     *
     * @param request - Offline sync DTO
     * @return - List of Offline Sync
     */
    private List<OfflineSync> constructOfflineSync(OfflineSyncDTO request) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        if (!Objects.isNull(request.getHouseHolds())) {
            request.getHouseHolds().forEach(houseHold -> {
                OfflineSync offlineSync = new OfflineSync();
                offlineSync.setType(houseHold.getType());
                offlineSync.setRequestData(objectMapper.convertValue(houseHold, new TypeReference<>() {}));
                offlineSync.setRequestId(request.getRequestId());
                offlineSync.setStatus(Constants.IN_PROGRESS);
                offlineSyncs.add(offlineSync);
            });
        }
        if (!Objects.isNull(request.getMembers())) {
            request.getMembers().forEach(member -> {
                OfflineSync offlineSync = new OfflineSync();
                offlineSync.setType(member.getType());
                offlineSync.setRequestData(objectMapper.convertValue(member, new TypeReference<>() {}));
                offlineSync.setRequestId(request.getRequestId());
                offlineSync.setStatus(Constants.IN_PROGRESS);
                offlineSyncs.add(offlineSync);
            });
        }
        return offlineSyncRepository.saveAll(offlineSyncs);
    }

    /**
     * Construct message entries.
     *
     * @param offlineSyncs - List of offline sync
     * @return - List of message entries
     */
    private List<Message<String>> constructMessageEntries(List<OfflineSync> offlineSyncs) {
        List<Message<String>> messageEntries = new ArrayList<>();
        String groupId = Instant.now().toString();
        if (!offlineSyncs.isEmpty()) {
            offlineSyncs.forEach(offlineSync -> {
                try {
                    String messageBody = objectMapper.writeValueAsString(offlineSync.getRequestData());
                    Map<String, Object> headerParams = new HashMap<>();
                    headerParams.put(Constants.FIELD_TRACE_ID, offlineSync.getId());
                    headerParams.put(Constants.FIELD_MESSAGE_GROUP_ID, groupId);
                    headerParams.put(Constants.FIELD_MESSAGE_DEDUPLICATION_ID, helperService.getHashString(messageBody));
                    MessageHeaders messageHeaders = new MessageHeaders(headerParams);
                    Message<String> message = MessageBuilder
                            .withPayload(messageBody)
                            .copyHeaders(messageHeaders)
                            .build();
                    messageEntries.add(message);
                } catch (IOException e) {
                    Logger.logError(ErrorConstants.INVALID_OFFLINE_SYNC_MESSAGE + e);
                }
            });
        }
        return messageEntries;
    }

    /**
     * Process batch request for push the data to queue.
     *
     * @param messageEntries - List of message entries
     */
    private void processBatchRequest(List<Message<String>> messageEntries) {
        Logger.logInfo("Sending Batch message to request queue.");
        int batchSize = Constants.TEN;
        for (int i = Constants.ZERO; i < messageEntries.size(); i += batchSize) {
            int end = Math.min(i + batchSize, messageEntries.size());
            producerService.sendBulkMessage(messageEntries.subList(i, end), requestQueueURL);
        }
    }

    /**
     * Construct and send the message to retry queue.
     *
     * @param data          - Content of the message
     * @param headers       - Queue headers
     * @param retryAttempts - Number of attempts
     */
    private void constructAndSendRetryQueue(String data, MessageHeaders headers, int retryAttempts) {
        Logger.logInfo("Push message to retry queue");
        Map<String, Object> messageAttributes = new HashMap<>();
        messageAttributes.put(Constants.FIELD_TRACE_ID, String.valueOf(headers.get(Constants.FIELD_TRACE_ID)));
        producerService.sendMessage(data, Instant.now().toString(),
                messageAttributes,
                helperService.getHashString(data + retryAttempts),
                requestQueueURL
        );
    }

    /**
     * {@inheritDoc}
     */
    public void processRequestQueue(String data, MessageHeaders headers) {
        Logger.logInfo("Processing request queue");
        Long traceId = Long.valueOf(Objects.requireNonNull(headers.get(Constants.FIELD_TRACE_ID)).toString());
        OfflineSync offlineSync = offlineSyncRepository.findByIdAndIsDeletedFalse(traceId);
        String authToken = redisTemplate.opsForValue().get(com.mdtlabs.coreplatform.commonservice.common.Constants.JOB_USER);
        try {
            if (null != authToken && isTokenExpired(authToken)) {
                String bearerToken = Constants.BEARER + authToken;
                createHouseholdDataAndMembers(data, offlineSync, bearerToken);
            } else {
                List<String> authorizationHeaders = getJobUserHeaders(com.mdtlabs.coreplatform.commonservice.common.Constants.JOB_USER, ENCRYPTED_PASSWORD);
                if (null != authorizationHeaders && !authorizationHeaders.isEmpty()) {
                    String bearerToken = authorizationHeaders.getFirst();
                    createHouseholdDataAndMembers(data, offlineSync, bearerToken);
                }
            }
        } catch (Exception e) {
            Logger.logError("Error while processing request queue", e);
            if (Constants.THREE <= offlineSync.getRetryAttempts()) {
                offlineSync.setStatus(Constants.OFFLINE_STATUS_FAILED);
            } else {
                int retryAttempts = offlineSync.getRetryAttempts() + Constants.ONE;
                constructAndSendRetryQueue(data, headers, retryAttempts);
                offlineSync.setRetryAttempts(retryAttempts);
            }
            offlineSync.setErrorMessage(e.getMessage());
            offlineSyncRepository.save(offlineSync);
        }
    }

    /**
     * Constructing session api call from feignClient.
     *
     * @param username - Name of the user
     * @param password - password of the user
     * @return - List of headers from header-Authorization
     */
    public List<String> getJobUserHeaders(String username,String password) {
        MultiValueMap<String, String> formData = new LinkedMultiValueMap<>();
        formData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.USERNAME, username);
        formData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.PASSWORD, password);
        return authServiceApiInterface.login(formData,Constants.CLIENT)
                .getHeaders()
                .get(HttpHeaders.AUTHORIZATION);
    }

    /**
     * Constructing houseHoldData and houseHoldMembers
     *
     * @param data - Data for Household and for its members
     * @param offlineSync -Offline sync
     * @param bearerToken - Bearer token
     */
    private void createHouseholdDataAndMembers(String data, OfflineSync offlineSync, String bearerToken) throws JsonProcessingException {
        if (offlineSync.getType().equals(Constants.HOUSE_HOLDS_CREATE)) {
            Logger.logInfo("Push household create to fhir server");
            HouseholdDTO householdDTO = spiceServiceApiInterface.createHouseHold(bearerToken, "admin",
                    objectMapper.readValue(data, HouseholdDTO.class)).getBody();
            offlineSync.setFhirId(householdDTO.getId());
        } else if (offlineSync.getType().equals(Constants.MEMBERS_CREATE)) {
            Logger.logInfo("Push household member create to fhir server");
            HouseholdMemberDTO householdMemberDTO = spiceServiceApiInterface.createHouseHoldMember(bearerToken, "admin",
                    objectMapper.readValue(data, HouseholdMemberDTO.class)).getBody();
            offlineSync.setFhirId(householdMemberDTO.getId());
        }
        offlineSync.setStatus(Constants.SUCCESS);
        offlineSyncRepository.save(offlineSync);
    }

    /**
     * Checking whether token is expired or not
     *
     * @param token - String Token
     * @return - boolean value
     */
    private boolean isTokenExpired(String token) {
        Long isExpired = redisTemplate.getExpire(token, TimeUnit.SECONDS);
        return isExpired != null && isExpired <= 0;
    }

    /**
     * {@inheritDoc}
     */
    public void generateResponse(RequestDTO request) {
        try {
            if (Objects.isNull(request.getUuid())) {
                throw new DataNotAcceptableException(1002);
            }
            Logger.logInfo("Push message to response queue");
            String messageBody = objectMapper.writeValueAsString(request);
            Map<String, Object> messageAttributes = new HashMap<>();
            producerService.sendMessage(messageBody, Instant.now().toString(),
                    messageAttributes,
                    helperService.getHashString(messageBody),
                    responseQueueURL);
        } catch (JsonProcessingException e) {
            Logger.logInfo(e.getMessage());
        }
    }

    /**
     * {@inheritDoc}
     */
    public void processResponseQueue(String data, MessageHeaders headers) {
        try {
            RequestDTO request = objectMapper.readValue(data, RequestDTO.class);
            List<HouseholdDTO> households = new ArrayList<>();
            List<HouseholdMemberDTO> members = new ArrayList<>();
            SqsResponseDTO sqsResponseDTO = new SqsResponseDTO();
            sqsResponseDTO.setHouseHolds(households);
            sqsResponseDTO.setHouseholdMembers(members);
            String jsonData = objectMapper.writeValueAsString(sqsResponseDTO);
            String filaName = StringUtil.concatString(request.getUuid(), Constants.FILE_EXTENSION_JSON);
            File jsonFile = new File(filaName);
            try (FileOutputStream fos = new FileOutputStream(jsonFile)) {
                fos.write(jsonData.getBytes());
            }
            helperService.uploadFileToS3(filaName, jsonFile);
        } catch (IOException e) {
            Logger.logInfo(e.getMessage());
        }
    }

    /**
     * {@inheritDoc}
     */
    public List<OfflineSync> getOfflineSyncStatusList(RequestDTO request) {
        if (Objects.isNull(request.getRequestId())) {
            throw new DataNotAcceptableException(1003);
        }
        return offlineSyncRepository.findByRequestId(request.getRequestId());
    }

    /**
     * {@inheritDoc}
     */
    public S3FileDTO getJsonFile(RequestDTO request) {
        if (Objects.isNull(request.getUuid())) {
            throw new DataNotAcceptableException(1002);
        }
        String filaName = request.getUuid() + Constants.FILE_EXTENSION_JSON;
        boolean isFileExists = helperService.isFileExistInS3(filaName);
        if (!isFileExists) {
            throw new DataNotFoundException(1001);
        }
        return helperService.getFileFromS3(filaName);
    }
}
