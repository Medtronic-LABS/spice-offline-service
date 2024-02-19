package com.mdtlabs.coreplatform.offlineservice.offlineSync.service.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.SpiceServiceApiInterface;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.commonservice.common.ErrorConstants;
import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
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

    @Value("${cloud.aws.sqs.url.requestQueue}")
    private String requestQueueURL;

    @Value("${cloud.aws.sqs.url.responseQueue}")
    private String responseQueueURL;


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
        if (!request.getHouseHolds().isEmpty()) {
            request.getHouseHolds().forEach(houseHold -> {
                OfflineSync offlineSync = new OfflineSync();
                offlineSync.setType(houseHold.getType());
                offlineSync.setRequestData(objectMapper.convertValue(houseHold, new TypeReference<>() {}));
                offlineSync.setRequestId(request.getRequestId());
                offlineSync.setStatus(Constants.IN_PROGRESS);
                offlineSync.setToken(CommonUtil.getAuthToken());
                offlineSyncs.add(offlineSync);
            });
        }
        if (!request.getHouseHolds().isEmpty()) {
            request.getMembers().forEach(member -> {
                OfflineSync offlineSync = new OfflineSync();
                offlineSync.setType(member.getType());
                offlineSync.setRequestData(objectMapper.convertValue(member, new TypeReference<>() {}));
                offlineSync.setRequestId(request.getRequestId());
                offlineSync.setStatus(Constants.IN_PROGRESS);
                offlineSync.setToken(CommonUtil.getAuthToken());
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
        try {
            if (offlineSync.getType().equals(Constants.HOUSE_HOLDS_CREATE)) {
                Logger.logInfo("Push household create to fhir server");
                HouseholdDTO houseHold = spiceServiceApiInterface.createHouseHold(offlineSync.getToken(), "admin",
                        objectMapper.readValue(data, HouseholdDTO.class)).getBody();
                offlineSync.setFhirId(Objects.requireNonNull(houseHold).getId());
            } else if (offlineSync.getType().equals(Constants.MEMBERS_CREATE)) {
                Logger.logInfo("Push household member create to fhir server");
                HouseholdMemberDTO householdMemberDTO = spiceServiceApiInterface.createHouseHoldMember(offlineSync.getToken(), "admin",
                        objectMapper.readValue(data, HouseholdMemberDTO.class)).getBody();
                offlineSync.setFhirId(Objects.requireNonNull(householdMemberDTO).getId());
            }
            offlineSync.setStatus(Constants.SUCCESS);
            offlineSyncRepository.save(offlineSync);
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
     * {@inheritDoc}
     */
    public void generateResponse(OfflineSyncDTO request) {
        try {
            Logger.logInfo("Push message to response queue");
            String messageBody = objectMapper.writeValueAsString(request);
            Map<String, Object> messageAttributes = new HashMap<>();
            producerService.sendMessage(messageBody, Instant.now().toString(),
                    messageAttributes,
                    helperService.getHashString(messageBody),
                    responseQueueURL);
        } catch (JsonProcessingException e) {
            throw new SpiceValidation();
        }
    }

    /**
     * {@inheritDoc}
     */
    public void processResponseQueue(String data, MessageHeaders headers) {
        try {
            Logger.logInfo("Processing response queue");
            OfflineSyncDTO request = objectMapper.readValue(data, OfflineSyncDTO.class);
            List<HouseholdDTO> households = new ArrayList<>();
            List<HouseholdMemberDTO> members = new ArrayList<>();
            SqsResponseDTO sqsResponseDTO = new SqsResponseDTO();
            sqsResponseDTO.setHouseHolds(households);
            sqsResponseDTO.setHouseholdMembers(members);
            String jsonData = objectMapper.writeValueAsString(sqsResponseDTO);
            String filaName = request.getUuId() + Constants.FILE_EXTENSION_JSON;
            File jsonFile = new File(filaName);
            try (FileOutputStream fos = new FileOutputStream(jsonFile)) {
                fos.write(jsonData.getBytes());
            }
            helperService.uploadFileToS3(filaName, jsonFile);
        } catch (IOException e) {
            throw new SpiceValidation();
        }
    }

    /**
     * {@inheritDoc}
     */
    public List<OfflineSync> getOfflineSyncStatusList(OfflineSyncDTO request) {
        return offlineSyncRepository.findByRequestId(request.getRequestId());
    }
}
