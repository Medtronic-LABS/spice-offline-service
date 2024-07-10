package com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotAcceptableException;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotFoundException;
import com.mdtlabs.coreplatform.commonservice.common.exception.ServicesException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.CqlApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AncResultDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpCriteria;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberSequenceDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdSequenceDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import feign.FeignException;
import jakarta.annotation.PreDestroy;
import org.modelmapper.ModelMapper;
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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import com.mdtlabs.coreplatform.commonservice.apiinterface.AuthServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.commonservice.common.ErrorConstants;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncRequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SqsResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.helper.HelperService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.SpiceServiceApiInterface;

@Service
public class OfflineSyncServiceImpl implements OfflineSyncService {

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(Constants.ONE);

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
    private CqlApiInterface cqlApiInterface;

    @Autowired
    private AuthServiceApiInterface authServiceApiInterface;

    @Autowired
    private RedisTemplate<String, String> redisTemplate;

    @Value("${cloud.aws.sqs.url.requestQueue}")
    private String requestQueueURL;

    @Value("${cloud.aws.sqs.url.responseQueue}")
    private String responseQueueURL;

    @Value("${app.jobUserPassword}")
    private String encryptedPassword;

    @Value("${app.jobUserName}")
    private String username;

    @Value("${app.smart-anc}")
    private Boolean isSmartAnc;

    /**
     * {@inheritDoc}
     */
    public void createOfflineSync(OfflineSyncRequestDTO request) {
        if (Objects.isNull(request.getRequestId())) {
            throw new DataNotAcceptableException(1003);
        }
        Logger.logInfo("Constructing message queue");
        List<OfflineSync> offlineSyncs = constructOfflineSync(request);
        if (!offlineSyncs.isEmpty()) {
            processMessageEntries(constructMessageEntries(offlineSyncs));
        }
        processAssessmentEntries(request.getAssessments(), request.getRequestId(), request.getAppVersionName(), null);
    }

    /**
     * Construct request and save offline sync request.
     *
     * @param request - Offline sync DTO
     * @return - List of Offline Sync
     */
    private List<OfflineSync> constructOfflineSync(OfflineSyncRequestDTO request) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        if (Objects.nonNull(request.getHouseholds())) {
            offlineSyncs.addAll(constructOfflineHouseholdData(request.getHouseholds(), request.getRequestId(), request.getAppVersionName()));
        }
        if (Objects.nonNull(request.getHouseholdMembers())) {
            offlineSyncs.addAll(constructOfflineHouseholdMemberData(request.getHouseholdMembers(), request.getRequestId(), request.getAppVersionName()));
        }
        if (Objects.nonNull(request.getFollowUps())) {
            offlineSyncs.addAll(constructOfflineFollowUpData(request.getFollowUps(), request.getRequestId(), request.getAppVersionName()));
        }
        return offlineSyncRepository.saveAll(offlineSyncs);
    }

    /**
     * Construct household and household member request.
     *
     * @param households - List of Household DTO
     * @param requestId  - Request ID
     * @param appVersion - App version
     * @return - offline Sync
     */
    private List<OfflineSync> constructOfflineHouseholdData(List<HouseholdDTO> households, String requestId, String appVersion) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        households.forEach(household -> {
            OfflineSync offlineSync = new OfflineSync();
            List<Long> childTrackId = new ArrayList<>();
            offlineSync.setType(Constants.HOUSEHOLD);
            offlineSync.setRequestData(objectMapper.convertValue(household, new TypeReference<>() {
            }));
            offlineSync.setRequestTime(household.getProvenance().getModifiedDate());
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setReferenceId(household.getReferenceId());
            offlineSync.setStatus(Constants.IN_PROGRESS);
            List<HouseholdMemberDTO> householdMembers = household.getHouseholdMembers();
            if (!Objects.isNull(householdMembers)) {
                householdMembers.forEach(householdMember -> {
                    OfflineSync memberOfflineSync = new OfflineSync();
                    memberOfflineSync.setType(Constants.HOUSEHOLD_MEMBER);
                    memberOfflineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
                    }));
                    memberOfflineSync.setRequestTime(householdMember.getProvenance().getModifiedDate());
                    memberOfflineSync.setRequestId(requestId);
                    memberOfflineSync.setAppVersion(appVersion);
                    memberOfflineSync.setReferenceId(householdMember.getReferenceId());
                    memberOfflineSync.setStatus(Constants.IN_PROGRESS);
                    memberOfflineSync = offlineSyncRepository.save(memberOfflineSync);
                    childTrackId.add(memberOfflineSync.getId());
                });
            }
            offlineSync.setChildTrackId(childTrackId);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct household member request.
     *
     * @param householdMembers - List of Household member DTO
     * @param requestId        - Request ID
     * @param appVersion       - App version
     * @return - offline Sync
     */
    private List<OfflineSync> constructOfflineHouseholdMemberData(List<HouseholdMemberDTO> householdMembers, String requestId, String appVersion) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        householdMembers.forEach(householdMember -> {
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.HOUSEHOLD_MEMBER);
            offlineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
            }));
            offlineSync.setRequestTime(householdMember.getProvenance().getModifiedDate());
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setReferenceId(householdMember.getReferenceId());
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct follow up request.
     *
     * @param followUps  - List of FollowUpDTO
     * @param requestId  - Request ID
     * @param appVersion - App version
     * @return - offline Sync
     */
    private List<OfflineSync> constructOfflineFollowUpData(List<FollowUpDTO> followUps, String requestId, String appVersion) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        followUps.forEach(followUp -> {
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.FOLLOW_UP);
            offlineSync.setRequestData(objectMapper.convertValue(followUp, new TypeReference<>() {
            }));
            offlineSync.setRequestTime(followUp.getProvenance().getModifiedDate());
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Process assessment entries to push the data to queue.
     *
     * @param assessmentDTOS - List of AssessmentDTO objects to be processed
     * @param requestId      - The request ID associated with these assessments
     * @param appVersion     - App version
     */
    private void processAssessmentEntries(List<AssessmentDTO> assessmentDTOS, String requestId, String appVersion, Long userId) {
        if (Objects.nonNull(assessmentDTOS)) {
            assessmentDTOS.forEach(assessment -> {
                if (assessment.getEncounter().isReferred()) {
                    String bearerToken = getAccessToken();
                    RequestDTO patientRequest = new RequestDTO();
                    patientRequest.setPatientId(assessment.getEncounter().getPatientId());
                    patientRequest.setProvenance(assessment.getEncounter().getProvenance());
                    assessment.getEncounter().setPatientReference(spiceServiceApiInterface.createPatientByPatientId(bearerToken,
                            Constants.CLIENT, patientRequest).getBody());
                }
                OfflineSync offlineSync = new OfflineSync();
                offlineSync.setType(Constants.ASSESSMENT);
                offlineSync.setRequestData(objectMapper.convertValue(assessment, new TypeReference<>() {
                }));
                offlineSync.setRequestTime(assessment.getEncounter().getProvenance().getModifiedDate());
                offlineSync.setRequestId(requestId);
                offlineSync.setAppVersion(appVersion);
                offlineSync.setReferenceId(assessment.getReferenceId());
                offlineSync.setStatus(Constants.IN_PROGRESS);
                if (Objects.nonNull(userId)) {
                    offlineSync.setCreatedBy(userId);
                    offlineSync.setUpdatedBy(userId);
                }
                processMessageEntries(constructMessageEntries(List.of(offlineSyncRepository.save(offlineSync))));
            });
        }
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
        offlineSyncs.forEach(offlineSync -> {
            try {
                String messageBody = objectMapper.writeValueAsString(offlineSync.getRequestData());
                Map<String, Object> headerParams = new HashMap<>();
                headerParams.put(Constants.FIELD_CHILD_TRACE_ID, !offlineSync.getChildTrackId().isEmpty() ?
                        String.join(Constants.COMMA, offlineSync.getChildTrackId().stream().map(id -> id.toString()).toList())
                        : String.valueOf(Constants.ZERO));
                headerParams.put(Constants.FIELD_TRACE_ID, offlineSync.getId());
                headerParams.put(Constants.FIELD_MESSAGE_GROUP_ID, groupId);
                headerParams.put(Constants.FIELD_MESSAGE_DEDUPLICATION_ID, helperService.getHashString(messageBody));
                MessageHeaders messageHeaders = new MessageHeaders(headerParams);
                Message<String> message = MessageBuilder
                        .withPayload(messageBody)
                        .copyHeaders(messageHeaders)
                        .build();
                messageEntries.add(message);
            } catch (JsonProcessingException e) {
                Logger.logError(ErrorConstants.INVALID_OFFLINE_SYNC_MESSAGE + e);
                throw new ServicesException(1004);
            }
        });
        return messageEntries;
    }

    /**
     * Process message entries to push the data to queue.
     *
     * @param messageEntries - List of message entries
     */
    private void processMessageEntries(List<Message<String>> messageEntries) {
        if (Constants.TEN < messageEntries.size()) {
            processBatchRequest(messageEntries);
        } else {
            Logger.logInfo("Sending Bulk message");
            producerService.sendBulkMessage(messageEntries, requestQueueURL);
        }
    }

    /**
     * Process batch request for push the data to queue.
     *
     * @param messageEntries - List of message entries
     */
    private void processBatchRequest(List<Message<String>> messageEntries) {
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
        messageAttributes.put(Constants.FIELD_CHILD_TRACE_ID, String.valueOf(headers.get(Constants.FIELD_CHILD_TRACE_ID)));
        producerService.sendMessage(data, Instant.now().toString(),
                messageAttributes,
                helperService.getHashString(data + retryAttempts),
                requestQueueURL
        );
    }

    /**
     * Get Access token from Spice
     *
     * @return - Bearer Token
     */
    public String getAccessToken() {
        String bearerToken;
        String authToken = redisTemplate.opsForValue().get(username);
        if (null != authToken) {
            bearerToken = authToken;
        } else {
            List<String> authorizationHeaders = getJobUserHeaders(username, encryptedPassword);
            bearerToken = authorizationHeaders.getFirst();
            redisTemplate.opsForValue().set(username, bearerToken);
            redisTemplate.expire(username,
                    com.mdtlabs.coreplatform.commonservice.common.Constants.AUTH_TOKEN_EXPIRY_MINUTES - Constants.TEN, TimeUnit.MINUTES);
        }
        return bearerToken;
    }

    /**
     * {@inheritDoc}
     */
    public void processRequestQueue(String data, MessageHeaders headers) {
        Long traceId = Long.valueOf(headers.get(Constants.FIELD_TRACE_ID).toString());
        OfflineSync offlineSync = offlineSyncRepository.findByIdAndIsDeletedFalse(traceId);
        Logger.logInfo(StringUtil.concatString("Processing request queue - ", String.valueOf(traceId),
                " (", String.valueOf(offlineSync.getRetryAttempts()), ")"));
        try {
            processRequestData(data, offlineSync);
        } catch (Exception e) {
            String errorMessage = e instanceof FeignException.FeignClientException ?
                    ((FeignException.FeignClientException) e).contentUTF8() : e.getMessage();
            Logger.logError("Error while processing request queue", errorMessage);
            offlineSync.setErrorMessage(errorMessage);
            if (Constants.THREE <= offlineSync.getRetryAttempts()) {
                offlineSync.setStatus(Constants.OFFLINE_STATUS_FAILED);
                updateOfflineChildRecords(offlineSync, String.valueOf(headers.get(Constants.FIELD_CHILD_TRACE_ID)));
                offlineSyncRepository.save(offlineSync);
            } else {
                int retryAttempts = offlineSync.getRetryAttempts() + Constants.ONE;
                offlineSync.setRetryAttempts(retryAttempts);
                updateOfflineChildRecords(offlineSync, String.valueOf(headers.get(Constants.FIELD_CHILD_TRACE_ID)));
                offlineSyncRepository.save(offlineSync);
                scheduler.schedule(() -> constructAndSendRetryQueue(data, headers, retryAttempts),
                        Constants.TEN, TimeUnit.SECONDS);
            }
        }
    }

    /**
     * Construct and send the message to retry queue.
     *
     * @param offlineSync  - offlineSync entity
     * @param childTraceId - Child Trace ID
     */
    private void updateOfflineChildRecords(OfflineSync offlineSync, String childTraceId) {
        List<Long> childTraceIds = Arrays.stream(childTraceId.split(Constants.COMMA))
                .map(id -> Long.valueOf(id)).filter(id -> id != Constants.ZERO).toList();
        if (!childTraceIds.isEmpty()) {
            List<OfflineSync> offlineSyncList = offlineSyncRepository.findByIds(childTraceIds);
            offlineSyncList.stream().forEach(offlineSyncData -> {
                offlineSyncData.setStatus(offlineSync.getStatus());
                offlineSyncData.setRetryAttempts(offlineSync.getRetryAttempts());
                offlineSyncData.setErrorMessage(offlineSync.getErrorMessage());
            });
            offlineSyncRepository.saveAll(offlineSyncList);
        }
    }

    /**
     * Constructing session api call from feignClient.
     *
     * @param username - Name of the user
     * @param password - password of the user
     * @return - List of headers from header-Authorization
     */
    public List<String> getJobUserHeaders(String username, String password) {
        MultiValueMap<String, String> formData = new LinkedMultiValueMap<>();
        formData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.USERNAME, username);
        formData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.PASSWORD, password);
        return authServiceApiInterface.login(formData, Constants.CLIENT)
                .getHeaders()
                .get(HttpHeaders.AUTHORIZATION);
    }

    /**
     * Constructing householdData and householdMembers
     *
     * @param data        - Data for Household and for its members
     * @param offlineSync - Offline sync
     */
    private void processRequestData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        switch (offlineSync.getType()) {
            case Constants.HOUSEHOLD:
                processHouseholdData(data, offlineSync);
                break;
            case Constants.HOUSEHOLD_MEMBER:
                processHouseholdMemberData(data, offlineSync);
                break;
            case Constants.ASSESSMENT:
                processAssessmentData(data, offlineSync);
                break;
            case Constants.FOLLOW_UP:
                processFollowUpData(data, offlineSync);
                break;
            default:
                break;
        }
        offlineSync.setStatus(Constants.SUCCESS);
        offlineSyncRepository.save(offlineSync);
    }

    /**
     * Process household and household member data.
     *
     * @param data        - household and household member data
     * @param offlineSync - offline sync
     */
    private void processHouseholdData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo("Push household to fhir server");
        String bearerToken = getAccessToken();
        HouseholdDTO householdDTO = objectMapper.readValue(data, HouseholdDTO.class);
        HouseholdDTO householdResponse = Objects.isNull(householdDTO.getId()) ?
                spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO).getBody() :
                spiceServiceApiInterface.updateHouseHold(bearerToken, Constants.CLIENT, householdDTO).getBody();
        String householdId = householdResponse.getId();
        offlineSync.setFhirId(householdId);
        if (Objects.nonNull(householdDTO.getHouseholdMembers())) {
            List<AssessmentDTO> assessmentDTOS = new ArrayList<>();
            householdDTO.getHouseholdMembers().forEach(householdMember -> {
                OfflineSync memberOfflineSync = offlineSyncRepository.findByRequestIdAndReferenceIdAndType(offlineSync.getRequestId(),
                        householdMember.getReferenceId(), Constants.HOUSEHOLD_MEMBER);
                HouseholdMemberDTO householdMemberResponse = householdResponse.getHouseholdMembers().stream()
                        .filter(member -> member.getReferenceId().equals(householdMember.getReferenceId())).toList().get(Constants.ZERO);
                String householdMemberId = householdMemberResponse.getId();
                memberOfflineSync.setFhirId(householdMemberId);
                memberOfflineSync.setStatus(Constants.SUCCESS);
                if (Objects.nonNull(householdMember.getAssessments())) {
                    householdMember.getAssessments().forEach(assessment -> {
                        assessment.getEncounter().setHouseholdId(householdId);
                        assessment.getEncounter().setMemberId(householdMemberId);
                        assessmentDTOS.add(assessment);
                    });
                    householdMember.setAssessments(null);
                    memberOfflineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
                    }));
                }
                offlineSyncRepository.save(memberOfflineSync);
            });
            createOfflineAssessmentFromMember(assessmentDTOS, offlineSync);
        }
        householdDTO.setHouseholdMembers(null);
        offlineSync.setRequestData(objectMapper.convertValue(householdDTO, new TypeReference<>() {
        }));
    }

    /**
     * Process household member data.
     *
     * @param data        - household member data
     * @param offlineSync - offline sync
     */
    private void processHouseholdMemberData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo("Push household member to fhir server");
        String bearerToken = getAccessToken();
        HouseholdMemberDTO householdMemberDTO = objectMapper.readValue(data, HouseholdMemberDTO.class);
        HouseholdMemberDTO householdMemberResponse = Objects.isNull(householdMemberDTO.getId()) ?
                spiceServiceApiInterface.createHouseHoldMember(bearerToken, Constants.CLIENT, householdMemberDTO).getBody() :
                spiceServiceApiInterface.updateHouseHoldMember(bearerToken, Constants.CLIENT, householdMemberDTO).getBody();
        offlineSync.setFhirId(householdMemberResponse.getId());
        List<AssessmentDTO> assessmentDTOS = new ArrayList<>();
        if (Objects.nonNull(householdMemberDTO.getAssessments())) {
            householdMemberDTO.getAssessments().forEach(assessment -> {
                assessment.getEncounter().setMemberId(householdMemberResponse.getId());
                assessmentDTOS.add(assessment);
            });
            householdMemberDTO.setAssessments(null);
            offlineSync.setRequestData(objectMapper.convertValue(householdMemberDTO, new TypeReference<>() {
            }));
        }
        createOfflineAssessmentFromMember(assessmentDTOS, offlineSync);
    }

    /**
     * Process assessment data.
     *
     * @param data        - assessment data
     * @param offlineSync - offline sync
     */
    private void processAssessmentData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo("Push Assessment to fhir server");
        String bearerToken = getAccessToken();
        AssessmentDTO assessmentDTO = objectMapper.readValue(data, AssessmentDTO.class);
        AssessmentDTO assessmentResponse = spiceServiceApiInterface.createAssessment(bearerToken, Constants.CLIENT, assessmentDTO).getBody();
        offlineSync.setFhirId(assessmentResponse.getId());
    }

    /**
     * Process Follow up data.
     *
     * @param data        - Followup data
     * @param offlineSync - offline sync
     */
    private void processFollowUpData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo("Push Follow up to spice service");
        String bearerToken = getAccessToken();
        FollowUpDTO followUpDTO = objectMapper.readValue(data, FollowUpDTO.class);
        FollowUpDTO followUpResponse = Objects.isNull(followUpDTO.getId()) ?
                spiceServiceApiInterface.createFollowUp(bearerToken, Constants.CLIENT, followUpDTO) :
                spiceServiceApiInterface.updateFollowUp(bearerToken, Constants.CLIENT, followUpDTO);
        offlineSync.setReferenceId(String.valueOf(followUpResponse.getId()));
    }

    /**
     * Create offline assessment from household member
     *
     * @param assessments       - List of Assessment
     * @param parentOfflineSync - Household offline sync
     */
    private void createOfflineAssessmentFromMember(List<AssessmentDTO> assessments, OfflineSync parentOfflineSync) {
        if (!assessments.isEmpty()) {
            try {
                Logger.logInfo("Constructing assessment request data from household member");
                processAssessmentEntries(assessments, parentOfflineSync.getRequestId(), parentOfflineSync.getAppVersion(), parentOfflineSync.getCreatedBy());
            } catch (Exception e) {
                Logger.logInfo("Error constructing assessment request data from household member");
                Logger.logInfo(e.getMessage());
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    public void generateResponse(RequestDTO request) {
        try {
            if (Objects.isNull(request.getRequestId())) {
                throw new DataNotAcceptableException(1003);
            }
            Logger.logInfo("Push message to response queue");
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setRequestData(objectMapper.convertValue(request, new TypeReference<>() {
            }));
            offlineSync.setRequestId(request.getRequestId());
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSync = offlineSyncRepository.save(offlineSync);
            String messageBody = objectMapper.writeValueAsString(request);
            Map<String, Object> messageAttributes = new HashMap<>();
            messageAttributes.put(Constants.FIELD_TRACE_ID, offlineSync.getId());
            producerService.sendMessage(messageBody, Instant.now().toString(),
                    messageAttributes,
                    helperService.getHashString(messageBody),
                    responseQueueURL);
        } catch (JsonProcessingException e) {
            Logger.logInfo(e.getMessage());
            throw new ServicesException(1004);
        }
    }

    /**
     * {@inheritDoc}
     */
    public void processResponseQueue(String data, MessageHeaders headers) {
        Long traceId = Long.valueOf(headers.get(Constants.FIELD_TRACE_ID).toString());
        OfflineSync offlineSync = offlineSyncRepository.findByIdAndIsDeletedFalse(traceId);
        try {
            SqsResponseDTO sqsResponseDTO = new SqsResponseDTO();
            String jsonData = objectMapper.writeValueAsString(sqsResponseDTO);
            String fileName = StringUtil.concatString(offlineSync.getRequestId(), Constants.FILE_EXTENSION_JSON);
            File jsonFile = new File(fileName);
            try (FileOutputStream fos = new FileOutputStream(jsonFile)) {
                fos.write(jsonData.getBytes());
            }
            helperService.uploadFileToS3(fileName, jsonFile);
            offlineSync.setStatus(Constants.SUCCESS);
        } catch (Exception e) {
            Logger.logInfo(e.getMessage());
            offlineSync.setStatus(Constants.OFFLINE_STATUS_FAILED);
            offlineSync.setErrorMessage(e.getMessage());
        } finally {
            offlineSyncRepository.save(offlineSync);
        }
    }

    /**
     * {@inheritDoc}
     */
    public ResponseListDTO<OfflineSyncDTO> getOfflineSyncStatusList(RequestDTO request) {
        ResponseListDTO<OfflineSyncDTO> response = new ResponseListDTO();
        ModelMapper mapper = new ModelMapper();
        List<OfflineSyncDTO> offlineSyncList = offlineSyncRepository.getOfflineSync(request.getRequestId(),
                        request.getUserId(), request.getTypes(), request.getStatuses())
                .stream().map(offlineSync -> {
                    OfflineSyncDTO offlineSyncDTO = mapper.map(offlineSync, OfflineSyncDTO.class);
                    offlineSyncDTO.setData(request.isDataRequired() ? offlineSync.getRequestData() : null);
                    return offlineSyncDTO;
                }).toList();
        response.setData(offlineSyncList);
        response.setTotalCount(Long.valueOf(offlineSyncList.size()));
        return response;
    }

    /**
     * {@inheritDoc}
     */
    public FileDTO getJsonFile(RequestDTO request) {
        if (Objects.isNull(request.getRequestId())) {
            throw new DataNotAcceptableException(1003);
        }
        String fileName = StringUtil.concatString(request.getRequestId(), Constants.FILE_EXTENSION_JSON);
        boolean isFileExists = helperService.isFileExistInS3(fileName);
        if (!isFileExists) {
            throw new DataNotFoundException(1001);
        }
        return helperService.getFileFromS3(fileName);
    }

    /**
     * {@inheritDoc}
     */
    public OfflineSyncResponseDTO fetchSyncedData(RequestDTO request) throws ExecutionException, InterruptedException {
        OfflineSyncResponseDTO offlineSyncResponse = new OfflineSyncResponseDTO();
        String authToken = CommonUtil.getAuthToken();
        String client = CommonUtil.getClient();
        ExecutorService executor = Executors.newFixedThreadPool(Constants.EIGHT);
        CompletableFuture<List<HouseholdDTO>> households = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getHouseholdList(authToken,
                client, request), executor);
        CompletableFuture<List<HouseholdMemberDTO>> members = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getHouseholdMemberList(authToken,
                client, request), executor);
        CompletableFuture<List<HouseholdSequenceDTO>> householdSequences = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getHouseholdSequenceByVillages(authToken,
                client, request), executor);
        CompletableFuture<List<HouseholdMemberSequenceDTO>> householdMemberSequences = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getHouseholdMemberSequenceByVillages(authToken,
                client, request), executor);
        CompletableFuture<List<PregnancyInfo>> pregnancyInfos = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getPregnancyInfoByVillages(authToken,
                client, request), executor);
        CompletableFuture<List<FollowUpDTO>> followUps = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getFollowUpList(authToken,
                client, request), executor);
        CompletableFuture<FollowUpCriteria> followUpCriteria = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getFollowUpCriteria(authToken,
                client, request), executor);
        CompletableFuture<List<AncResultDTO>> ancResults = CompletableFuture.completedFuture(null);
        if (Boolean.TRUE.equals(isSmartAnc)) {
            ancResults = CompletableFuture.supplyAsync(() -> cqlApiInterface.getAncResultByVillages(authToken,
                    client, request), executor);
        }
        CompletableFuture<Void> allOf = CompletableFuture.allOf(households, members, householdSequences, householdMemberSequences, pregnancyInfos, followUps, followUpCriteria, ancResults);
        CompletableFuture<List<AncResultDTO>> finalAncResults = ancResults;
        allOf.thenRun(() -> {
            try {
                offlineSyncResponse.setHouseholds(households.get());
                offlineSyncResponse.setMembers(members.get());
                offlineSyncResponse.setHouseholdSequence(householdSequences.get());
                offlineSyncResponse.setHouseholdMemberSequence(householdMemberSequences.get());
                offlineSyncResponse.setPregnancyInfos(pregnancyInfos.get());
                offlineSyncResponse.setFollowUps(followUps.get());
                offlineSyncResponse.setFollowUpCriteria(followUpCriteria.get());
                if (Boolean.TRUE.equals(isSmartAnc)) {
                    offlineSyncResponse.setAncResults(finalAncResults.get());
                }

            } catch (InterruptedException | ExecutionException e) {
                Logger.logInfo(e.getMessage());
                Logger.logError(ErrorConstants.EXECUTION_EXCEPTION_MESSAGE + e);
                throw new ServicesException(1006);
            }
        }).get();
        executor.shutdown();
        return offlineSyncResponse;
    }


    /**
     * Shut down the scheduler during pre destroy event
     */
    @PreDestroy
    public void shutdownScheduler() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(Constants.SIXTY, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
                if (!scheduler.awaitTermination(Constants.SIXTY, TimeUnit.SECONDS)) {
                    Logger.logInfo("Scheduler did not terminate");
                }
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
