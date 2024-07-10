package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.apiinterface.AuthServiceApiInterface;
import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotAcceptableException;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotFoundException;
import com.mdtlabs.coreplatform.commonservice.common.exception.ServicesException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.CqlApiInterface;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.SpiceServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.TestDataProvider;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpCriteria;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberSequenceDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncRequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SqsResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.helper.HelperService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.OfflineSyncServiceImpl;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;
import feign.FeignException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.messaging.MessageHeaders;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.io.File;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * <p>
 * OfflineSyncServiceTest class used to test all possible positive
 * and negative cases for all methods and conditions used in OfflineSyncServiceTest class.
 * </p>
 *
 * @author Praveen created on Mar 29, 2024
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class OfflineSyncServiceImplTest {

    @InjectMocks
    OfflineSyncServiceImpl offlineSyncService;

    private static MockedStatic<CommonUtil> commonUtil;

    @Mock
    private ScheduledExecutorService scheduler;

    @Mock
    private ObjectMapper objectMapper;

    @Mock
    private OfflineSyncRepository offlineSyncRepository;

    @Mock
    private HelperService helperService;

    @Mock
    private ProducerService producerService;


    @Mock
    private AuthServiceApiInterface authServiceApiInterface;

    @Mock
    private SpiceServiceApiInterface spiceServiceApiInterface;

    @Mock
    private CqlApiInterface cqlApiInterface;

    @Mock
    private RedisTemplate<String, String> redisTemplate;

    @Mock
    private ValueOperations valueOperations;

    @Test
    void createOfflineSyncWithoutRequestId() {
        //given
        OfflineSyncRequestDTO request = new OfflineSyncRequestDTO();

        //then
        Assertions.assertThrows(DataNotAcceptableException.class, () -> offlineSyncService.createOfflineSync(request));
    }

    @Test
    void createOfflineSyncWithoutData() {
        //given
        OfflineSyncRequestDTO request = new OfflineSyncRequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, never()).sendBulkMessage(any(), any());
    }

    @Test
    void createOfflineSyncWithHouseholdData() throws JsonProcessingException {
        //given
        OfflineSyncRequestDTO request = new OfflineSyncRequestDTO();
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdDTO.getHouseholdMembers().get(Constants.ZERO));
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setHouseholds(List.of(householdDTO));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(request.getRequestId(), householdObj, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        offlineSync.setChildTrackId(List.of(TestConstants.ONE));
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync(request.getRequestId(), householdMemberObj, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);

        //when
        when(objectMapper.convertValue(any(HouseholdDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(objectMapper.convertValue(any(HouseholdMemberDTO.class), any(TypeReference.class))).thenReturn(memberOfflineSync.getRequestData());
        when(offlineSyncRepository.save(memberOfflineSync)).thenReturn(memberOfflineSync);
        when(offlineSyncRepository.saveAll(offlineSyncList)).thenReturn(offlineSyncList);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdData);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdData);
        when(helperService.getHashString(offlineSync.getRequestData().toString())).thenReturn(TestConstants.HASH_STRING);
        doNothing().when(producerService).sendBulkMessage(any(), any());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any());
    }

    @Test
    void createOfflineSyncWithFollowUpData() throws JsonProcessingException {
        //given
        OfflineSyncRequestDTO request = new OfflineSyncRequestDTO();
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setFollowUps(List.of(followUpDTO));
        Map<String, Object> followUpDTOObj = TestDataProvider.convertToHashMap(followUpDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(request.getRequestId(), followUpDTOObj, Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        offlineSync.setReferenceId(null);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);
        String serializedHouseholdData = TestDataProvider.serializeData(followUpDTO);

        //when
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdData);
        when(objectMapper.convertValue(any(FollowUpDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(offlineSyncList)).thenReturn(offlineSyncList);

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any());
    }

    @Test
    void createOfflineSyncWithHouseholdDataOnly() throws JsonProcessingException {
        //given
        OfflineSyncRequestDTO request = new OfflineSyncRequestDTO();
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        householdDTO.setHouseholdMembers(null);
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setHouseholds(List.of(householdDTO));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(request.getRequestId(), householdObj, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);

        //when
        when(objectMapper.convertValue(any(HouseholdDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(offlineSyncList)).thenReturn(offlineSyncList);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdData);
        when(helperService.getHashString(offlineSync.getRequestData().toString())).thenReturn(TestConstants.HASH_STRING);
        doNothing().when(producerService).sendBulkMessage(any(), any());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any());
    }

    @Test
    void createOfflineSyncWithMemberOnly() throws JsonProcessingException {
        //given
        OfflineSyncRequestDTO request = new OfflineSyncRequestDTO();
        HouseholdMemberDTO householdMemberDTO = TestDataProvider.getHouseHoldMember();
        String serializedHouseholdMemberData = TestDataProvider.serializeData(householdMemberDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdMemberDTO);
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setHouseholdMembers(List.of(householdMemberDTO));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(request.getRequestId(), householdMemberObj, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);

        //when
        when(objectMapper.convertValue(any(HouseholdMemberDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(offlineSyncList)).thenReturn(offlineSyncList);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdMemberData);
        when(helperService.getHashString(offlineSync.getRequestData().toString())).thenReturn(TestConstants.HASH_STRING);
        doNothing().when(producerService).sendBulkMessage(any(), any());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any());
    }

    @Test
    void createOfflineSyncWithAssessmentData() throws JsonProcessingException {
        //given
        OfflineSyncRequestDTO request = new OfflineSyncRequestDTO();
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setAssessments(List.of(assessment));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(request.getRequestId(), assessmentObj, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);

        //when
        when(objectMapper.convertValue(any(AssessmentDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(offlineSyncList)).thenReturn(offlineSyncList);
        when(offlineSyncRepository.save(offlineSync)).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedAssessmentData);
        when(helperService.getHashString(offlineSync.getRequestData().toString())).thenReturn(TestConstants.HASH_STRING);
        doNothing().when(producerService).sendBulkMessage(any(), any());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any());
    }

    @Test
    void createOfflineSyncWithMultipleAssessmentData() throws JsonProcessingException {
        //given
        OfflineSyncRequestDTO request = new OfflineSyncRequestDTO();
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setAssessments(Collections.nCopies(12, assessment));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(request.getRequestId(), assessmentObj, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        List<OfflineSync> offlineSyncList = Collections.nCopies(12, offlineSync);

        //when
        when(objectMapper.convertValue(any(AssessmentDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(offlineSyncList)).thenReturn(offlineSyncList);
        when(offlineSyncRepository.save(offlineSync)).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedAssessmentData);
        when(helperService.getHashString(offlineSync.getRequestData().toString())).thenReturn(TestConstants.HASH_STRING);
        doNothing().when(producerService).sendBulkMessage(any(), any());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, atLeast(2)).sendBulkMessage(any(), any());
    }

    @Test
    void createOfflineSyncWithAssessmentParseError() throws JsonProcessingException {
        //given
        OfflineSyncRequestDTO request = new OfflineSyncRequestDTO();
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setAssessments(List.of(assessment));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(request.getRequestId(), assessmentObj, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);

        //when
        when(objectMapper.convertValue(any(AssessmentDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(offlineSyncList)).thenReturn(offlineSyncList);
        when(offlineSyncRepository.save(offlineSync)).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenThrow(JsonProcessingException.class);

        //then
        Assertions.assertThrows(ServicesException.class, () -> offlineSyncService.createOfflineSync(request));
    }

    @Test
    void getAccessToken() {
        //given
        String accessToken = TestConstants.ACCESS_TOKEN;
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.ENCRYPTED_PASSWORD_KEY, TestConstants.ENCRYPTED_PASSWORD);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        LinkedMultiValueMap<String, String> requestData = new LinkedMultiValueMap<>();
        requestData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.USERNAME, TestConstants.USERNAME);
        requestData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.PASSWORD, TestConstants.ENCRYPTED_PASSWORD);
        MultiValueMap<String, String> responseHeaders = new LinkedMultiValueMap<>();
        responseHeaders.add(HttpHeaders.AUTHORIZATION, accessToken);
        ResponseEntity<String> response = new ResponseEntity<>(TestConstants.HASH_STRING, responseHeaders, HttpStatus.OK);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(null);
        when(authServiceApiInterface.login(requestData, Constants.CLIENT)).thenReturn(response);
        String bearerTokenResponse = offlineSyncService.getAccessToken();

        //then
        Assertions.assertEquals(accessToken, bearerTokenResponse);
    }

    @Test
    void getAccessTokenFromRedis() {
        //given
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(redisTemplate.getExpire(accessToken, TimeUnit.SECONDS)).thenReturn(TestConstants.ZERO);

        //then
        String bearerTokenResponse = offlineSyncService.getAccessToken();
        Assertions.assertEquals(bearerToken, bearerTokenResponse);
    }

    @Test
    void getAccessTokenFromRedisExpiredData() {
        //given
        String accessToken = TestConstants.ACCESS_TOKEN;
        String newAccessToken = TestConstants.ACCESS_TOKEN;
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.ENCRYPTED_PASSWORD_KEY, TestConstants.ENCRYPTED_PASSWORD);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        LinkedMultiValueMap<String, String> requestData = new LinkedMultiValueMap<>();
        requestData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.USERNAME, TestConstants.USERNAME);
        requestData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.PASSWORD, TestConstants.ENCRYPTED_PASSWORD);
        MultiValueMap<String, String> responseHeaders = new LinkedMultiValueMap<>();
        responseHeaders.add(HttpHeaders.AUTHORIZATION, newAccessToken);
        ResponseEntity<String> response = new ResponseEntity<>(TestConstants.HASH_STRING, responseHeaders, HttpStatus.OK);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(redisTemplate.getExpire(accessToken, TimeUnit.SECONDS)).thenReturn(TestConstants.ONE);
        when(authServiceApiInterface.login(requestData, Constants.CLIENT)).thenReturn(response);

        //then
        String bearerTokenResponse = offlineSyncService.getAccessToken();
        Assertions.assertEquals(newAccessToken, bearerTokenResponse);

        //when
        when(redisTemplate.getExpire(accessToken, TimeUnit.SECONDS)).thenReturn(null);

        //then
        bearerTokenResponse = offlineSyncService.getAccessToken();
        Assertions.assertEquals(newAccessToken, bearerTokenResponse);
    }

    @Test
    void processDataWithNoMatchingInput() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        Map<String, Object> obj = TestDataProvider.convertToHashMap(new HashMap<>());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, obj, Constants.TYPE, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);

        //then
        offlineSyncService.processRequestQueue(serializedData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processHouseholdCreateData() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdDTO.getHouseholdMembers().get(Constants.ZERO));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        offlineSync.setChildTrackId(List.of(TestConstants.ONE));
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        HouseholdDTO householdResponse = TestDataProvider.getHouseholdData();
        householdResponse.setId(TestConstants.FHIR_ID);
        householdResponse.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        ResponseEntity<HouseholdDTO> response = new ResponseEntity<>(householdResponse, HttpStatus.OK);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenReturn(response);
        when(offlineSyncRepository.findByRequestIdAndReferenceIdAndType(offlineSync.getRequestId(),
                householdDTO.getHouseholdMembers().get(Constants.ZERO).getReferenceId(),
                Constants.HOUSEHOLD_MEMBER)).thenReturn(memberOfflineSync);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());

        householdResponse.getHouseholdMembers().get(0).setAssessments(null);
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);

        householdResponse.setHouseholdMembers(null);
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);

    }


    @Test
    void processHouseholdCreateDataWithFirstRetry() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdDTO.getHouseholdMembers().get(Constants.ZERO));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        offlineSync.setChildTrackId(List.of(TestConstants.ONE));
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        HouseholdDTO householdResponse = TestDataProvider.getHouseholdData();
        householdResponse.setId(TestConstants.FHIR_ID);
        householdResponse.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenThrow(FeignException.class);
        when(offlineSyncRepository.findByIds(offlineSync.getChildTrackId())).thenReturn(List.of(memberOfflineSync));

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processHouseholdCreateWithAssessmentData() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        AssessmentDTO assessmentDTO = TestDataProvider.getAssessmentData();
        householdDTO.getHouseholdMembers().get(Constants.ZERO).setAssessments(List.of(assessmentDTO));
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        String serializedAssessmentData = TestDataProvider.serializeData(assessmentDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdDTO.getHouseholdMembers().get(Constants.ZERO));
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessmentDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        offlineSync.setChildTrackId(List.of(TestConstants.ONE));
        OfflineSync assessmentOfflineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        List<OfflineSync> assessmentOfflineSyncList = List.of(assessmentOfflineSync);
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        HouseholdDTO householdResponse = TestDataProvider.getHouseholdData();
        householdResponse.setId(TestConstants.FHIR_ID);
        householdResponse.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        ResponseEntity<HouseholdDTO> response = new ResponseEntity<>(householdResponse, HttpStatus.OK);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenReturn(response);
        when(offlineSyncRepository.findByRequestIdAndReferenceIdAndType(offlineSync.getRequestId(),
                householdDTO.getHouseholdMembers().get(Constants.ZERO).getReferenceId(),
                Constants.HOUSEHOLD_MEMBER)).thenReturn(memberOfflineSync);
        when(objectMapper.convertValue(any(AssessmentDTO.class), any(TypeReference.class))).thenReturn(assessmentOfflineSync.getRequestData());
        when(offlineSyncRepository.saveAll(assessmentOfflineSyncList)).thenReturn(assessmentOfflineSyncList);
        when(objectMapper.writeValueAsString(assessmentOfflineSync.getRequestData())).thenReturn(serializedAssessmentData);
        when(helperService.getHashString(assessmentOfflineSync.getRequestData().toString())).thenReturn(TestConstants.HASH_STRING);
        doNothing().when(producerService).sendBulkMessage(any(), any());

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processHouseholdUpdateData() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        householdDTO.setHouseholdMembers(null);
        householdDTO.setId(TestConstants.FHIR_ID);
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        ResponseEntity<HouseholdDTO> response = new ResponseEntity<>(householdDTO, HttpStatus.OK);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.updateHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenReturn(response);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processHouseholdMemberCreateData() throws JsonProcessingException {
        //given
        HouseholdMemberDTO householdMemberDTO = TestDataProvider.getHouseHoldMember();
        String serializedHouseholdMemberData = TestDataProvider.serializeData(householdMemberDTO);
        householdMemberDTO.setAssessments(List.of(TestDataProvider.getAssessmentData()));
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdMemberDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        HouseholdMemberDTO householdMemberResponse = TestDataProvider.getHouseHoldMember();
        householdMemberResponse.setId(TestConstants.FHIR_ID);
        ResponseEntity<HouseholdMemberDTO> response = new ResponseEntity<>(householdMemberResponse, HttpStatus.OK);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdMemberData, HouseholdMemberDTO.class)).thenReturn(householdMemberDTO);
        when(spiceServiceApiInterface.createHouseHoldMember(bearerToken, Constants.CLIENT, householdMemberDTO)).thenReturn(response);
        when(spiceServiceApiInterface.updateHouseHoldMember(bearerToken, Constants.CLIENT, householdMemberDTO)).thenReturn(response);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdMemberData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
        householdMemberDTO.setId(TestConstants.STRING_ONE);
        serializedHouseholdMemberData = TestDataProvider.serializeData(householdMemberDTO);
        when(objectMapper.readValue(serializedHouseholdMemberData, HouseholdMemberDTO.class)).thenReturn(householdMemberDTO);
        offlineSyncService.processRequestQueue(serializedHouseholdMemberData, messageHeaders);


    }

    @Test
    void processHouseholdMemberUpdateData() throws JsonProcessingException {
        //given
        HouseholdMemberDTO householdMemberDTO = TestDataProvider.getHouseHoldMember();
        householdMemberDTO.setId(TestConstants.FHIR_ID);
        String serializedHouseholdMemberData = TestDataProvider.serializeData(householdMemberDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdMemberDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        ResponseEntity<HouseholdMemberDTO> response = new ResponseEntity<>(householdMemberDTO, HttpStatus.OK);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdMemberData, HouseholdMemberDTO.class)).thenReturn(householdMemberDTO);
        when(spiceServiceApiInterface.updateHouseHoldMember(bearerToken, Constants.CLIENT, householdMemberDTO)).thenReturn(response);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdMemberData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processAssessmentData() throws JsonProcessingException {
        //given
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        AssessmentDTO assessmentResponse = TestDataProvider.getAssessmentData();
        assessmentResponse.setId(TestConstants.FHIR_ID);
        ResponseEntity<AssessmentDTO> response = new ResponseEntity<>(assessmentResponse, HttpStatus.OK);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedAssessmentData, AssessmentDTO.class)).thenReturn(assessment);
        when(spiceServiceApiInterface.createAssessment(bearerToken, Constants.CLIENT, assessment)).thenReturn(response);

        //then
        offlineSyncService.processRequestQueue(serializedAssessmentData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processFollowUpData() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        String serializedFollowUpData = TestDataProvider.serializeData(followUpDTO);
        Map<String, Object> followupObj = TestDataProvider.convertToHashMap(followUpDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, followupObj, Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        followUpDTO.setId(Long.valueOf(TestConstants.FHIR_ID));

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedFollowUpData, FollowUpDTO.class)).thenReturn(followUpDTO);
        when(spiceServiceApiInterface.createFollowUp(bearerToken, Constants.CLIENT, followUpDTO)).thenReturn(followUpDTO);
        when(spiceServiceApiInterface.updateFollowUp(bearerToken, Constants.CLIENT, followUpDTO)).thenReturn(followUpDTO);


        //then
        offlineSyncService.processRequestQueue(serializedFollowUpData, messageHeaders);
        followUpDTO.setId(null);
        offlineSyncService.processRequestQueue(serializedFollowUpData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processFollowUpDataWithFirstRetry() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        String serializedFollowUpData = TestDataProvider.serializeData(followUpDTO);
        Map<String, Object> followupObj = TestDataProvider.convertToHashMap(followUpDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, followupObj, Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedFollowUpData, FollowUpDTO.class)).thenReturn(followUpDTO);
        when(spiceServiceApiInterface.createFollowUp(bearerToken, Constants.CLIENT, followUpDTO)).thenThrow(FeignException.FeignClientException.class);

        //then
        offlineSyncService.processRequestQueue(serializedFollowUpData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processAssessmentDataWithFirstRetry() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        AssessmentDTO assessmentResponse = TestDataProvider.getAssessmentData();
        assessmentResponse.setId(TestConstants.FHIR_ID);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedAssessmentData, AssessmentDTO.class)).thenReturn(assessment);
        when(spiceServiceApiInterface.createAssessment(bearerToken, Constants.CLIENT, assessment)).thenThrow(FeignException.FeignClientException.class);

        //then
        offlineSyncService.processRequestQueue(serializedAssessmentData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processAssessmentDataWithRetryAttemptExceeded() throws JsonProcessingException {
        //given
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        offlineSync.setRetryAttempts(TestConstants.THREE);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        AssessmentDTO assessmentResponse = TestDataProvider.getAssessmentData();
        assessmentResponse.setId(TestConstants.FHIR_ID);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedAssessmentData, AssessmentDTO.class)).thenReturn(assessment);
        when(spiceServiceApiInterface.createAssessment(bearerToken, Constants.CLIENT, assessment)).thenThrow(FeignException.FeignClientException.class);

        //then
        offlineSyncService.processRequestQueue(serializedAssessmentData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), any());
    }

    @Test
    void generateResponseWithoutRequestId() {
        //given
        RequestDTO request = new RequestDTO();

        //then
        Assertions.assertThrows(DataNotAcceptableException.class, () -> offlineSyncService.generateResponse(request));
    }

    @Test
    void generateResponse() throws JsonProcessingException {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        Map<String, Object> requestObj = TestDataProvider.convertToHashMap(request);
        String serializedRequestData = TestDataProvider.serializeData(request);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, requestObj, null, Constants.IN_PROGRESS);
        offlineSync.setReferenceId(null);

        //when
        when(objectMapper.convertValue(any(RequestDTO.class), any(TypeReference.class))).thenReturn(requestObj);
        when(offlineSyncRepository.save(offlineSync)).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(request)).thenReturn(serializedRequestData);
        doNothing().when(producerService).sendMessage(any(), any(), any(), any(), any());

        //then
        offlineSyncService.generateResponse(request);
        verify(producerService, atLeastOnce()).sendMessage(any(), any(), any(), any(), any());
    }

    @Test
    void generateResponseParseError() throws JsonProcessingException {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        Map<String, Object> requestObj = TestDataProvider.convertToHashMap(request);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, requestObj, null, Constants.IN_PROGRESS);
        offlineSync.setReferenceId(null);

        //when
        when(objectMapper.convertValue(any(RequestDTO.class), any(TypeReference.class))).thenReturn(requestObj);
        when(offlineSyncRepository.save(offlineSync)).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(request)).thenThrow(JsonProcessingException.class);

        //then
        Assertions.assertThrows(ServicesException.class, () -> offlineSyncService.generateResponse(request));
    }

    @Test
    void processResponseQueue() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), Constants.TYPE, Constants.IN_PROGRESS);
        String fileName = StringUtil.concatString(offlineSync.getRequestId(), Constants.FILE_EXTENSION_JSON);
        SqsResponseDTO sqsResponseDTO = new SqsResponseDTO();
        File file = new File(fileName);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(sqsResponseDTO)).thenReturn(serializedData);
        doNothing().when(helperService).uploadFileToS3(fileName, file);

        //then
        offlineSyncService.processResponseQueue(serializedData, messageHeaders);
        verify(helperService, atLeastOnce()).uploadFileToS3(any(), any());
        file.deleteOnExit();
    }

    @Test
    void processResponseQueueWithParseError() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), Constants.TYPE, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId(), offlineSync.getChildTrackId());

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(new SqsResponseDTO())).thenThrow(JsonProcessingException.class);

        //then
        offlineSyncService.processResponseQueue(serializedData, messageHeaders);
        verify(helperService, never()).uploadFileToS3(any(), any());
    }

    @Test
    void getOfflineSyncStatusList() {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setUserId(TestConstants.ONE);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(request.getRequestId(), new HashMap<>(), Constants.HOUSEHOLD, Constants.SUCCESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);

        //when
        when(offlineSyncRepository.getOfflineSync(request.getRequestId(),
                request.getUserId(), request.getTypes(), request.getStatuses())).thenReturn(offlineSyncList);

        //then
        ResponseListDTO<OfflineSyncDTO> response = offlineSyncService.getOfflineSyncStatusList(request);
        Assertions.assertEquals(TestConstants.ONE, response.getTotalCount());
        Assertions.assertEquals(request.getRequestId(), response.getData().get(Constants.ZERO).getRequestId());
        Assertions.assertNull(response.getData().get(Constants.ZERO).getData());
    }

    @Test
    void getOfflineSyncStatusListWithDataRequired() {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setUserId(TestConstants.ONE);
        request.setDataRequired(Boolean.TRUE);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(request.getRequestId(), new HashMap<>(), Constants.HOUSEHOLD, Constants.SUCCESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);

        //when
        when(offlineSyncRepository.getOfflineSync(request.getRequestId(),
                request.getUserId(), request.getTypes(), request.getStatuses())).thenReturn(offlineSyncList);

        //then
        ResponseListDTO<OfflineSyncDTO> response = offlineSyncService.getOfflineSyncStatusList(request);
        Assertions.assertEquals(TestConstants.ONE, response.getTotalCount());
        Assertions.assertEquals(request.getRequestId(), response.getData().get(Constants.ZERO).getRequestId());
        Assertions.assertNotNull(response.getData().get(Constants.ZERO).getData());
    }

    @Test
    void getJsonFileWithoutRequestId() {
        //given
        RequestDTO request = new RequestDTO();

        //then
        Assertions.assertThrows(DataNotAcceptableException.class, () -> offlineSyncService.getJsonFile(request));
    }

    @Test
    void getJsonFileWithFileExistsFalse() {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        String fileName = StringUtil.concatString(request.getRequestId(), Constants.FILE_EXTENSION_JSON);

        //when
        when(helperService.isFileExistInS3(fileName)).thenReturn(Boolean.FALSE);

        //then
        Assertions.assertThrows(DataNotFoundException.class, () -> offlineSyncService.getJsonFile(request));
    }

    @Test
    void getJsonFile() {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        String fileName = StringUtil.concatString(request.getRequestId(), Constants.FILE_EXTENSION_JSON);
        FileDTO fileDTO = new FileDTO();
        fileDTO.setName(fileName);

        //when
        when(helperService.isFileExistInS3(fileName)).thenReturn(Boolean.TRUE);
        when(helperService.getFileFromS3(fileName)).thenReturn(fileDTO);

        //then
        FileDTO response = offlineSyncService.getJsonFile(request);
        Assertions.assertEquals(fileName, response.getName());
    }

    @Test
    void fetchSyncedData() throws ExecutionException, InterruptedException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.IS_SMART_ANC, Boolean.TRUE);
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setLastSyncedUser(TestDataProvider.getLastSyncedUser());
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        List<HouseholdDTO> householdDTOList = List.of(TestDataProvider.getHouseholdData());
        List<HouseholdMemberDTO> memberDTOList = List.of(TestDataProvider.getHouseHoldMember());
        List<HouseholdMemberSequenceDTO> memberSequenceDTOList = List.of(TestDataProvider.getHouseholdMemberSequenceDTO());
        List<PregnancyInfo> pregnancyInfoList = List.of(TestDataProvider.getPregnancyInfo());
        List<FollowUpDTO> followUpDTOList = List.of(TestDataProvider.getFollowUp());
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();
        commonUtil = mockStatic(CommonUtil.class);

        //when
        commonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
        commonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
        when(spiceServiceApiInterface.getHouseholdList(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(householdDTOList);
        when(spiceServiceApiInterface.getHouseholdMemberList(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(memberDTOList);
        when(spiceServiceApiInterface.getHouseholdMemberSequenceByVillages(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(memberSequenceDTOList);
        when(spiceServiceApiInterface.getPregnancyInfoByVillages(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(pregnancyInfoList);
        when(spiceServiceApiInterface.getFollowUpList(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(followUpDTOList);
        when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(followUpCriteria);

        //then
        OfflineSyncResponseDTO response = offlineSyncService.fetchSyncedData(requestDTO);
        Assertions.assertNotNull(response);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.IS_SMART_ANC, Boolean.FALSE);
        response = offlineSyncService.fetchSyncedData(requestDTO);
        Assertions.assertNotNull(response);
        requestDTO.setLastSyncedTime(new Date());
        response = offlineSyncService.fetchSyncedData(requestDTO);
        Assertions.assertNotNull(response);
        commonUtil.close();
    }

    @Test
    void testSchedulerTerminatesWithinTimeout() throws InterruptedException {
        when(scheduler.awaitTermination(Constants.SIXTY, TimeUnit.SECONDS)).thenReturn(false).thenReturn(true);
        offlineSyncService.shutdownScheduler();
        verify(scheduler, never()).shutdownNow();


        doThrow(new InterruptedException()).when(scheduler).awaitTermination(Constants.SIXTY, TimeUnit.SECONDS);
        offlineSyncService.shutdownScheduler();
        assertFalse(Thread.currentThread().isInterrupted());
    }
}