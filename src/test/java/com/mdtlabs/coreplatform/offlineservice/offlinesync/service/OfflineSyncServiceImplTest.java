package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.apiinterface.AuthServiceApiInterface;
import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.commonservice.common.contexts.InternalAssertionContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.BadRequestException;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotAcceptableException;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotFoundException;
import com.mdtlabs.coreplatform.commonservice.common.exception.ServicesException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ContextsDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.OfflineSyncLogDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.Role;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.CqlApiInterface;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.SpiceServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.TestDataProvider;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AncResultDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentHistoryItemDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.CallRegisterDetailDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.EncounterDetailsDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpCriteria;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDetailDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberReferenceDataDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberMapDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.JobUserAuthCacheDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.MemberAssessmentFollowupMapDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncStatusDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncSummaryDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PatientRequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncResponsePayload;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SqsResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
import com.mdtlabs.coreplatform.offlineservice.helper.HelperService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncLogRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.HouseholdMemberReferenceDataProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.OfflineSyncStatusProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.OfflineSyncSummaryProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.claim.OfflineSyncProcessingClaim;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncOutboxService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncDirectPublisher;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.OfflineSyncServiceImpl;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;
import com.mdtlabs.coreplatform.offlineservice.reliability.RabbitMqReliabilityProperties;
import feign.FeignException;
import feign.Request;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.cloud.client.circuitbreaker.NoFallbackAvailableException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.messaging.MessageHeaders;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.MDC;
import org.springframework.messaging.Message;
import com.mdtlabs.coreplatform.commonservice.common.logger.MdcFilter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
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
class OfflineSyncServiceImplTest {

    @InjectMocks
    OfflineSyncServiceImpl offlineSyncService;

    @Mock
    private ObjectMapper objectMapper;

    @Mock
    private OfflineSyncRepository offlineSyncRepository;

    @Mock
    private OfflineSyncLogRepository offlineSyncLogRepository;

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

    @Mock
    private UserRepository userRepository;

    @Mock
    private ExecutorService offlineSyncFetchExecutor;

    @Mock
    private OfflineSyncProcessingClaim processingClaim;

    @Test
    void setProcessingClaimIsAutowiredSoTheConsumerClaimIsNeverNull() throws NoSuchMethodException {
        assertNotNull(OfflineSyncServiceImpl.class
                .getMethod("setProcessingClaim", OfflineSyncProcessingClaim.class)
                .getAnnotation(org.springframework.beans.factory.annotation.Autowired.class));
        assertSame(processingClaim, ReflectionTestUtils.getField(offlineSyncService, "processingClaim"));
    }

    /**
     * fetchSyncedData's downstream fan-out submits work to the injected executor; run it
     * synchronously on the calling (test) thread so async assertions stay deterministic. Restore
     * the calling thread's InternalAssertionContextHolder value after each task, since a real pool
     * thread's withInternalAssertion(...) cleanup never touches the calling thread's ThreadLocal -
     * without this, running tasks synchronously would let one task's cleanup leak into the next
     * capture on the same thread.
     */
    @BeforeEach
    void stubFetchExecutor() {
        offlineSyncService.setProcessingClaim(processingClaim);
        // The UHIS-3190 behaviour is what most tests below assert; the feature-off tests switch it off.
        offlineSyncService.setReliability(reliability(true));
        doAnswer(invocation -> {
            Runnable task = invocation.getArgument(0);
            String callingThreadAssertion = InternalAssertionContextHolder.get();
            try {
                task.run();
            } finally {
                InternalAssertionContextHolder.set(callingThreadAssertion);
            }
            return null;
        }).when(offlineSyncFetchExecutor).execute(any(Runnable.class));
        // @Value fields are never populated outside a Spring context; without this the bounded
        // wait in fetchSyncedData defaults to 0s and every fan-out "times out" immediately.
        ReflectionTestUtils.setField(offlineSyncService, "fetchTimeoutSeconds", 30L);
    }

    @AfterEach
    void clearUserContext() {
        UserContextHolder.clear();
        InternalAssertionContextHolder.clear();
        MDC.clear();
    }

    /**
     * Default stub for {@code OfflineSyncServiceImpl#getAccessToken()}'s per-message internal
     * assertion minting, applied for every test so the many pre-existing {@code getAccessToken()}/
     * {@code processRequestQueue} tests don't NPE on an unstubbed {@code validateToken} response.
     */
    @BeforeEach
    void stubInternalAssertionMinting() {
        ContextsDTO contextsDTO = new ContextsDTO(null, null);
        contextsDTO.setInternalAssertion(TestConstants.INTERNAL_ASSERTION);
        when(authServiceApiInterface.validateToken(anyString(), anyString(), any())).thenReturn(contextsDTO);
        // @Value fields are never populated outside a Spring context; without this a plain
        // @InjectMocks instance defaults internalAssertionCacheTtlSeconds to 0, which would make
        // every cached assertion look stale (age-since-mint 0 >= ttl 0) regardless of how fresh it is.
        ReflectionTestUtils.setField(offlineSyncService, "internalAssertionCacheTtlSeconds", 45L);
    }

    /** {@link OfflineSyncServiceImpl#getAccessToken()} reads from Redis before Feign calls. */
    private void stubAccessTokenFromRedis() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(any())).thenReturn(TestConstants.TOKEN);
    }

    /** Default stubs for createOfflineSync dedup repository methods. */
    private void stubCreateOfflineSyncDedup() {
        when(offlineSyncRepository.existsByRequestIdAndIsDeletedFalse(anyString())).thenReturn(false);
        when(offlineSyncRepository.findExistingTxnIds(any())).thenReturn(Collections.emptyList());
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> invocation.getArgument(0));
    }

    @Test
    void createOfflineSyncWithoutRequestId() {
        //given
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, null);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(request));

        //when
        when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);

        //then
        assertThrows(ServicesException.class, () -> offlineSyncService.createOfflineSync(request));
    }

    @Test
    void createOfflineSyncWithoutData() {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);

        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);

        //then
        offlineSyncService.createOfflineSync(request);
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
        verify(offlineSyncRepository, never()).saveAll(any());
    }

    @Test
    void createOfflineSyncSkipsDuplicateRequestId() {
        // Resend same requestId → zero new rows (no insert, no queue).
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("ref-1", "txn-1")));
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(offlineSyncRepository.existsByRequestIdAndIsDeletedFalse(TestConstants.REQUEST_ID)).thenReturn(true);

        offlineSyncService.createOfflineSync(request);

        verify(offlineSyncRepository, never()).saveAll(any());
        verify(offlineSyncRepository, never()).findExistingTxnIds(any());
        verify(producerService, never()).sendBulkMessage(any(), any(), anyBoolean());
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void createOfflineSyncSkipsDuplicateTxnIdButInsertsSiblings() throws JsonProcessingException {
        // Resend same txnId under a different requestId → that item skipped; siblings still insert.
        stubCreateOfflineSyncDedup();
        String duplicateTxnId = "txn-already-ingested";
        String siblingTxnId = "txn-new-sibling";
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, "request-id-retry-2");
        request.put(Constants.HOUSEHOLDS, List.of(
                householdPayload("ref-dup", duplicateTxnId),
                householdPayload("ref-sibling", siblingTxnId)));

        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(offlineSyncRepository.findExistingTxnIds(any())).thenReturn(List.of(duplicateTxnId));
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        offlineSyncService.createOfflineSync(request);

        ArgumentCaptor<List<OfflineSync>> captor = ArgumentCaptor.forClass(List.class);
        verify(offlineSyncRepository, atLeastOnce()).saveAll(captor.capture());
        List<OfflineSync> savedHouseholds = captor.getAllValues().stream()
                .flatMap(List::stream)
                .filter(os -> Constants.HOUSEHOLD.equals(os.getType()))
                .toList();
        assertEquals(1, savedHouseholds.size());
        assertEquals(siblingTxnId, savedHouseholds.get(Constants.ZERO).getTxnId());
        assertEquals("ref-sibling", savedHouseholds.get(Constants.ZERO).getReferenceId());
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    @SuppressWarnings("unchecked")
    void createOfflineSyncLegacyWithoutTxnIdSucceeds() throws JsonProcessingException {
        // Payload with no txnId (old app version) → unaffected; rows insert with null txnId.
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("ref-legacy", null)));

        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        offlineSyncService.createOfflineSync(request);

        ArgumentCaptor<List<OfflineSync>> captor = ArgumentCaptor.forClass(List.class);
        verify(offlineSyncRepository, atLeastOnce()).saveAll(captor.capture());
        List<OfflineSync> saved = captor.getValue();
        assertEquals(1, saved.size());
        assertTrue(saved.stream().allMatch(os -> os.getTxnId() == null));
        assertEquals("ref-legacy", saved.get(Constants.ZERO).getReferenceId());
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    @SuppressWarnings("unchecked")
    void createOfflineSyncSameReferenceIdDifferentTxnIdsBothProcessed() throws JsonProcessingException {
        // Same referenceId but different txnId (real edit) → both processed.
        stubCreateOfflineSyncDedup();
        String sharedReferenceId = "ref-shared";
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(
                householdPayload(sharedReferenceId, "txn-create"),
                householdPayload(sharedReferenceId, "txn-edit")));

        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        offlineSyncService.createOfflineSync(request);

        ArgumentCaptor<List<OfflineSync>> captor = ArgumentCaptor.forClass(List.class);
        verify(offlineSyncRepository, atLeastOnce()).saveAll(captor.capture());
        List<OfflineSync> savedHouseholds = captor.getAllValues().stream()
                .flatMap(List::stream)
                .filter(os -> Constants.HOUSEHOLD.equals(os.getType()))
                .toList();
        assertEquals(2, savedHouseholds.size());
        assertTrue(savedHouseholds.stream().allMatch(os -> sharedReferenceId.equals(os.getReferenceId())));
        assertEquals(Set.of("txn-create", "txn-edit"),
                savedHouseholds.stream().map(OfflineSync::getTxnId).collect(java.util.stream.Collectors.toSet()));
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    /**
     * UHIS-3069: the queue is chosen from the deviceId the request arrived with. One request
     * carries one deviceId, so the whole batch goes to one lane.
     */
    @Test
    void createOfflineSyncPublishesAMigrationDeviceOnTheMigrationLane() throws JsonProcessingException {
        String migrationDevice = "b1e0c790-b228-4b38-b2ea-7316f69d11c3";
        when(producerService.isMigrationDevice(migrationDevice)).thenReturn(true);

        assertTrue(createAndCaptureLane(migrationDevice));
        verify(producerService, atLeastOnce()).isMigrationDevice(migrationDevice);
    }

    @Test
    void createOfflineSyncPublishesAFieldDeviceOnTheFieldLane() throws JsonProcessingException {
        String fieldDevice = "9f31c4aa-1111-4d2b-9c77-0bb4f2d2a501";
        when(producerService.isMigrationDevice(fieldDevice)).thenReturn(false);

        assertFalse(createAndCaptureLane(fieldDevice));
    }

    /** Runs createOfflineSync for one household sent from {@code deviceId}; returns the lane used. */
    private boolean createAndCaptureLane(String deviceId) throws JsonProcessingException {
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.DEVICE_ID, deviceId);
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("ref-lane", "txn-lane")));

        OfflineSyncLog offlineSyncLog = new OfflineSyncLog();
        offlineSyncLog.setStatus(Constants.IN_PROGRESS);
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(offlineSyncLog);
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        offlineSyncService.createOfflineSync(request);

        ArgumentCaptor<Boolean> migration = ArgumentCaptor.forClass(Boolean.class);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), migration.capture());
        return migration.getValue();
    }

    /** Builds a household create-payload map; omit txnId when null (legacy client shape). */
    private Map<String, Object> householdPayload(String referenceId, String txnId) {
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        householdDTO.setHouseholdMembers(null);
        householdDTO.setReferenceId(referenceId);
        householdDTO.setTxnId(txnId);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        if (txnId == null) {
            householdObj.remove(Constants.TXN_ID);
        }
        return householdObj;
    }

    /** Builds a household create-payload map carrying one nested member with its own referenceId/txnId. */
    private Map<String, Object> householdWithMemberPayload(String referenceId, String txnId,
                                                           String memberReferenceId, String memberTxnId) {
        Map<String, Object> householdObj = householdPayload(referenceId, txnId);
        HouseholdMemberDTO memberDTO = TestDataProvider.getHouseHoldMember();
        memberDTO.setReferenceId(memberReferenceId);
        memberDTO.setTxnId(memberTxnId);
        householdObj.put(Constants.HOUSEHOLD_MEMBERS, new ArrayList<>(List.of(TestDataProvider.convertToHashMap(memberDTO))));
        return householdObj;
    }

    private OfflineSyncLog stubCreateOfflineSyncLogAndQueue() throws JsonProcessingException {
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());
        return mockOfflineSyncLog;
    }

    @SuppressWarnings("unchecked")
    private List<OfflineSync> capturedSaveAllRows(String type) {
        ArgumentCaptor<List<OfflineSync>> captor = ArgumentCaptor.forClass(List.class);
        verify(offlineSyncRepository, atLeastOnce()).saveAll(captor.capture());
        return captor.getAllValues().stream()
                .flatMap(List::stream)
                .filter(os -> type.equals(os.getType()))
                .toList();
    }

    private List<OfflineSync> capturedSaveAllRows(String type, String status) {
        return capturedSaveAllRows(type).stream().filter(os -> status.equals(os.getStatus())).toList();
    }

    @Test
    void createOfflineSyncDuplicateTxnIdWithinRequestFailsSecondHousehold() throws JsonProcessingException {
        // UHIS-2697: ghost-tap duplicate — two households sharing one txnId under different referenceIds.
        // The first is ingested; the second and its member become FAILED rows with a duplicate message,
        // are never queued, and nothing collides on the unique txnId index.
        stubCreateOfflineSyncDedup();
        stubCreateOfflineSyncLogAndQueue();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(
                householdWithMemberPayload("hh-291", "txn-shared", "m-853", "txn-m-853"),
                householdWithMemberPayload("hh-292", "txn-shared", "m-852", "txn-m-852")));

        offlineSyncService.createOfflineSync(request);

        List<OfflineSync> ingested = capturedSaveAllRows(Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        assertEquals(1, ingested.size());
        assertEquals("hh-291", ingested.get(0).getReferenceId());
        assertEquals("txn-shared", ingested.get(0).getTxnId());
        List<OfflineSync> ledgers = capturedSaveAllRows(Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        assertEquals(1, ledgers.size());
        assertEquals("txn-m-853", ledgers.get(0).getTxnId());

        List<OfflineSync> failedHouseholds = capturedSaveAllRows(Constants.HOUSEHOLD, Constants.FAILED);
        assertEquals(1, failedHouseholds.size());
        assertEquals("hh-292", failedHouseholds.get(0).getReferenceId());
        assertNull(failedHouseholds.get(0).getTxnId());
        assertTrue(failedHouseholds.get(0).getErrorMessage().contains("Duplicate txnId txn-shared"));
        assertTrue(failedHouseholds.get(0).getErrorMessage().contains("referenceId=hh-291"));
        List<OfflineSync> failedMembers = capturedSaveAllRows(Constants.HOUSEHOLD_MEMBER, Constants.FAILED);
        assertEquals(1, failedMembers.size());
        assertEquals("m-852", failedMembers.get(0).getReferenceId());
        assertNull(failedMembers.get(0).getTxnId());
        assertTrue(failedMembers.get(0).getErrorMessage().startsWith("Household rejected: Duplicate txnId"));

        verify(offlineSyncRepository, never()).saveAndFlush(any());
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    void createOfflineSyncSameHouseholdRepeatedWithinRequestIngestedOnce() throws JsonProcessingException {
        // Same txnId + same referenceId twice in one request → same record sent twice: ingested once, and
        // the repeat (with its nested member) is dropped without a FAILED row.
        stubCreateOfflineSyncDedup();
        stubCreateOfflineSyncLogAndQueue();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(
                householdWithMemberPayload("hh-1", "txn-hh-1", "m-1", "txn-m-1"),
                householdWithMemberPayload("hh-1", "txn-hh-1", "m-1", "txn-m-1")));

        offlineSyncService.createOfflineSync(request);

        List<OfflineSync> households = capturedSaveAllRows(Constants.HOUSEHOLD);
        assertEquals(1, households.size());
        assertEquals("txn-hh-1", households.get(0).getTxnId());
        List<OfflineSync> members = capturedSaveAllRows(Constants.HOUSEHOLD_MEMBER);
        assertEquals(1, members.size());
        assertEquals("txn-m-1", members.get(0).getTxnId());
        assertEquals(Constants.IN_PROGRESS, members.get(0).getStatus());
    }

    @Test
    @SuppressWarnings("unchecked")
    void createOfflineSyncDuplicateNestedMemberTxnIdFailsSecondMember() throws JsonProcessingException {
        // Two different nested members sharing a txnId → the household keeps only the first; the second
        // becomes a FAILED member row.
        stubCreateOfflineSyncDedup();
        stubCreateOfflineSyncLogAndQueue();
        Map<String, Object> household = householdWithMemberPayload("hh-1", "txn-hh-1", "m-1", "txn-m-shared");
        HouseholdMemberDTO secondMember = TestDataProvider.getHouseHoldMember();
        secondMember.setReferenceId("m-2");
        secondMember.setTxnId("txn-m-shared");
        ((List<Map<String, Object>>) household.get(Constants.HOUSEHOLD_MEMBERS))
                .add(TestDataProvider.convertToHashMap(secondMember));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(household));

        offlineSyncService.createOfflineSync(request);

        List<OfflineSync> households = capturedSaveAllRows(Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        assertEquals(1, households.size());
        List<Map<String, Object>> members =
                (List<Map<String, Object>>) households.get(0).getRequestData().get(Constants.HOUSEHOLD_MEMBERS);
        assertEquals(1, members.size());
        assertEquals("m-1", members.get(0).get(Constants.REFERENCE_ID));
        List<OfflineSync> ledgers = capturedSaveAllRows(Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        assertEquals(1, ledgers.size());
        assertEquals("m-1", ledgers.get(0).getReferenceId());
        List<OfflineSync> failed = capturedSaveAllRows(Constants.HOUSEHOLD_MEMBER, Constants.FAILED);
        assertEquals(1, failed.size());
        assertEquals("m-2", failed.get(0).getReferenceId());
        assertNull(failed.get(0).getTxnId());
    }

    @Test
    void createOfflineSyncTopLevelMemberReusingHouseholdTxnIdFails() throws JsonProcessingException {
        // txnIds are unique across types: a top-level member reusing a household's txnId (even with the same
        // referenceId string) is a different record and must fail, not be dropped as "the same record".
        stubCreateOfflineSyncDedup();
        stubCreateOfflineSyncLogAndQueue();
        HouseholdMemberDTO memberDTO = TestDataProvider.getHouseHoldMember();
        memberDTO.setReferenceId("ref-1");
        memberDTO.setTxnId("txn-shared");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("ref-1", "txn-shared")));
        request.put(Constants.HOUSEHOLD_MEMBERS, List.of(TestDataProvider.convertToHashMap(memberDTO)));

        offlineSyncService.createOfflineSync(request);

        assertEquals(1, capturedSaveAllRows(Constants.HOUSEHOLD, Constants.IN_PROGRESS).size());
        assertTrue(capturedSaveAllRows(Constants.HOUSEHOLD_MEMBER_MAP).isEmpty());
        assertTrue(capturedSaveAllRows(Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS).isEmpty());
        List<OfflineSync> failed = capturedSaveAllRows(Constants.HOUSEHOLD_MEMBER, Constants.FAILED);
        assertEquals(1, failed.size());
        assertTrue(failed.get(0).getErrorMessage().contains("already used by Household referenceId=ref-1"));
    }

    @Test
    void createOfflineSyncDuplicateFollowUpTxnIdFailsSecondFollowUp() throws JsonProcessingException {
        // Follow-ups share the same in-request dedup: the second follow-up reusing a txnId becomes a FAILED
        // FollowUp row and is left out of the queued map row.
        stubCreateOfflineSyncDedup();
        stubCreateOfflineSyncLogAndQueue();
        Map<String, Object> firstFollowUp = TestDataProvider.convertToHashMap(TestDataProvider.getFollowUp());
        firstFollowUp.put(Constants.TXN_ID, "txn-fu");
        firstFollowUp.put(Constants.REFERENCE_ID, "fu-1");
        Map<String, Object> secondFollowUp = TestDataProvider.convertToHashMap(TestDataProvider.getFollowUp());
        secondFollowUp.put(Constants.TXN_ID, "txn-fu");
        secondFollowUp.put(Constants.REFERENCE_ID, "fu-2");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.FOLLOW_UPS, new ArrayList<>(List.of(firstFollowUp, secondFollowUp)));
        request.put(Constants.ASSESSMENTS, new ArrayList<>());

        offlineSyncService.createOfflineSync(request);

        List<OfflineSync> ledgers = capturedSaveAllRows(Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        assertEquals(1, ledgers.size());
        assertEquals("fu-1", ledgers.get(0).getReferenceId());
        List<OfflineSync> failed = capturedSaveAllRows(Constants.FOLLOW_UP, Constants.FAILED);
        assertEquals(1, failed.size());
        assertEquals("fu-2", failed.get(0).getReferenceId());
        List<OfflineSync> mapRows = capturedSaveAllRows(Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP);
        assertEquals(1, mapRows.size());
        assertEquals(1, ((List<?>) mapRows.get(0).getRequestData().get(Constants.FOLLOW_UPS)).size());
    }

    @Test
    void createOfflineSyncSkippedHouseholdLeavesNoOrphanLedgerAndRetriesWithFreshIds() throws JsonProcessingException {
        // UHIS-2697: batch insert collides (e.g. a concurrent request claimed the txnId) → per-row fallback.
        // Rows must be retried with the rolled-back ids cleared, and the skipped household's member must
        // not get a ledger row (it would stay InProgress forever).
        stubCreateOfflineSyncDedup();
        stubCreateOfflineSyncLogAndQueue();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(
                householdWithMemberPayload("hh-ok", "txn-hh-ok", "m-ok", "txn-m-ok"),
                householdWithMemberPayload("hh-taken", "txn-hh-taken", "m-lost", "txn-m-lost")));
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> {
            List<OfflineSync> rows = invocation.getArgument(0);
            if (rows.stream().anyMatch(os -> Constants.HOUSEHOLD.equals(os.getType()))) {
                long id = 100L;
                for (OfflineSync row : rows) {
                    row.setId(id++);
                }
                throw new DataIntegrityViolationException("idx_offline_sync_txn_id_unique");
            }
            return rows;
        });
        List<Long> idsAtRetry = new ArrayList<>();
        when(offlineSyncRepository.saveAndFlush(any(OfflineSync.class))).thenAnswer(invocation -> {
            OfflineSync row = invocation.getArgument(0);
            idsAtRetry.add(row.getId());
            if ("txn-hh-taken".equals(row.getTxnId())) {
                throw new DataIntegrityViolationException("idx_offline_sync_txn_id_unique");
            }
            row.setId(200L);
            return row;
        });

        offlineSyncService.createOfflineSync(request);

        assertEquals(2, idsAtRetry.size());
        assertTrue(idsAtRetry.stream().allMatch(java.util.Objects::isNull));
        List<OfflineSync> ledgers = capturedSaveAllRows(Constants.HOUSEHOLD_MEMBER);
        assertEquals(1, ledgers.size());
        assertEquals("txn-m-ok", ledgers.get(0).getTxnId());
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    void createOfflineSyncWithHouseholdData() throws JsonProcessingException {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdDTO.getHouseholdMembers().get(Constants.ZERO));
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(householdObj));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID), householdObj,
                TestDataProvider.getFixedDate(), Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID),
                householdMemberObj, TestDataProvider.getFixedDate(), Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);

        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.convertValue(any(HouseholdDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(objectMapper.convertValue(any(HouseholdMemberDTO.class), any(TypeReference.class))).thenReturn(memberOfflineSync.getRequestData());
        when(objectMapper.writeValueAsString(any())).thenReturn(serializedHouseholdData);
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
        verify(offlineSyncRepository, atLeastOnce()).saveAll(any());
    }

    @Test
    void createOfflineSyncWithFollowUpData() throws JsonProcessingException {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> offlineRequestData = new HashMap<>();
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        Map<String, Object> followUpDTOObj = TestDataProvider.convertToHashMap(followUpDTO);
        List<Object> followupObjList = new ArrayList<>();
        followupObjList.add(followUpDTOObj);
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.FOLLOW_UPS, followupObjList);
        request.put(Constants.ASSESSMENTS, new ArrayList<>());
        offlineRequestData.put(Constants.FOLLOW_UPS, followupObjList);
        offlineRequestData.put(Constants.ASSESSMENTS, new ArrayList<>());
        offlineRequestData.put(Constants.HOUSEHOLD_MEMBER_ID, TestConstants.ONE);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID),
                offlineRequestData, null, Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP, Constants.IN_PROGRESS);
        offlineSync.setReferenceId(null);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);
        String serializedHouseholdData = TestDataProvider.serializeData(followUpDTO);
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdData);
        when(objectMapper.writeValueAsString(any(List.class))).thenReturn("[{\"payload\":\"{}\",\"headers\":{}}]");
        when(objectMapper.convertValue(any(FollowUpDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(any())).thenReturn(offlineSyncList);

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
    }

    @Test
    void createOfflineSyncWithHouseholdDataOnly() throws JsonProcessingException {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        householdDTO.setHouseholdMembers(null);
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(householdObj));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID), householdObj,
                TestDataProvider.getFixedDate(), Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.convertValue(any(HouseholdDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> invocation.getArgument(0));
        when(objectMapper.writeValueAsString(any())).thenReturn(serializedHouseholdData);
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
    }

    @Test
    void createOfflineSyncWithAppTypeNonCommunity() throws JsonProcessingException {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = TestDataProvider.getOfflineSyncObject();
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUpDTO();
        followUpDTO.getProvenance().setModifiedDate(new Date());
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID), householdObj,
                TestDataProvider.getFixedDate(), Constants.HOUSEHOLD, Constants.IN_PROGRESS);

        OfflineSyncLog offlineSyncLog = new OfflineSyncLog();
        offlineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(offlineSyncLog);
        when(objectMapper.convertValue(any(HouseholdDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(objectMapper.convertValue(any(HouseholdMemberDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> invocation.getArgument(0));
        when(objectMapper.writeValueAsString(any())).thenReturn(serializedHouseholdData);
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
    }

    @Test
    void processBatchRequest() throws JsonProcessingException {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdDTO.getHouseholdMembers().get(Constants.ZERO));

        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        request.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        request.put(Constants.REFERENCE_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLD_MEMBERS, List.of(householdMemberObj));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID), householdObj,
                TestDataProvider.getFixedDate(), Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID),
                householdMemberObj, TestDataProvider.getFixedDate(), Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync);
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.convertValue(any(HouseholdDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(objectMapper.convertValue(any(HouseholdMemberDTO.class), any(TypeReference.class))).thenReturn(memberOfflineSync.getRequestData());
        when(offlineSyncRepository.saveAll(any())).thenReturn(offlineSyncList);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdData);
        when(objectMapper.writeValueAsString(any(List.class))).thenReturn("[{\"payload\":\"{}\",\"headers\":{}}]");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
    }

    @Test
    void processBatchRequest_logsTraceWhenMqTraceEnabled() throws JsonProcessingException {
        //given
        stubCreateOfflineSyncDedup();
        ReflectionTestUtils.setField(offlineSyncService, "mqTraceEnabled", true);
        ReflectionTestUtils.setField(offlineSyncService, "instanceId", TestConstants.CLIENT);
        Map<String, Object> request = new HashMap<>();
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdDTO.getHouseholdMembers().get(Constants.ZERO));

        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        request.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        request.put(Constants.REFERENCE_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLD_MEMBERS, List.of(householdMemberObj));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID), householdObj,
                TestDataProvider.getFixedDate(), Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID),
                householdMemberObj, TestDataProvider.getFixedDate(), Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync,
                offlineSync);
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.convertValue(any(HouseholdDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(objectMapper.convertValue(any(HouseholdMemberDTO.class), any(TypeReference.class))).thenReturn(memberOfflineSync.getRequestData());
        when(offlineSyncRepository.saveAll(any())).thenReturn(offlineSyncList);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdData);
        when(objectMapper.writeValueAsString(any(List.class))).thenReturn("[{\"payload\":\"{}\",\"headers\":{}}]");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    void createOfflineSyncWithMemberOnly() throws JsonProcessingException {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> offlineRequestData = new HashMap<>();
        HouseholdMemberDTO householdMemberDTO = TestDataProvider.getHouseHoldMember();
        String serializedHouseholdMemberData = TestDataProvider.serializeData(householdMemberDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdMemberDTO);
        List<Object> householdMemberObjList = new ArrayList<>();
        householdMemberObjList.add(householdMemberObj);
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLD_MEMBERS, List.of(householdMemberObj));
        offlineRequestData.put(Constants.HOUSEHOLD_ID, TestConstants.ONE);
        offlineRequestData.put(Constants.HOUSEHOLD_MEMBERS, householdMemberObjList);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID), offlineRequestData,
                null, Constants.HOUSEHOLD_MEMBER_MAP, Constants.IN_PROGRESS);
        offlineSync.setReferenceId(null);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.convertValue(any(HouseholdMemberDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(any())).thenReturn(offlineSyncList);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdMemberData);
        when(objectMapper.writeValueAsString(any(List.class))).thenReturn("[{\"payload\":\"{}\",\"headers\":{}}]");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    void createOfflineSyncWithAssessmentData() throws JsonProcessingException {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> offlineRequestData = new HashMap<>();
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        List<Object> assessmentObjList = new ArrayList<>();
        assessmentObjList.add(assessmentObj);
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.ASSESSMENTS, assessmentObjList);
        request.put(Constants.FOLLOW_UPS, new ArrayList<>());
        offlineRequestData.put(Constants.ASSESSMENTS, assessmentObjList);
        offlineRequestData.put(Constants.FOLLOW_UPS, new ArrayList<>());
        offlineRequestData.put(Constants.HOUSEHOLD_MEMBER_ID, TestConstants.ONE);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID),
                offlineRequestData, null, Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP, Constants.IN_PROGRESS);
        offlineSync.setReferenceId(null);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.convertValue(any(AssessmentDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(any())).thenReturn(offlineSyncList);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedAssessmentData);
        when(objectMapper.writeValueAsString(any(List.class))).thenReturn("[{\"payload\":\"{}\",\"headers\":{}}]");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    void createOfflineSyncWithMultipleHouseholdData() throws JsonProcessingException {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        householdDTO.setHouseholdMembers(null);
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, Collections.nCopies(Constants.TWELVE, householdObj));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync((String) request.get(Constants.REQUEST_ID), householdObj,
                TestDataProvider.getFixedDate(), Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.convertValue(any(HouseholdDTO.class), any(TypeReference.class))).thenReturn(offlineSync.getRequestData());
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> invocation.getArgument(0));
        when(objectMapper.writeValueAsString(any())).thenReturn(serializedHouseholdData);
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

        //then
        offlineSyncService.createOfflineSync(request);
        verify(offlineSyncLogRepository, times(2)).save(any(OfflineSyncLog.class));
    }

    @Test
    void createOfflineSyncWithException() {
        //given
        stubCreateOfflineSyncDedup();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, null);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(request));

        //when
        when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);

        //then
        ServicesException exception = assertThrows(ServicesException.class, () -> offlineSyncService.createOfflineSync(request));
        assertEquals("Error while fetching the concurrent data.", exception.getMessage());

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
        assertEquals(accessToken, bearerTokenResponse);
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
        assertEquals(bearerToken, bearerTokenResponse);
    }

    /**
     * A fresh JSON cache entry (bearer token + an assertion minted within the reuse window) must be
     * served straight from Redis - no re-login, no re-mint - since that is the whole point of
     * caching the assertion alongside the token: every RabbitMQ message no longer needs its own
     * round trip to auth-service.
     */
    @Test
    void getAccessToken_freshJsonCacheEntry_reusesTokenAndAssertionWithoutCallingAuthService() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String cachedJson = "{\"bearerToken\":\"" + TestConstants.ACCESS_TOKEN + "\"}";
        JobUserAuthCacheDTO cachedAuth = new JobUserAuthCacheDTO(TestConstants.ACCESS_TOKEN,
                TestConstants.INTERNAL_ASSERTION, System.currentTimeMillis());

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(cachedJson);
        when(objectMapper.readValue(cachedJson, JobUserAuthCacheDTO.class)).thenReturn(cachedAuth);

        //then
        String bearerTokenResponse = offlineSyncService.getAccessToken();
        assertEquals(TestConstants.ACCESS_TOKEN, bearerTokenResponse);
        assertEquals(TestConstants.INTERNAL_ASSERTION, InternalAssertionContextHolder.get());
        verify(authServiceApiInterface, never()).login(any(), anyString());
        verify(authServiceApiInterface, never()).validateToken(anyString(), anyString(), any());
    }

    /**
     * A JSON cache entry whose assertion has aged past the reuse window must mint a replacement
     * assertion against the still-cached bearer token (no re-login), and the refresh must preserve
     * whatever TTL the Redis entry already had left rather than resetting it.
     */
    @Test
    void getAccessToken_staleAssertionInJsonCache_refreshesAssertionOnlyPreservingTtl() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        long staleMintedAt = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(2);
        String cachedJson = "{\"bearerToken\":\"" + TestConstants.ACCESS_TOKEN + "\",\"stale\":true}";
        JobUserAuthCacheDTO cachedAuth = new JobUserAuthCacheDTO(TestConstants.ACCESS_TOKEN, "old-assertion", staleMintedAt);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(cachedJson);
        when(objectMapper.readValue(cachedJson, JobUserAuthCacheDTO.class)).thenReturn(cachedAuth);
        when(redisTemplate.getExpire(TestConstants.USERNAME, TimeUnit.SECONDS)).thenReturn(3600L);

        //then
        String bearerTokenResponse = offlineSyncService.getAccessToken();
        assertEquals(TestConstants.ACCESS_TOKEN, bearerTokenResponse);
        assertEquals(TestConstants.INTERNAL_ASSERTION, InternalAssertionContextHolder.get());
        verify(authServiceApiInterface, never()).login(any(), anyString());
        verify(authServiceApiInterface).validateToken(TestConstants.ACCESS_TOKEN, Constants.CLIENT, null);
        verify(redisTemplate).expire(TestConstants.USERNAME, 3600L, TimeUnit.SECONDS);
    }

    /**
     * When Redis can't report a remaining TTL for the assertion-only refresh (e.g. the key expired
     * between the read and the {@code getExpire} call), the refresh must fall back to the same TTL
     * a full login would use rather than caching the pair with no expiry at all.
     */
    @Test
    void getAccessToken_staleAssertionInJsonCache_fallsBackToDefaultTtlWhenExpireUnknown() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        long staleMintedAt = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(2);
        String cachedJson = "{\"bearerToken\":\"" + TestConstants.ACCESS_TOKEN + "\",\"stale\":true}";
        JobUserAuthCacheDTO cachedAuth = new JobUserAuthCacheDTO(TestConstants.ACCESS_TOKEN, "old-assertion", staleMintedAt);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(cachedJson);
        when(objectMapper.readValue(cachedJson, JobUserAuthCacheDTO.class)).thenReturn(cachedAuth);
        when(redisTemplate.getExpire(TestConstants.USERNAME, TimeUnit.SECONDS)).thenReturn(null);

        //then
        String bearerTokenResponse = offlineSyncService.getAccessToken();
        assertEquals(TestConstants.ACCESS_TOKEN, bearerTokenResponse);
        verify(redisTemplate).expire(TestConstants.USERNAME,
                com.mdtlabs.coreplatform.commonservice.common.Constants.AUTH_TOKEN_EXPIRY_MINUTES - Constants.TEN,
                TimeUnit.MINUTES);
    }

    /**
     * A corrupted/unparseable JSON cache entry must be treated as a full miss (re-login + re-mint) -
     * not propagated as an exception out of {@code getAccessToken()}.
     */
    @Test
    void getAccessToken_corruptJsonCacheEntry_treatedAsMissAndReMinted() throws JsonProcessingException {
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
        String corruptJson = "{\"bearerToken\":";

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(corruptJson);
        when(objectMapper.readValue(corruptJson, JobUserAuthCacheDTO.class)).thenThrow(mock(JsonProcessingException.class));
        when(authServiceApiInterface.login(requestData, Constants.CLIENT)).thenReturn(response);

        //then
        String bearerTokenResponse = offlineSyncService.getAccessToken();
        assertEquals(accessToken, bearerTokenResponse);
        verify(authServiceApiInterface).login(requestData, Constants.CLIENT);
    }

    @Test
    void getAccessToken_cacheMiss_mintsAndPopulatesInternalAssertion() {
        //given
        String accessToken = TestConstants.ACCESS_TOKEN;
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.ENCRYPTED_PASSWORD_KEY, TestConstants.ENCRYPTED_PASSWORD);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        LinkedMultiValueMap<String, String> requestData = new LinkedMultiValueMap<>();
        requestData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.USERNAME, TestConstants.USERNAME);
        requestData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.PASSWORD, TestConstants.ENCRYPTED_PASSWORD);
        MultiValueMap<String, String> responseHeaders = new LinkedMultiValueMap<>();
        responseHeaders.add(HttpHeaders.AUTHORIZATION, accessToken);
        responseHeaders.add(com.mdtlabs.coreplatform.commonservice.common.Constants.HEADER_INTERNAL_ASSERTION,
                TestConstants.INTERNAL_ASSERTION);
        ResponseEntity<String> response = new ResponseEntity<>(TestConstants.HASH_STRING, responseHeaders, HttpStatus.OK);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(null);
        when(authServiceApiInterface.login(requestData, Constants.CLIENT)).thenReturn(response);
        String bearerTokenResponse = offlineSyncService.getAccessToken();

        //then: the freshly-minted token is paired with the assertion auth-service's login response
        //already minted for it - read straight off that response's header, with no second call to
        //auth-service - and it lands on the holder FeignConfig's interceptor reads from.
        assertEquals(accessToken, bearerTokenResponse);
        assertEquals(TestConstants.INTERNAL_ASSERTION, InternalAssertionContextHolder.get());
        verify(authServiceApiInterface, never()).validateToken(anyString(), anyString(), any());
    }

    /**
     * A legacy bare-token cache entry (left over from before assertion caching was added) has no
     * cached assertion, so it must mint one against the still-cached token - but never re-login,
     * since the token itself is still good.
     */
    @Test
    void getAccessToken_legacyBareTokenCacheHit_mintsAssertionWithoutReLogin() {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(TestConstants.ACCESS_TOKEN);
        String bearerTokenResponse = offlineSyncService.getAccessToken();

        //then
        assertEquals(TestConstants.ACCESS_TOKEN, bearerTokenResponse);
        assertEquals(TestConstants.INTERNAL_ASSERTION, InternalAssertionContextHolder.get());
        verify(authServiceApiInterface, never()).login(any(), anyString());
        verify(authServiceApiInterface).validateToken(TestConstants.ACCESS_TOKEN, Constants.CLIENT, null);
    }

    @Test
    void getAccessToken_assertionMintingFails_stillReturnsBearerTokenWithoutInternalAssertion() {
        //given: auth-service's login response carries no X-Internal-Assertion header (e.g. minting
        //failed on its end, or the private key isn't configured) - the login response is the sole
        //source of the assertion for a full cache miss, so a missing header must never block login.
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

        //then: a missing assertion never blocks login - JOB_USER's Feign calls just fall back to
        //full legacy auth on the receiving end, exactly as before this change.
        assertEquals(accessToken, bearerTokenResponse);
        assertNull(InternalAssertionContextHolder.get());
    }

    @Test
void processRequestQueue_clearsInternalAssertionContextHolderAfterProcessing() {
    //given: HOUSEHOLD_MEMBER_LINK is a deprecated type (removed in UHIS-2079) that fails out
    //without touching the message body, making it a lightweight path for exercising the
    //context-holder-clearing behavior below.
    Map<String, Object> requestDataMap = new HashMap<>();
    OfflineSync offlineSync = TestDataProvider.getOfflineSync(
            TestConstants.REQUEST_ID,
            requestDataMap,
            null,
            Constants.HOUSEHOLD_MEMBER_LINK,
            Constants.IN_PROGRESS
    );
    MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());

    //when
    when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId()))
            .thenReturn(offlineSync);

    //then
    offlineSyncService.processRequestQueue(TestConstants.HASH_STRING, messageHeaders);

    assertNull(InternalAssertionContextHolder.get());
    assertEquals(Constants.FAILED, offlineSync.getStatus());
}

    @Test
    void processDataWithNoMatchingInput() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        Map<String, Object> obj = TestDataProvider.convertToHashMap(new HashMap<>());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, obj, null, Constants.TYPE, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);

        //then
        offlineSyncService.processRequestQueue(serializedData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processRequestQueue_logsTraceOnCompletionWhenMqTraceEnabled() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, "mqTraceEnabled", true);
        ReflectionTestUtils.setField(offlineSyncService, "instanceId", TestConstants.CLIENT);
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        Map<String, Object> obj = TestDataProvider.convertToHashMap(new HashMap<>());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, obj, null, Constants.TYPE, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);

        //then
        offlineSyncService.processRequestQueue(serializedData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processRequestQueue_logsOneInfoOutcomeLinePerMessage() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        Map<String, Object> obj = TestDataProvider.convertToHashMap(new HashMap<>());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, obj, null, Constants.TYPE, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);

        //when
        try (MockedStatic<com.mdtlabs.coreplatform.commonservice.common.logger.Logger> log =
                     mockStatic(com.mdtlabs.coreplatform.commonservice.common.logger.Logger.class)) {
            offlineSyncService.processRequestQueue(serializedData, messageHeaders);

            //then: UHIS-3149 - one INFO outcome line; the per-message "Processing request queue" line is DEBUG.
            log.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger.logInfo(argThat((String m) ->
                    m != null && m.startsWith("Processed request queue id=" + offlineSync.getId())
                            && m.contains(" type=" + Constants.TYPE) && m.contains(" status=")
                            && m.contains(" retry=") && m.contains(" durationMs="))));
            log.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger.logDebug(argThat((String m) ->
                    m != null && m.startsWith("Processing request queue - "))));
            log.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger.logInfo(argThat((String m) ->
                    m != null && m.startsWith("Processing request queue - "))), never());
        }
    }

    @Test
    void processRequestQueue_rowNotFound_logsErrorAndReturnsWithoutProcessing() {
        //given
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(TestConstants.ONE);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(TestConstants.ONE)).thenReturn(null);

        //then
        offlineSyncService.processRequestQueue(TestConstants.EXCEPTION, messageHeaders);
        verify(offlineSyncRepository, never()).save(any());
    }

    @Test
    void processHouseholdCreateData() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdDTO.getHouseholdMembers().get(Constants.ZERO));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, null, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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


    /**
     * A row claimed by a manual retry carries a non-zero manualRetryCount into the replay. Nothing on the
     * success path resets it, so the row that ends Success still records that a human had to step in - which is
     * the whole point of keeping the count separate from retryAttempts.
     */
    @Test
    void manualRetryCountSurvivesToSuccess() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        Map<String, Object> householdMemberObj = TestDataProvider.convertToHashMap(householdDTO.getHouseholdMembers().get(Constants.ZERO));
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        // what claimForRetry leaves behind: the automatic budget reset, the manual retries counted
        offlineSync.setRetryAttempts(TestConstants.INT_ZERO);
        offlineSync.setManualRetryCount(2);
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, null, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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

        assertEquals(Constants.SUCCESS, offlineSync.getStatus());
        assertEquals(2, offlineSync.getManualRetryCount());
        verify(offlineSyncRepository, atLeastOnce()).save(argThat(saved -> saved.getManualRetryCount() == 2));
    }

    @Test
    void processHouseholdCreateDataWithFirstRetry() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    /**
     * UHIS-2102: a household member with no dateOfBirth must be rejected as a terminal failure
     * (not retried like a transient Feign error), and the error must name the offending member so
     * it can be triaged. Validation now runs before {@code getAccessToken()}, so no token/Redis
     * stubbing is needed here - reaching {@code createHouseHold} at all would mean validation was
     * skipped.
     */
    @Test
    void processHouseholdCreateDataWithMissingMemberDateOfBirthFailsWithoutRetry() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        HouseholdMemberDTO member = householdDTO.getHouseholdMembers().get(Constants.ZERO);
        member.setDateOfBirth(null);
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);

        assertEquals(Constants.FAILED, offlineSync.getStatus());
        assertTrue(offlineSync.getErrorMessage().contains(member.getReferenceId()));
        assertEquals(0, offlineSync.getRetryAttempts());
        verify(spiceServiceApiInterface, never()).createHouseHold(any(), any(), any());
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
    }

    /**
     * UHIS-2324: builds a real {@link FeignException.FeignClientException} the same way Feign's
     * default {@code ErrorDecoder} would (via {@link FeignException#errorStatus}), so tests exercise
     * the actual message/body Feign produces rather than a bare Mockito stub of the exception class.
     */
    private FeignException buildFeignClientException(int status, String url, String body) {
        feign.Request request = feign.Request.create(feign.Request.HttpMethod.POST, url, Collections.emptyMap(),
                feign.Request.Body.empty(), null);
        feign.Response.Builder responseBuilder = feign.Response.builder()
                .status(status)
                .reason("error")
                .headers(Collections.emptyMap())
                .request(request);
        feign.Response response = (body == null ? responseBuilder.body(new byte[0]) : responseBuilder.body(body, java.nio.charset.StandardCharsets.UTF_8))
                .build();
        return FeignException.errorStatus("SpiceServiceApiInterface#createHouseHold(String,String,HouseholdDTO)", response);
    }

    @Test
    void processRequestQueue_feignClientException_emptyBody_errorMessageHasStatusAndUrl() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        FeignException emptyBodyException = buildFeignClientException(401, "http://auth-service:8089/authenticate", null);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenThrow(emptyBodyException);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        assertTrue(StringUtils.isNotBlank(offlineSync.getErrorMessage()));
        assertTrue(offlineSync.getErrorMessage().contains("401"));
        assertTrue(offlineSync.getErrorMessage().contains("http://auth-service:8089/authenticate"));
    }

    @Test
    void processRequestQueue_feignClientException_withBody_errorMessageIsRawBody() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        String responseBody = "{\"message\":\"Token expired\"}";
        FeignException withBodyException = buildFeignClientException(409, "http://spice-service/household", responseBody);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenThrow(withBodyException);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        assertEquals(responseBody, offlineSync.getErrorMessage());
    }

    /**
     * UHIS-3620: a 5xx {@link FeignException.FeignServerException} now goes through the same
     * status/url fallback as a 4xx {@code FeignClientException} for an empty body, instead of
     * only {@code e.getMessage()}. {@link #buildFeignClientException} is status-agnostic -
     * {@code FeignException.errorStatus} itself dispatches 500 to a {@code FeignServerException}.
     */
    @Test
    void processRequestQueue_feignServerException_emptyBody_errorMessageHasStatusAndUrl() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        FeignException emptyBodyException = buildFeignClientException(503, "http://spice-service:8087/household/create-member", null);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenThrow(emptyBodyException);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        assertTrue(StringUtils.isNotBlank(offlineSync.getErrorMessage()));
        assertTrue(offlineSync.getErrorMessage().contains("503"));
        assertTrue(offlineSync.getErrorMessage().contains("http://spice-service:8087/household/create-member"));
    }

    /**
     * UHIS-3620: the real incident this ticket is about - spice-service's 500 "Failed to write
     * request" - is now captured via {@code contentUTF8()} the same way a 4xx body already was,
     * behind the same {@code [status] during [method] to [url]:} prefix Feign's own message uses.
     */
    @Test
    void processRequestQueue_feignServerException_withBody_errorMessageIsPrefixedBody() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        String responseBody = "Failed to write request";
        FeignException withBodyException = buildFeignClientException(500, "http://spice-service:8087/household/create-member", responseBody);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenThrow(withBodyException);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        assertEquals("[500] during [POST] to [http://spice-service:8087/household/create-member]: "
                + responseBody, offlineSync.getErrorMessage());
    }

    /**
     * UHIS-3620: Feign's own message builder ({@code FeignException}'s internal
     * {@code FeignExceptionMessageBuilder}) truncates the embedded body to 400 bytes - going
     * straight to {@code contentUTF8()} keeps the full body for a longer spice error response
     * instead of a cut-off preview.
     */
    @Test
    void processRequestQueue_feignServerException_bodyLongerThan400Bytes_errorMessageIsNotTruncated() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        String longResponseBody = "{\"message\":\"" + "x".repeat(500) + "\"}";
        FeignException withBodyException = buildFeignClientException(500, "http://spice-service:8087/household/create-member", longResponseBody);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenThrow(withBodyException);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        assertTrue(offlineSync.getErrorMessage().contains(longResponseBody));
        assertTrue(offlineSync.getErrorMessage().startsWith("[500] during"));
    }

    /**
     * UHIS-3620 code review: a downstream service mid-deploy/Flyway-migration can return the
     * gateway's own multi-KB HTML "service unavailable" page as the 5xx body instead of a small
     * JSON message - this must be capped rather than stored/returned/logged in full.
     */
    @Test
    void processRequestQueue_feignServerException_bodyOverCap_errorMessageIsTruncatedWithMarker() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        String hugeHtmlBody = "<html><body>Service Unavailable" + "x".repeat(5000) + "</body></html>";
        FeignException withBodyException = buildFeignClientException(503, "http://spice-service:8087/household/create-member", hugeHtmlBody);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenThrow(withBodyException);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        String errorMessage = offlineSync.getErrorMessage();
        String prefix = "[503] during [POST] to [http://spice-service:8087/household/create-member]: ";
        String uncapped = prefix + hugeHtmlBody;
        assertEquals(uncapped.substring(0, 4000) + "... (truncated, " + uncapped.length() + " chars total)",
                errorMessage);
        assertTrue(errorMessage.length() < uncapped.length());
        assertEquals(FailedSyncClassifier.Category.TRANSIENT, FailedSyncClassifier.classify(errorMessage));
    }

    /**
     * UHIS-3620 code review regression guard: a 502/503/504 with a non-blank body must keep
     * classifying as {@link FailedSyncClassifier.Category#TRANSIENT} (auto-retry eligible), not
     * silently fall to {@code UNKNOWN} just because its body is no longer blank. Before this fix,
     * returning {@code contentUTF8()} alone for a non-blank 5xx body dropped the
     * {@code [50[234]] during} prefix that {@link FailedSyncClassifier#classify} matches on.
     */
    @Test
    void processRequestQueue_feignServerException_503WithBody_stillClassifiesAsTransient() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        String gatewayBody = "{\"errorCode\":503,\"message\":\"spice-service unavailable\"}";
        FeignException withBodyException = buildFeignClientException(503, "http://spice-service:8087/household/create-member", gatewayBody);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenThrow(withBodyException);

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        assertEquals(FailedSyncClassifier.Category.TRANSIENT,
                FailedSyncClassifier.classify(offlineSync.getErrorMessage()));
    }

    @Test
    void processRequestQueue_nonFeignException_nullMessage_errorMessageFallsBackToToString() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO))
                .thenThrow(new IllegalStateException());

        //then
        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
        assertTrue(StringUtils.isNotBlank(offlineSync.getErrorMessage()));
        assertTrue(offlineSync.getErrorMessage().contains("IllegalStateException"));
    }

    @Test
    void processRequestQueue_feignClientException_logsThrowableForApm() throws JsonProcessingException {
        //given
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        Map<String, Object> householdObj = TestDataProvider.convertToHashMap(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        FeignException emptyBodyException = buildFeignClientException(401, "http://auth-service:8089/authenticate", null);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO)).thenThrow(emptyBodyException);

        //then
        try (MockedStatic<com.mdtlabs.coreplatform.commonservice.common.logger.Logger> logger =
                     mockStatic(com.mdtlabs.coreplatform.commonservice.common.logger.Logger.class)) {
            offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);
            logger.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger.logError(anyString(), eq(emptyBodyException)));
        }
    }

    @Test
    void processRequestQueue_storesSpiceBodyWhenTheCircuitBreakerWrapsTheClientError() throws JsonProcessingException {
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                TestDataProvider.convertToHashMap(householdDTO), null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String bearerToken = StringUtil.concatString(TestConstants.ACCESS_TOKEN);
        String spiceBody = "{\"message\":\"member missing\"}";

        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(TestConstants.ACCESS_TOKEN);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO))
                .thenThrow(spiceClientError("/household/create", spiceBody));

        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);

        assertEquals(spiceBody, offlineSync.getErrorMessage());
    }

    /**
     * UHIS-3620: mirrors {@code processRequestQueue_storesSpiceBodyWhenTheCircuitBreakerWrapsTheClientError}
     * for a 5xx cause - {@code findFeignException} walks the cause chain regardless of which
     * Feign exception subtype the circuit breaker wrapped.
     */
    @Test
    void processRequestQueue_storesSpiceBodyWhenTheCircuitBreakerWrapsTheServerError() throws JsonProcessingException {
        HouseholdDTO householdDTO = TestDataProvider.getHouseholdData();
        String serializedHouseholdData = TestDataProvider.serializeData(householdDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                TestDataProvider.convertToHashMap(householdDTO), null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String bearerToken = StringUtil.concatString(TestConstants.ACCESS_TOKEN);
        String spiceBody = "Failed to write request";

        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(TestConstants.ACCESS_TOKEN);
        when(objectMapper.readValue(serializedHouseholdData, HouseholdDTO.class)).thenReturn(householdDTO);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, householdDTO))
                .thenThrow(spiceServerError("/household/create-member", spiceBody));

        offlineSyncService.processRequestQueue(serializedHouseholdData, messageHeaders);

        assertEquals("[500] during [POST] to [http://spice-service/household/create-member]: " + spiceBody,
                offlineSync.getErrorMessage());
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
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        OfflineSync assessmentOfflineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, null, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        List<OfflineSync> assessmentOfflineSyncList = List.of(assessmentOfflineSync);
        OfflineSync memberOfflineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, null, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());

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
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdObj, null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, null, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, householdMemberObj, null, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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
        Date startTime = new Date();
        Date initialModifiedDate = new Date(startTime.getTime() + 10_000L);
        assessment.getEncounter().setStartTime(startTime);
        assessment.getEncounter().setEndTime(new Date(startTime.getTime() + 20_000L));
        assessment.getEncounter().setProvenance(TestDataProvider.getProvenance());
        assessment.getEncounter().getProvenance().setModifiedDate(initialModifiedDate);
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, null, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        AssessmentDTO assessmentResponse = TestDataProvider.getAssessmentData();
        assessmentResponse.setId(TestConstants.FHIR_ID);
        ResponseEntity<AssessmentDTO> response = new ResponseEntity<>(assessmentResponse, HttpStatus.OK);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedAssessmentData, AssessmentDTO.class)).thenReturn(assessment);
        when(spiceServiceApiInterface.createAssessment(eq(bearerToken), eq(Constants.CLIENT), any(AssessmentDTO.class))).thenReturn(response);

        //then
        ReflectionTestUtils.invokeMethod(offlineSyncService, "processAssessmentData", serializedAssessmentData, offlineSync);
        ArgumentCaptor<AssessmentDTO> assessmentCaptor = ArgumentCaptor.forClass(AssessmentDTO.class);
        verify(spiceServiceApiInterface).createAssessment(eq(bearerToken), eq(Constants.CLIENT), assessmentCaptor.capture());
        assertEquals(initialModifiedDate, assessmentCaptor.getValue().getEncounter().getProvenance().getModifiedDate());
    }

    @Test
    void processAssessmentDataUsesEndTimeWhenStartTimeIsNull() throws JsonProcessingException {
        //given
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        Date endTime = new Date();
        assessment.getEncounter().setStartTime(null);
        assessment.getEncounter().setEndTime(endTime);
        assessment.getEncounter().setProvenance(TestDataProvider.getProvenance());
        Date modifiedDate = new Date(endTime.getTime() + 10_000L);
        assessment.getEncounter().getProvenance().setModifiedDate(modifiedDate);
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, null, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        AssessmentDTO assessmentResponse = TestDataProvider.getAssessmentData();
        assessmentResponse.setId(TestConstants.FHIR_ID);
        ResponseEntity<AssessmentDTO> response = new ResponseEntity<>(assessmentResponse, HttpStatus.OK);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedAssessmentData, AssessmentDTO.class)).thenReturn(assessment);
        when(spiceServiceApiInterface.createAssessment(eq(bearerToken), eq(Constants.CLIENT), any(AssessmentDTO.class))).thenReturn(response);

        //then
        ReflectionTestUtils.invokeMethod(offlineSyncService, "processAssessmentData", serializedAssessmentData, offlineSync);
        ArgumentCaptor<AssessmentDTO> assessmentCaptor = ArgumentCaptor.forClass(AssessmentDTO.class);
        verify(spiceServiceApiInterface).createAssessment(eq(bearerToken), eq(Constants.CLIENT), assessmentCaptor.capture());
        assertEquals(modifiedDate, assessmentCaptor.getValue().getEncounter().getProvenance().getModifiedDate());
    }

    @Test
    void processHouseholdMemberData() throws JsonProcessingException {
        //given
        String data = TestDataProvider.serializeData(TestDataProvider.getHouseholdMemberMapDTO());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, null, null, Constants.HOUSEHOLD_MEMBER_MAP, Constants.IN_PROGRESS);
        offlineSync.setCreatedBy(TestConstants.ONE);
        offlineSync.setRetryAttempts(TestConstants.INT_ONE);
        HouseholdMemberMapDTO householdMemberMapDTO = TestDataProvider.getHouseholdMemberMapDTO();

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(TestConstants.ONE)).thenReturn(offlineSync);
        when(objectMapper.readValue(data, HouseholdMemberMapDTO.class)).thenReturn(householdMemberMapDTO);
        when(offlineSyncRepository.save(any())).thenReturn(offlineSync);

        //then
        offlineSyncService.processRequestQueue(data, TestDataProvider.getMessageHeader(offlineSync.getId()));

        verify(offlineSyncRepository).save(argThat(saved -> saved.getStatus().equals(Constants.SUCCESS)));
    }

    @Test
    void processMultipleFollowUps() throws JsonProcessingException {
        //given
        String data = TestDataProvider.serializeData(TestDataProvider.getHouseholdMemberMapDTO());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, null, null, Constants.HOUSEHOLD_MEMBER_MAP, Constants.IN_PROGRESS);
        offlineSync.setCreatedBy(TestConstants.ONE);
        Map<String, Object> offlineRequestData = new HashMap<>();
        offlineRequestData.put(Constants.FOLLOW_UPS, new ArrayList<>());
        offlineRequestData.put(Constants.HOUSEHOLD_MEMBER_ID, TestConstants.ONE);
        offlineSync.setRequestData(offlineRequestData);
        offlineSync.setRetryAttempts(TestConstants.INT_ONE);
        List<OfflineSync> offlineSyncs = Arrays.asList(offlineSync);
        HouseholdMemberMapDTO householdMemberMapDTO = TestDataProvider.getHouseholdMemberMapDTO();
        HouseholdMemberDTO householdMemberDTO = TestDataProvider.getHouseHoldMemberWithChildren();
        householdMemberDTO.setAssessments(Arrays.asList(TestDataProvider.getAssessmentData()));
        householdMemberDTO.getChildren().getFirst().setAssessments(Arrays.asList(TestDataProvider.getAssessmentData()));
        householdMemberDTO.getChildren().getFirst().getAssessments().getFirst().getEncounter().setProvenance(TestDataProvider.getProvenance());
        householdMemberDTO.getChildren().getFirst().getAssessments().getFirst().getEncounter().getProvenance().setModifiedDate(new Date());
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        ResponseEntity<HouseholdMemberDTO> response = new ResponseEntity<>(householdMemberDTO, HttpStatus.OK);
        response.getBody().setId(TestConstants.FHIR_ID);
        ResponseEntity<AssessmentDTO> assessmentDTOResponseEntity = new ResponseEntity<>(TestDataProvider.getAssessmentData(), HttpStatus.OK);
        assessmentDTOResponseEntity.getBody().setId(TestConstants.FHIR_ID);
        String serializedHouseholdMemberData = TestDataProvider.serializeData(householdMemberDTO);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(TestConstants.ONE)).thenReturn(offlineSync);
        when(objectMapper.readValue(data, HouseholdMemberMapDTO.class)).thenReturn(householdMemberMapDTO);
        when(offlineSyncRepository.save(any())).thenReturn(offlineSync);
        when(offlineSyncRepository.saveAll(any())).thenReturn(offlineSyncs);
        when(objectMapper.writeValueAsString(offlineSync.getRequestData())).thenReturn(serializedHouseholdMemberData);
        when(objectMapper.readValue(serializedHouseholdMemberData, HouseholdMemberDTO.class)).thenReturn(householdMemberDTO);
        getAccessToken();
        when(spiceServiceApiInterface.updateHouseHoldMember(bearerToken, Constants.CLIENT, householdMemberDTO)).thenReturn(response);
        getAccessTokenFromRedis();
        when(spiceServiceApiInterface.createHouseHoldMember(anyString(), anyString(), any())).thenReturn(response);
        when(spiceServiceApiInterface.createAssessment(anyString(), anyString(), any())).thenReturn(assessmentDTOResponseEntity);

        //then
        offlineSyncService.processRequestQueue(data, TestDataProvider.getMessageHeader(offlineSync.getId()));

        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processMemberAssessmentFollowUpData() throws JsonProcessingException {
        //given
        String data = TestDataProvider.serializeData(TestDataProvider.getMemberAssessmentFollowUpData());
        AssessmentDTO assessmentDTO = TestDataProvider.getAssessmentData();
        assessmentDTO.getEncounter().setProvenance(TestDataProvider.getProvenance());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, null, null, Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP, Constants.IN_PROGRESS);
        offlineSync.setCreatedBy(TestConstants.ONE);
        offlineSync.setUpdatedAt(new Date());
        offlineSync.setRetryAttempts(TestConstants.INT_ONE);
        FollowUpDTO followUpDTOTwo = TestDataProvider.getFollowUpDTO();
        followUpDTOTwo.setId(23L);
        followUpDTOTwo.setUpdatedAt(2L);
        List<FollowUpDTO> followUps = Arrays.asList(TestDataProvider.getFollowUp(), followUpDTOTwo);
        MemberAssessmentFollowupMapDTO memberAssessmentFollowupMap = new MemberAssessmentFollowupMapDTO();
        memberAssessmentFollowupMap.setAssessments(Arrays.asList(assessmentDTO, assessmentDTO));
        memberAssessmentFollowupMap.setFollowUps(followUps);
        memberAssessmentFollowupMap.setHouseholdMemberId(TestConstants.PATIENT_ID);
        HouseholdMemberMapDTO householdMemberMapDTO = TestDataProvider.getHouseholdMemberMapDTO();
        EncounterDetailsDTO encounterDetailsDTO = TestDataProvider.getEncounterDetailsDTO();
        encounterDetailsDTO.setProvenance(TestDataProvider.getProvenance());
        memberAssessmentFollowupMap.getAssessments().getFirst().setEncounter(encounterDetailsDTO);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        followUpDTO.setId(Long.valueOf(TestConstants.FHIR_ID));
        ResponseEntity<AssessmentDTO> assessmentResponse = new ResponseEntity<>(assessmentDTO, HttpStatus.OK);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(1L)).thenReturn(offlineSync);
        when(objectMapper.readValue(data, HouseholdMemberMapDTO.class)).thenReturn(householdMemberMapDTO);
        when(objectMapper.convertValue(followUps.getFirst(), FollowUpDTO.class)).thenReturn(followUps.getFirst());
        when(offlineSyncRepository.saveAll(any())).thenReturn(List.of(offlineSync));
        when(offlineSyncRepository.saveAll(any())).thenReturn(List.of(offlineSync));
        when(objectMapper.writeValueAsString(any())).thenReturn(data);
        when(offlineSyncRepository.save(offlineSync)).thenReturn(offlineSync);
        when(objectMapper.readValue(anyString(), ArgumentMatchers.eq(MemberAssessmentFollowupMapDTO.class))).thenReturn(memberAssessmentFollowupMap);
        when(objectMapper.readValue(anyString(), ArgumentMatchers.eq(FollowUpDTO.class))).thenReturn(followUpDTO);
        when(offlineSyncRepository.save(offlineSync)).thenReturn(offlineSync);
        getAccessToken();
        getAccessToken();
        getAccessToken();
        when(objectMapper.readValue(anyString(), ArgumentMatchers.eq(AssessmentDTO.class))).thenReturn(assessmentDTO);
        when(spiceServiceApiInterface.createAssessment(bearerToken, Constants.CLIENT, assessmentDTO)).thenReturn(assessmentResponse);
        when(spiceServiceApiInterface.createFollowUp(bearerToken, Constants.CLIENT, followUpDTO)).thenReturn(followUpDTO);
        when(spiceServiceApiInterface.updateFollowUp(bearerToken, Constants.CLIENT, followUpDTO)).thenReturn(followUpDTO);

        //then
        offlineSyncService.processRequestQueue(data, TestDataProvider.getMessageHeader(offlineSync.getId()));

        verify(offlineSyncRepository, times(3)).save(offlineSync);
    }


    @Test
    void processRequestDataWhenIdIsNull() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        followUpDTO.setId(null);
        String serializedFollowUpData = TestDataProvider.serializeData(followUpDTO);
        Map<String, Object> followupObj = TestDataProvider.convertToHashMap(followUpDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, followupObj, null, Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        offlineSync.setType(Constants.FOLLOW_UPS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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
        assertEquals(Constants.SUCCESS, offlineSync.getStatus());
    }


    @Test
    void processFollowUpData() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        String serializedFollowUpData = TestDataProvider.serializeData(followUpDTO);
        Map<String, Object> followupObj = TestDataProvider.convertToHashMap(followUpDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, followupObj, null, Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        offlineSync.setType(Constants.FOLLOW_UPS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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
        assertEquals(Constants.SUCCESS, offlineSync.getStatus());
    }

    @Test
    void processFollowUpDataWithFirstRetry() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        String serializedFollowUpData = TestDataProvider.serializeData(followUpDTO);
        Map<String, Object> followupObj = TestDataProvider.convertToHashMap(followUpDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, followupObj, null, Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        offlineSync.setType(Constants.FOLLOW_UPS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedFollowUpData, FollowUpDTO.class)).thenReturn(followUpDTO);
        when(spiceServiceApiInterface.updateCallRegister(eq(bearerToken), eq(Constants.CLIENT), any(CallRegisterDetailDTO.class)))
                .thenThrow(FeignException.FeignClientException.class);

        //then
        offlineSyncService.processRequestQueue(serializedFollowUpData, messageHeaders);
        verify(offlineSyncRepository, atLeastOnce()).save(any());
        verify(spiceServiceApiInterface).updateCallRegister(eq(bearerToken), eq(Constants.CLIENT), any(CallRegisterDetailDTO.class));
        verify(spiceServiceApiInterface, never()).createFollowUp(anyString(), anyString(), any());
        verify(spiceServiceApiInterface, never()).updateFollowUp(anyString(), anyString(), any());
    }

    @Test
    void processFollowUpData_withCallRegisterDetails_syncsCallRegisterDetails() throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        followUpDTO.setId(38L);
        String serializedFollowUpData = TestDataProvider.serializeData(followUpDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                TestDataProvider.convertToHashMap(followUpDTO), null, Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);

        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedFollowUpData, FollowUpDTO.class)).thenReturn(followUpDTO);
        when(spiceServiceApiInterface.updateCallRegister(eq(bearerToken), eq(Constants.CLIENT), any(CallRegisterDetailDTO.class)))
                .thenReturn(ResponseEntity.ok(null));

        ReflectionTestUtils.invokeMethod(offlineSyncService, "processFollowUpData", serializedFollowUpData, offlineSync);

        ArgumentCaptor<CallRegisterDetailDTO> detailCaptor = ArgumentCaptor.forClass(CallRegisterDetailDTO.class);
        verify(spiceServiceApiInterface).updateCallRegister(eq(bearerToken), eq(Constants.CLIENT), detailCaptor.capture());
        assertEquals(38L, detailCaptor.getValue().getCallRegisterId());
        verify(spiceServiceApiInterface, never()).createFollowUp(anyString(), anyString(), any());
        verify(spiceServiceApiInterface, never()).updateFollowUp(anyString(), anyString(), any());
        assertEquals(Constants.SUCCESS, offlineSync.getStatus());
        assertEquals("38", offlineSync.getReferenceId());
    }

    @Test
    void processFollowUpData_withoutCallRegisterDetails_createsFollowUpWhenIdIsNull() throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUpDTO();
        followUpDTO.setFollowUpDetails(null);
        followUpDTO.setId(null);
        String serializedFollowUpData = TestDataProvider.serializeData(followUpDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                TestDataProvider.convertToHashMap(followUpDTO), null, Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        FollowUpDTO createdFollowUp = TestDataProvider.getFollowUpDTO();
        createdFollowUp.setId(99L);

        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedFollowUpData, FollowUpDTO.class)).thenReturn(followUpDTO);
        when(spiceServiceApiInterface.createFollowUp(bearerToken, Constants.CLIENT, followUpDTO)).thenReturn(createdFollowUp);

        ReflectionTestUtils.invokeMethod(offlineSyncService, "processFollowUpData", serializedFollowUpData, offlineSync);

        verify(spiceServiceApiInterface).createFollowUp(bearerToken, Constants.CLIENT, followUpDTO);
        verify(spiceServiceApiInterface, never()).updateFollowUp(anyString(), anyString(), any());
        verify(spiceServiceApiInterface, never()).updateCallRegister(anyString(), anyString(), any());
        assertEquals(Constants.SUCCESS, offlineSync.getStatus());
        assertEquals("99", offlineSync.getReferenceId());
    }

    @Test
    void processFollowUpData_withoutCallRegisterDetails_updatesFollowUpWhenIdPresent() throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUpDTO();
        followUpDTO.setFollowUpDetails(Collections.emptyList());
        followUpDTO.setId(55L);
        String serializedFollowUpData = TestDataProvider.serializeData(followUpDTO);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                TestDataProvider.convertToHashMap(followUpDTO), null, Constants.FOLLOW_UP, Constants.IN_PROGRESS);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);

        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedFollowUpData, FollowUpDTO.class)).thenReturn(followUpDTO);
        when(spiceServiceApiInterface.updateFollowUp(bearerToken, Constants.CLIENT, followUpDTO)).thenReturn(followUpDTO);

        ReflectionTestUtils.invokeMethod(offlineSyncService, "processFollowUpData", serializedFollowUpData, offlineSync);

        verify(spiceServiceApiInterface).updateFollowUp(bearerToken, Constants.CLIENT, followUpDTO);
        verify(spiceServiceApiInterface, never()).createFollowUp(anyString(), anyString(), any());
        verify(spiceServiceApiInterface, never()).updateCallRegister(anyString(), anyString(), any());
        assertEquals(Constants.SUCCESS, offlineSync.getStatus());
        assertEquals("55", offlineSync.getReferenceId());
    }

    @Test
    void syncCallRegisterDetails_invokesUpdateCallRegisterForEachDetail() {
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        FollowUpDTO followUpDTO = TestDataProvider.getFollowUp();
        followUpDTO.setId(38L);
        FollowUpDetailDTO secondDetail = new FollowUpDetailDTO();
        secondDetail.setAttempts(2L);
        secondDetail.setCallDate(new Date());
        followUpDTO.getFollowUpDetails().add(secondDetail);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);

        when(spiceServiceApiInterface.updateCallRegister(eq(bearerToken), eq(Constants.CLIENT), any(CallRegisterDetailDTO.class)))
                .thenReturn(ResponseEntity.ok(null));

        ReflectionTestUtils.invokeMethod(offlineSyncService, "syncCallRegisterDetails", bearerToken, followUpDTO);

        verify(spiceServiceApiInterface, times(2)).updateCallRegister(eq(bearerToken), eq(Constants.CLIENT), any(CallRegisterDetailDTO.class));
    }

    @Test
    void processAssessmentDataWithFirstRetry() throws JsonProcessingException {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, null, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, null, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        offlineSync.setRetryAttempts(TestConstants.THREE);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());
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
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
    }

    /**
     * UHIS-2324: proves the fix was applied uniformly to the sibling catch block in
     * {@code processMemberAssessmentFollowup} (Site B), not just the top-level
     * {@code processRequestQueue} catch block (Site A) covered by the tests above.
     * {@code processMemberAssessmentFollowup} is only reachable from {@code processRequestQueue}
     * via {@code processMultipleAssessments}/{@code processMultipleFollowUps} (themselves driven by
     * a {@code MemberAssessmentFollowupMapDTO} payload) - offline_sync rows of type
     * {@code Constants.ASSESSMENT} are never dispatched by {@code processRequestData}'s switch, so
     * this invokes the private method directly via reflection, mirroring the existing
     * {@code processAssessmentData}/{@code processFollowUpData} direct-invocation tests elsewhere in
     * this file. Retry attempts are pre-set to the max so the failure resolves on the first
     * attempt, skipping the {@code Thread.sleep}/recursive-retry path for a fast, deterministic test.
     */
    @Test
    void processMemberAssessmentFollowup_assessmentType_feignClientExceptionEmptyBody_errorMessageHasStatusAndUrl() throws JsonProcessingException {
        //given
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        Map<String, Object> assessmentObj = TestDataProvider.convertToHashMap(assessment);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, assessmentObj, null, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        offlineSync.setRetryAttempts(TestConstants.THREE);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String accessToken = TestConstants.ACCESS_TOKEN;
        String bearerToken = StringUtil.concatString(accessToken);
        FeignException emptyBodyException = buildFeignClientException(404, "http://spice-service/assessment", null);

        //when
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(accessToken);
        when(objectMapper.readValue(serializedAssessmentData, AssessmentDTO.class)).thenReturn(assessment);
        when(spiceServiceApiInterface.createAssessment(bearerToken, Constants.CLIENT, assessment)).thenThrow(emptyBodyException);

        //then
        ReflectionTestUtils.invokeMethod(offlineSyncService, "processMemberAssessmentFollowup",
                serializedAssessmentData, Constants.ASSESSMENT, offlineSync);
        assertTrue(StringUtils.isNotBlank(offlineSync.getErrorMessage()));
        assertTrue(offlineSync.getErrorMessage().contains("404"));
        assertTrue(offlineSync.getErrorMessage().contains("http://spice-service/assessment"));
        assertEquals(Constants.FAILED, offlineSync.getStatus());
        verify(offlineSyncRepository, atLeastOnce()).save(any());
    }

    @Test
    void processAssessment_storesSpiceBodyWhenTheCircuitBreakerWrapsTheClientError() throws JsonProcessingException {
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        String serializedAssessmentData = TestDataProvider.serializeData(assessment);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                TestDataProvider.convertToHashMap(assessment), null, Constants.ASSESSMENT, Constants.IN_PROGRESS);
        offlineSync.setRetryAttempts(TestConstants.THREE);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String bearerToken = StringUtil.concatString(TestConstants.ACCESS_TOKEN);
        String spiceBody = "{\"message\":\"assessment rejected\"}";

        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(TestConstants.ACCESS_TOKEN);
        when(objectMapper.readValue(serializedAssessmentData, AssessmentDTO.class)).thenReturn(assessment);
        when(spiceServiceApiInterface.createAssessment(bearerToken, Constants.CLIENT, assessment))
                .thenThrow(new RuntimeException(spiceClientError("/assessment/create", spiceBody)));

        ReflectionTestUtils.invokeMethod(offlineSyncService, "processMemberAssessmentFollowup",
                serializedAssessmentData, Constants.ASSESSMENT, offlineSync);

        assertEquals(spiceBody, offlineSync.getErrorMessage());
        assertEquals(Constants.FAILED, offlineSync.getStatus());
    }

    /**
     * UHIS-2102: mirrors the household-level test, but for the {@code HOUSEHOLD_MEMBER} standalone
     * update/create path reached via {@code processMemberAssessmentFollowup} -> {@code processMemberData}.
     * A missing dateOfBirth must fail terminally (no retry even though retryAttempts is below the
     * retry ceiling) and the error must identify the member, instead of retrying a permanently
     * invalid payload up to 3 times like a transient Feign error would.
     */
    @Test
    void processMemberAssessmentFollowup_householdMemberType_missingDateOfBirthFailsWithoutRetry() throws JsonProcessingException {
        HouseholdMemberDTO householdMember = TestDataProvider.getHouseHoldMember();
        householdMember.setDateOfBirth(null);
        String serializedHouseholdMemberData = TestDataProvider.serializeData(householdMember);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                TestDataProvider.convertToHashMap(householdMember), null, Constants.HOUSEHOLD_MEMBER, Constants.IN_PROGRESS);
        offlineSync.setRetryAttempts(TestConstants.INT_ZERO);

        when(objectMapper.readValue(serializedHouseholdMemberData, HouseholdMemberDTO.class)).thenReturn(householdMember);

        ReflectionTestUtils.invokeMethod(offlineSyncService, "processMemberAssessmentFollowup",
                serializedHouseholdMemberData, Constants.HOUSEHOLD_MEMBER, offlineSync);

        assertEquals(Constants.FAILED, offlineSync.getStatus());
        assertTrue(offlineSync.getErrorMessage().contains(householdMember.getReferenceId()));
        assertEquals(TestConstants.INT_ZERO, offlineSync.getRetryAttempts());
        verify(spiceServiceApiInterface, never()).createHouseHoldMember(any(), any(), any());
        verify(spiceServiceApiInterface, never()).updateHouseHoldMember(any(), any(), any());
    }

    private static NoFallbackAvailableException spiceClientError(String path, String body) {
        Request request = Request.create(Request.HttpMethod.POST, "http://spice-service" + path,
                Map.of(), new byte[0], StandardCharsets.UTF_8, null);
        FeignException.BadRequest spiceError = new FeignException.BadRequest("bad request", request,
                body.getBytes(StandardCharsets.UTF_8), Map.of());
        return new NoFallbackAvailableException("No fallback available.", spiceError);
    }

    /** UHIS-3620: 5xx counterpart of {@link #spiceClientError}. */
    private static NoFallbackAvailableException spiceServerError(String path, String body) {
        Request request = Request.create(Request.HttpMethod.POST, "http://spice-service" + path,
                Map.of(), new byte[0], StandardCharsets.UTF_8, null);
        FeignException.InternalServerError spiceError = new FeignException.InternalServerError("error", request,
                body.getBytes(StandardCharsets.UTF_8), Map.of());
        return new NoFallbackAvailableException("No fallback available.", spiceError);
    }

    @Test
    void generateResponseWithoutRequestId() {
        //given
        RequestDTO request = new RequestDTO();

        //then
        assertThrows(DataNotAcceptableException.class, () -> offlineSyncService.generateResponse(request));
    }

    @Test
    void generateResponse() throws JsonProcessingException {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        Map<String, Object> requestObj = TestDataProvider.convertToHashMap(request);
        String serializedRequestData = TestDataProvider.serializeData(request);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, requestObj, null, null, Constants.IN_PROGRESS);
        offlineSync.setId(TestConstants.ONE);
        offlineSync.setReferenceId(null);

        //when
        when(objectMapper.convertValue(any(RequestDTO.class), any(TypeReference.class))).thenReturn(requestObj);
        when(offlineSyncRepository.save(any())).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(request)).thenReturn(serializedRequestData);
        doNothing().when(producerService).sendMessage(any(), any(), any(), any(), anyBoolean());

        //then
        offlineSyncService.generateResponse(request);
        verify(producerService, atLeastOnce()).sendMessage(any(), any(), any(), any(), anyBoolean());
    }

    @Test
    void generateResponseParseError() throws JsonProcessingException {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        Map<String, Object> requestObj = TestDataProvider.convertToHashMap(request);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, requestObj, null, null, Constants.IN_PROGRESS);
        offlineSync.setReferenceId(null);

        //when
        when(objectMapper.convertValue(any(RequestDTO.class), any(TypeReference.class))).thenReturn(requestObj);
        when(offlineSyncRepository.save(offlineSync)).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(request)).thenThrow(JsonProcessingException.class);

        //then
        assertThrows(ServicesException.class, () -> offlineSyncService.generateResponse(request));
    }

    @Test
    void processResponseQueue() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null, Constants.TYPE, Constants.IN_PROGRESS);
        String fileName = StringUtil.concatString(offlineSync.getRequestId(), Constants.FILE_EXTENSION_JSON);
        SqsResponseDTO sqsResponseDTO = new SqsResponseDTO();
        File file = new File(fileName);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());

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
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null, Constants.TYPE, Constants.IN_PROGRESS);
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(offlineSync.getId());

        //when
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId())).thenReturn(offlineSync);
        when(objectMapper.writeValueAsString(new SqsResponseDTO())).thenThrow(JsonProcessingException.class);

        //then
        offlineSyncService.processResponseQueue(serializedData, messageHeaders);
        verify(helperService, never()).uploadFileToS3(any(), any());
    }

    @Test
    void testGetOfflineSyncStatusList_withDataRequired() {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setUserId(TestConstants.ONE);
        request.setDataRequired(Boolean.TRUE);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSync offlineSync = TestDataProvider.getOfflineSync(
                request.getRequestId(), new HashMap<>(), null, Constants.HOUSEHOLD, Constants.SUCCESS);
        List<OfflineSync> offlineSyncList = List.of(offlineSync);
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.convertValue(request, Map.class)).thenReturn(mockRequestData);
        when(offlineSyncRepository.getOfflineSync(request.getRequestId(),
                request.getUserId(), request.getTypes(), request.getStatuses())).thenReturn(offlineSyncList);

        //then
        ResponseListDTO<OfflineSyncDTO> response = offlineSyncService.getOfflineSyncStatusList(request);
        assertEquals(request.getRequestId(), response.getData().get(Constants.ZERO).getRequestId());
        assertNotNull(response.getData().get(Constants.ZERO).getData());
    }

    @Test
    void testGetOfflineSyncStatusList_withException() {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        request.setUserId(TestConstants.ONE);
        request.setTypes(List.of("String1", "String2"));
        request.setStatuses(List.of("String1", "String2"));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog mockOfflineSyncLog = new OfflineSyncLog();
        mockOfflineSyncLog.setStatus(Constants.IN_PROGRESS);

        //when
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(mockOfflineSyncLog);
        when(objectMapper.convertValue(request, Map.class)).thenReturn(mockRequestData);
        when(offlineSyncRepository.getOfflineSync(request.getRequestId(),
                request.getUserId(), request.getTypes(), request.getStatuses()))
                .thenThrow(new RuntimeException("Database error"));

        //then
        ServicesException exception = assertThrows(ServicesException.class, () -> offlineSyncService.getOfflineSyncStatusList(request));
        assertEquals(1006, exception.getCode());
    }

    @Test
    void getJsonFileWithoutRequestId() {
        //given
        RequestDTO request = new RequestDTO();

        //then
        assertThrows(DataNotAcceptableException.class, () -> offlineSyncService.getJsonFile(request));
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
        assertThrows(DataNotFoundException.class, () -> offlineSyncService.getJsonFile(request));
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
        assertEquals(fileName, response.getName());
    }

    @Test
    void fetchSyncedDataThrowsBadRequestWhenVillageIdsNull() {
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(null);

        BadRequestException exception = assertThrows(BadRequestException.class,
                () -> offlineSyncService.fetchSyncedData(requestDTO));

        assertEquals(1010, exception.getCode());
        verify(offlineSyncLogRepository, never()).save(any());
    }

    @Test
    void fetchSyncedDataThrowsBadRequestWhenVillageIdsEmpty() {
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of());

        BadRequestException exception = assertThrows(BadRequestException.class,
                () -> offlineSyncService.fetchSyncedData(requestDTO));

        assertEquals(1010, exception.getCode());
        verify(offlineSyncLogRepository, never()).save(any());
    }

    @Test
    void fetchSyncedDataThrowsBadRequestWhenRequestNull() {
        BadRequestException exception = assertThrows(BadRequestException.class,
                () -> offlineSyncService.fetchSyncedData(null));

        assertEquals(1010, exception.getCode());
        verify(offlineSyncLogRepository, never()).save(any());
    }

    @Test
    void testFetchSyncedDataWhenIsSmartAncIsTrue() {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.IS_SMART_ANC, Boolean.TRUE);
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setUserId(TestConstants.ONE);
        requestDTO.setDataRequired(true);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<HouseholdDTO> householdDTOList = List.of(TestDataProvider.getHouseholdData());
        List<HouseholdMemberDTO> memberDTOList = List.of(TestDataProvider.getHouseHoldMember());
        List<PregnancyInfo> pregnancyInfoList = List.of(TestDataProvider.getPregnancyInfo());
        List<FollowUpDTO> followUpDTOList = List.of(TestDataProvider.getFollowUp());
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();
        List<AncResultDTO> ancResultList = List.of(TestDataProvider.getAncResultDTO());
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getHouseholdListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(householdDTOList);
            when(spiceServiceApiInterface.getHouseholdMemberListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(memberDTOList);
            when(spiceServiceApiInterface.getPregnancyInfoByVillages(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(pregnancyInfoList);
            when(spiceServiceApiInterface.getFollowUpList(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(followUpDTOList);
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(followUpCriteria);
            when(cqlApiInterface.getAncResultByVillages(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(ancResultList);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = offlineSyncService.fetchSyncedData(requestDTO);
            assertNotNull(response);
            assertEquals(householdDTOList, response.getHouseholds());
            assertEquals(followUpDTOList, response.getFollowUps());
            assertEquals(followUpCriteria, response.getFollowUpCriteria());
            assertEquals(ancResultList, response.getAncResults());
        }
    }

    @Test
    void testFetchSyncedDataWhenIsSmartAncIsFalse() {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.IS_SMART_ANC, Boolean.FALSE);
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setUserId(TestConstants.ONE);
        requestDTO.setDataRequired(true);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<HouseholdDTO> householdDTOList = List.of(TestDataProvider.getHouseholdData());
        List<HouseholdMemberDTO> memberDTOList = List.of(TestDataProvider.getHouseHoldMember());
        List<PregnancyInfo> pregnancyInfoList = List.of(TestDataProvider.getPregnancyInfo());
        List<FollowUpDTO> followUpDTOList = List.of(TestDataProvider.getFollowUp());
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getHouseholdListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(householdDTOList);
            when(spiceServiceApiInterface.getHouseholdMemberListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(memberDTOList);
            when(spiceServiceApiInterface.getPregnancyInfoByVillages(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(pregnancyInfoList);
            when(spiceServiceApiInterface.getFollowUpList(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(followUpDTOList);
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(followUpCriteria);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = offlineSyncService.fetchSyncedData(requestDTO);
            assertNotNull(response);
            assertEquals(householdDTOList, response.getHouseholds());
            assertEquals(memberDTOList, response.getMembers());
            assertEquals(pregnancyInfoList, response.getPregnancyInfos());
            assertNull(response.getAncResults());
        }
    }

    @Test
    void testFetchSyncedData_forwardsInternalAssertionOntoAsyncSpiceServiceCalls() {
        // fetchSyncedData's spice-service calls run on a fixed-thread-pool executor, not the calling
        // thread, so InternalAssertionContextHolder - set here on the test/"request" thread - must be
        // captured and re-set on each worker thread for FeignConfig's internalAssertionHeaderInterceptor
        // to see it. Assert that on both a plain CompletableFuture.supplyAsync call
        // (getHouseholdMemberListV2) and one routed through supplyListAsyncOrEmpty (getHouseholdListV2).
        InternalAssertionContextHolder.set(TestConstants.INTERNAL_ASSERTION);
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setUserId(TestConstants.ONE);
        requestDTO.setDataRequired(true);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<HouseholdDTO> householdDTOList = List.of(TestDataProvider.getHouseholdData());
        List<HouseholdMemberDTO> memberDTOList = List.of(TestDataProvider.getHouseHoldMember());
        java.util.concurrent.atomic.AtomicReference<String> assertionOnHouseholdListCallThread = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> assertionOnMemberListCallThread = new java.util.concurrent.atomic.AtomicReference<>();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getHouseholdListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenAnswer(invocation -> {
                assertionOnHouseholdListCallThread.set(InternalAssertionContextHolder.get());
                return householdDTOList;
            });
            when(spiceServiceApiInterface.getHouseholdMemberListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenAnswer(invocation -> {
                assertionOnMemberListCallThread.set(InternalAssertionContextHolder.get());
                return memberDTOList;
            });
            when(spiceServiceApiInterface.getPregnancyInfoByVillages(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(Collections.emptyList());
            when(spiceServiceApiInterface.getFollowUpList(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(Collections.emptyList());
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(TestDataProvider.getFollowUpCriteria());
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            OfflineSyncResponseDTO response = offlineSyncService.fetchSyncedData(requestDTO);

            assertNotNull(response);
            assertEquals(TestConstants.INTERNAL_ASSERTION, assertionOnHouseholdListCallThread.get());
            assertEquals(TestConstants.INTERNAL_ASSERTION, assertionOnMemberListCallThread.get());
        }
    }

    @Test
    void testFetchSyncedData_forwardsInternalAssertionOntoAsyncCqlServiceCall() {
        // Regression check: cqlApiInterface.getAncResultByVillages() used to be dispatched via a bare
        // CompletableFuture.supplyAsync(...) with no withInternalAssertion(...) wrapper, so the
        // executor thread running it never saw InternalAssertionContextHolder's value - unlike its
        // sibling calls in the same community-fan-out block.
        InternalAssertionContextHolder.set(TestConstants.INTERNAL_ASSERTION);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.IS_SMART_ANC, Boolean.TRUE);
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setUserId(TestConstants.ONE);
        requestDTO.setDataRequired(true);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<AncResultDTO> ancResultList = List.of(TestDataProvider.getAncResultDTO());
        java.util.concurrent.atomic.AtomicReference<String> assertionOnAncResultCallThread = new java.util.concurrent.atomic.AtomicReference<>();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getHouseholdListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(Collections.emptyList());
            when(spiceServiceApiInterface.getHouseholdMemberListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(Collections.emptyList());
            when(spiceServiceApiInterface.getPregnancyInfoByVillages(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(Collections.emptyList());
            when(spiceServiceApiInterface.getFollowUpList(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(Collections.emptyList());
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(TestDataProvider.getFollowUpCriteria());
            when(cqlApiInterface.getAncResultByVillages(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenAnswer(invocation -> {
                assertionOnAncResultCallThread.set(InternalAssertionContextHolder.get());
                return ancResultList;
            });
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            OfflineSyncResponseDTO response = offlineSyncService.fetchSyncedData(requestDTO);

            assertNotNull(response);
            assertEquals(ancResultList, response.getAncResults());
            assertEquals(TestConstants.INTERNAL_ASSERTION, assertionOnAncResultCallThread.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_PROGRAM_ORGANIZER,
            com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_FIELD_ORGANIZER
    })
    void fetchSyncedData_poOrFoRole_skipsHouseholdsFollowUpsAndPregnancyInfos(String roleName) {
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.IS_SMART_ANC, Boolean.FALSE);
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(99L);
        ctx.setIsJobUser(Boolean.FALSE);
        Role role = new Role();
        role.setName(roleName);
        ctx.setRoles(List.of(role));
        UserContextHolder.setUserDto(ctx);

        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setUserId(99L);
        requestDTO.setDataRequired(true);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(
                TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<HouseholdMemberDTO> memberDTOList = List.of(TestDataProvider.getHouseHoldMember());
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getHouseholdMemberListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(memberDTOList);
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(followUpCriteria);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            OfflineSyncResponseDTO response = offlineSyncService.fetchSyncedData(requestDTO);

            assertNotNull(response);
            assertTrue(response.getHouseholds().isEmpty());
            assertTrue(response.getFollowUps().isEmpty());
            assertTrue(response.getPregnancyInfos().isEmpty());
            assertEquals(memberDTOList, response.getMembers());
            verify(spiceServiceApiInterface, never()).getHouseholdListV2(anyString(), anyString(), any());
            verify(spiceServiceApiInterface, never()).getFollowUpList(anyString(), anyString(), any());
            verify(spiceServiceApiInterface, never()).getPregnancyInfoByVillages(anyString(), anyString(), any());
            verify(spiceServiceApiInterface, atLeastOnce()).getHouseholdMemberListV2(anyString(), anyString(), any());
        }
    }

    @Test
    void fetchSyncedData_chcpRole_skipsHouseholdsAndPregnancy_butFetchesFollowUps() {
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.IS_SMART_ANC, Boolean.FALSE);
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(99L);
        ctx.setIsJobUser(Boolean.FALSE);
        Role role = new Role();
        role.setName(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_CHCP);
        ctx.setRoles(List.of(role));
        UserContextHolder.setUserDto(ctx);

        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setUserId(99L);
        requestDTO.setDataRequired(true);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(
                TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<HouseholdMemberDTO> memberDTOList = List.of(TestDataProvider.getHouseHoldMember());
        List<FollowUpDTO> followUpDTOList = List.of(TestDataProvider.getFollowUp());
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getHouseholdMemberListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(memberDTOList);
            when(spiceServiceApiInterface.getFollowUpList(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(followUpDTOList);
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(followUpCriteria);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            OfflineSyncResponseDTO response = offlineSyncService.fetchSyncedData(requestDTO);

            assertNotNull(response);
            assertTrue(response.getHouseholds().isEmpty());
            assertTrue(response.getPregnancyInfos().isEmpty());
            assertEquals(memberDTOList, response.getMembers());
            assertEquals(followUpDTOList, response.getFollowUps());
            verify(spiceServiceApiInterface, never()).getHouseholdListV2(anyString(), anyString(), any());
            verify(spiceServiceApiInterface, never()).getPregnancyInfoByVillages(anyString(), anyString(), any());
            verify(spiceServiceApiInterface, atLeastOnce()).getFollowUpList(anyString(), anyString(), any());
            verify(spiceServiceApiInterface, atLeastOnce()).getHouseholdMemberListV2(anyString(), anyString(), any());
        }
    }

    @Test
    void fetchSyncedData_enrichesUserIdFromContext_whenRequestOmitsUserId() {
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.IS_SMART_ANC, Boolean.FALSE);
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(99L);
        ctx.setIsJobUser(Boolean.FALSE);
        Role role = new Role();
        role.setName(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_CHCP);
        ctx.setRoles(List.of(role));
        UserContextHolder.setUserDto(ctx);

        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setDataRequired(true);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(
                TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<HouseholdMemberDTO> memberDTOList = List.of(TestDataProvider.getHouseHoldMember());
        List<FollowUpDTO> followUpDTOList = List.of(TestDataProvider.getFollowUp());
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(any(RequestDTO.class), eq(Map.class))).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getHouseholdMemberListV2(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any()))
                    .thenReturn(memberDTOList);
            when(spiceServiceApiInterface.getFollowUpList(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any()))
                    .thenReturn(followUpDTOList);
            when(spiceServiceApiInterface.getFollowUpCriteria(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any()))
                    .thenReturn(followUpCriteria);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            offlineSyncService.fetchSyncedData(requestDTO);

            assertEquals(99L, requestDTO.getUserId());
        }
    }

    @Test
    void testFetchSyncedDataWithException() {
        //given
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.IS_SMART_ANC, Boolean.TRUE);
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setUserId(TestConstants.ONE);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(offlineSyncLogRepository.save(any())).thenReturn(new OfflineSyncLog());
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(spiceServiceApiInterface.getHouseholdListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenThrow(new RuntimeException());

            //then
            ServicesException exception = assertThrows(
                    ServicesException.class,
                    () -> offlineSyncService.fetchSyncedData(requestDTO)
            );
            assertEquals(1006, exception.getCode());
        }
    }


    @Test
    void testFetchSyncedDataWhenAppTypeIsNonCommunity() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setAppType(Constants.NON_COMMUNITY);
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setPatientId(TestConstants.PATIENT_ID);
        requestDTO.setAppVersionName(TestConstants.APP_VERSION);
        requestDTO.setDeviceId(TestConstants.DEVICE_ID);
        requestDTO.setDataRequired(true);
        requestDTO.setLastSyncTime(new Date());
        requestDTO.setCurrentSyncTime(new Date());
        requestDTO.setDataRequired(true);
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.SYNC_MODE, TestConstants.NAME);
        requestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        requestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);

        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<FollowUpDTO> screeningFollowUps = List.of(TestDataProvider.getScreeningFollowUp());
        List<FollowUpDTO> assessmentFollowUps = List.of(TestDataProvider.getAssessmentFollowUp());
        List<FollowUpDTO> lostToFollowUps = List.of(TestDataProvider.getLostToFollowUp());
        List<FollowUpDTO> medicalReviewFollowUps = List.of(TestDataProvider.getMedicalReviewFollowUp());
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(objectMapper.convertValue(any(RequestDTO.class), eq(Map.class))).thenReturn(requestData);
            when(spiceServiceApiInterface.listPatientDetails(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(Collections.emptyList());
            when(spiceServiceApiInterface.getScreeningFollowUps(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any(PatientRequestDTO.class)))
                    .thenReturn(screeningFollowUps);
            when(spiceServiceApiInterface.getAssessmentFollowUps(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any(PatientRequestDTO.class)))
                    .thenReturn(assessmentFollowUps);
            when(spiceServiceApiInterface.getLostToFollowUps(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any(PatientRequestDTO.class)))
                    .thenReturn(lostToFollowUps);
            when(spiceServiceApiInterface.getMedicalReviewFollowUps(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any(PatientRequestDTO.class)))
                    .thenReturn(medicalReviewFollowUps);
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(followUpCriteria);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = offlineSyncService.fetchSyncedData(requestDTO);

            assertNotNull(response);
            assertNotNull(response.getFollowUps());
            assertTrue(response.getFollowUps().containsAll(screeningFollowUps));
            assertTrue(response.getFollowUps().containsAll(assessmentFollowUps));
            assertTrue(response.getFollowUps().containsAll(lostToFollowUps));
            assertTrue(response.getFollowUps().containsAll(medicalReviewFollowUps));
            assertEquals(followUpCriteria, response.getFollowUpCriteria());
        }
    }

    @Test
    void fetchSyncedDataThrowException() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setAppType(Constants.NON_COMMUNITY);
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setCurrentSyncTime(new Date());
        requestDTO.setLastSyncTime(new Date());
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.SYNC_MODE, TestConstants.NAME);
        requestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        requestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);

        PatientRequestDTO patientRequestDTO = new PatientRequestDTO();
        patientRequestDTO.setAppType(Constants.NON_COMMUNITY);
        patientRequestDTO.setVillageIds(List.of(1L));
        List<FollowUpDTO> assessmentFollowUps = List.of(TestDataProvider.getAssessmentFollowUp());
        List<FollowUpDTO> lostToFollowUps = List.of(TestDataProvider.getLostToFollowUp());
        List<FollowUpDTO> medicalReviewFollowUps = List.of(TestDataProvider.getMedicalReviewFollowUp());
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);

            OfflineSyncLog offlineSyncLog = new OfflineSyncLog();

            //when
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(objectMapper.convertValue(any(RequestDTO.class), eq(Map.class))).thenReturn(requestData);
            when(spiceServiceApiInterface.listPatientDetails(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(Collections.emptyList());
            when(spiceServiceApiInterface.getScreeningFollowUps(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any(PatientRequestDTO.class)))
                    .thenReturn(null);
            when(spiceServiceApiInterface.getAssessmentFollowUps(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any(PatientRequestDTO.class)))
                    .thenReturn(assessmentFollowUps);
            when(spiceServiceApiInterface.getLostToFollowUps(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any(PatientRequestDTO.class)))
                    .thenReturn(lostToFollowUps);
            when(spiceServiceApiInterface.getMedicalReviewFollowUps(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT), any(PatientRequestDTO.class)))
                    .thenReturn(medicalReviewFollowUps);
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(followUpCriteria);

            //then
            ServicesException thrownException = assertThrows(ServicesException.class,
                    () -> offlineSyncService.fetchSyncedData(requestDTO));

            assertEquals(1006, thrownException.getCode());
        }
    }

    @Test
    void awaitFanOut_timeout_cancelsCallsThatAreStillRunning() {
        ReflectionTestUtils.setField(offlineSyncService, "fetchTimeoutSeconds", 0L);
        CompletableFuture<String> stillRunning = new CompletableFuture<>();
        CompletableFuture<String> alreadyFinished = CompletableFuture.completedFuture("ok");
        Map<String, CompletableFuture<?>> fanOut = new LinkedHashMap<>();
        fanOut.put("households", stillRunning);
        fanOut.put("members", alreadyFinished);

        CompletableFuture<Void> stillWaiting = CompletableFuture.allOf(stillRunning, alreadyFinished);
        ServicesException thrown = assertThrows(ServicesException.class, () -> ReflectionTestUtils.invokeMethod(
                offlineSyncService, "awaitFanOut", stillWaiting, "[FETCH-SYNC]", fanOut));

        assertEquals(1006, thrown.getCode());
        assertTrue(stillRunning.isCancelled());
        assertFalse(alreadyFinished.isCancelled());
    }

    @Test
    void awaitFanOut_downstreamFailure_cancelsCallsThatAreStillRunning() {
        // allOf does not finish until every future in it has finished, so the call that is
        // still running stays out of allOf. It is only in the map, which is what gets cancelled.
        ReflectionTestUtils.setField(offlineSyncService, "fetchTimeoutSeconds", 0L);
        CompletableFuture<String> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("spice down"));
        CompletableFuture<String> stillRunning = new CompletableFuture<>();
        CompletableFuture<String> alreadyFinished = CompletableFuture.completedFuture("ok");
        CompletableFuture<Void> finishedFanOut = CompletableFuture.allOf(failed, alreadyFinished);
        assertTrue(finishedFanOut.isCompletedExceptionally());
        Map<String, CompletableFuture<?>> fanOut = new LinkedHashMap<>();
        fanOut.put("households", failed);
        fanOut.put("members", stillRunning);
        fanOut.put("followUps", alreadyFinished);

        ServicesException thrown = assertThrows(ServicesException.class, () -> ReflectionTestUtils.invokeMethod(
                offlineSyncService, "awaitFanOut", finishedFanOut, "[FETCH-SYNC]", fanOut));

        assertEquals(1006, thrown.getCode());
        assertTrue(failed.isCompletedExceptionally());
        assertFalse(failed.isCancelled());
        assertTrue(stillRunning.isCancelled());
        assertFalse(alreadyFinished.isCancelled());
    }

    @Test
    void awaitFanOut_whenTheWaitIsInterrupted_cancelsCallsThatAreStillRunning() {
        CompletableFuture<String> stillRunning = new CompletableFuture<>();
        CompletableFuture<String> alreadyFinished = CompletableFuture.completedFuture("ok");
        Map<String, CompletableFuture<?>> fanOut = new LinkedHashMap<>();
        fanOut.put("households", stillRunning);
        fanOut.put("members", alreadyFinished);
        CompletableFuture<Void> interruptedWait = new CompletableFuture<>() {
            @Override
            public Void get(long timeout, TimeUnit unit) throws InterruptedException {
                throw new InterruptedException("stopped");
            }
        };

        try {
            ServicesException thrown = assertThrows(ServicesException.class, () -> ReflectionTestUtils.invokeMethod(
                    offlineSyncService, "awaitFanOut", interruptedWait, "[FETCH-SYNC]", fanOut));

            assertEquals(1006, thrown.getCode());
            assertTrue(stillRunning.isCancelled());
            assertFalse(alreadyFinished.isCancelled());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void cancelFutures_cancelsARunningCallAndLeavesAFinishedOneAlone() {
        CompletableFuture<String> stillRunning = new CompletableFuture<>();
        CompletableFuture<String> alreadyFinished = CompletableFuture.completedFuture("ok");

        ReflectionTestUtils.invokeMethod(offlineSyncService, "cancelFutures",
                Arrays.asList(stillRunning, alreadyFinished, null));

        assertTrue(stillRunning.isCancelled());
        assertFalse(alreadyFinished.isCancelled());
    }

    @Test
    void fetchSyncedHouseholds() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        requestDTO.setUserId(TestConstants.ONE);
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<HouseholdDTO> householdDTOList = List.of(TestDataProvider.getHouseholdData());
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getHouseholdListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(householdDTOList);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = (OfflineSyncResponseDTO) offlineSyncService.fetchSyncedHouseholds(requestDTO).data();
            assertNotNull(response);
            assertEquals(householdDTOList, response.getHouseholds());
            assertNotNull(response.getLastSyncTime());
            verify(spiceServiceApiInterface, never()).getHouseholdList(any(), any(), any());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_PROGRAM_ORGANIZER,
            com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_FIELD_ORGANIZER
    })
    void fetchSyncedHouseholds_poOrFoRole_skipsHouseholds(String roleName) {
        //given
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(99L);
        ctx.setIsJobUser(Boolean.FALSE);
        Role role = new Role();
        role.setName(roleName);
        ctx.setRoles(List.of(role));
        UserContextHolder.setUserDto(ctx);

        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));

        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = (OfflineSyncResponseDTO) offlineSyncService.fetchSyncedHouseholds(requestDTO).data();
            assertNotNull(response);
            assertEquals(Collections.emptyList(), response.getHouseholds());
            verify(spiceServiceApiInterface, never()).getHouseholdListV2(any(), any(), any());
        }
    }

    @Test
    void fetchSyncedHouseholdsThrowException() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(new OfflineSyncLog());
            when(spiceServiceApiInterface.getHouseholdListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenThrow(new RuntimeException(TestConstants.NAME));

            //then
            ServicesException thrownException = assertThrows(ServicesException.class,
                    () -> offlineSyncService.fetchSyncedHouseholds(requestDTO));
            assertEquals(1006, thrownException.getCode());
        }
    }

    @Test
    void fetchSyncedMembers() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<HouseholdMemberDTO> memberDTOList = List.of(TestDataProvider.getHouseHoldMember());
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getHouseholdMemberListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(memberDTOList);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = (OfflineSyncResponseDTO) offlineSyncService.fetchSyncedMembers(requestDTO).data();
            assertNotNull(response);
            assertEquals(memberDTOList, response.getMembers());
            verify(spiceServiceApiInterface, never()).getHouseholdMemberList(any(), any(), any());
        }
    }

    @Test
    void fetchSyncedMembersThrowException() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(new OfflineSyncLog());
            when(spiceServiceApiInterface.getHouseholdMemberListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenThrow(new RuntimeException(TestConstants.NAME));

            //then
            ServicesException thrownException = assertThrows(ServicesException.class,
                    () -> offlineSyncService.fetchSyncedMembers(requestDTO));
            assertEquals(1006, thrownException.getCode());
        }
    }

    @Test
    void fetchSyncedPregnancyInfo() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<PregnancyInfo> pregnancyInfoList = List.of(TestDataProvider.getPregnancyInfo());
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getPregnancyInfoByVillagesV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(pregnancyInfoList);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = (OfflineSyncResponseDTO) offlineSyncService.fetchSyncedPregnancyInfo(requestDTO).data();
            assertNotNull(response);
            assertEquals(pregnancyInfoList, response.getPregnancyInfos());
            verify(spiceServiceApiInterface, never()).getPregnancyInfoByVillages(any(), any(), any());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_PROGRAM_ORGANIZER,
            com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_FIELD_ORGANIZER
    })
    void fetchSyncedPregnancyInfo_poOrFoRole_skipsPregnancyInfo(String roleName) {
        //given
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(99L);
        ctx.setIsJobUser(Boolean.FALSE);
        Role role = new Role();
        role.setName(roleName);
        ctx.setRoles(List.of(role));
        UserContextHolder.setUserDto(ctx);

        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));

        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = (OfflineSyncResponseDTO) offlineSyncService.fetchSyncedPregnancyInfo(requestDTO).data();
            assertNotNull(response);
            assertEquals(Collections.emptyList(), response.getPregnancyInfos());
            verify(spiceServiceApiInterface, never()).getPregnancyInfoByVillagesV2(any(), any(), any());
        }
    }

    @Test
    void fetchSyncedPregnancyInfoThrowException() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(new OfflineSyncLog());
            when(spiceServiceApiInterface.getPregnancyInfoByVillagesV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenThrow(new RuntimeException(TestConstants.NAME));

            //then
            ServicesException thrownException = assertThrows(ServicesException.class,
                    () -> offlineSyncService.fetchSyncedPregnancyInfo(requestDTO));
            assertEquals(1006, thrownException.getCode());
        }
    }

    @Test
    void fetchSyncedFollowUps() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        List<FollowUpDTO> followUpDTOList = List.of(TestDataProvider.getFollowUp());
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getFollowUpListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(followUpDTOList);
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(followUpCriteria);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = (OfflineSyncResponseDTO) offlineSyncService.fetchSyncedFollowUps(requestDTO).data();
            assertNotNull(response);
            assertEquals(followUpDTOList, response.getFollowUps());
            assertEquals(followUpCriteria, response.getFollowUpCriteria());
            verify(spiceServiceApiInterface, never()).getFollowUpList(any(), any(), any());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_PROGRAM_ORGANIZER,
            com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_FIELD_ORGANIZER
    })
    void fetchSyncedFollowUps_poOrFoRole_skipsFollowUpsButFetchesCriteria(String roleName) {
        //given
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(99L);
        ctx.setIsJobUser(Boolean.FALSE);
        Role role = new Role();
        role.setName(roleName);
        ctx.setRoles(List.of(role));
        UserContextHolder.setUserDto(ctx);

        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        OfflineSyncLog offlineSyncLog = TestDataProvider.getOfflineSyncLog(TestDataProvider.convertNonNullFieldsToHashMap(requestDTO));
        FollowUpCriteria followUpCriteria = TestDataProvider.getFollowUpCriteria();

        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(offlineSyncLog);
            when(spiceServiceApiInterface.getFollowUpCriteria(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO)).thenReturn(followUpCriteria);
            when(objectMapper.convertValue(any(OfflineSyncResponseDTO.class), eq(Map.class))).thenReturn(new HashMap<>());

            //then
            OfflineSyncResponseDTO response = (OfflineSyncResponseDTO) offlineSyncService.fetchSyncedFollowUps(requestDTO).data();
            assertNotNull(response);
            assertEquals(Collections.emptyList(), response.getFollowUps());
            assertEquals(followUpCriteria, response.getFollowUpCriteria());
            verify(spiceServiceApiInterface, never()).getFollowUpListV2(any(), any(), any());
        }
    }

    @Test
    void fetchSyncedFollowUpsThrowException() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of(TestConstants.STRING_ONE));
        Map<String, Object> mockRequestData = new HashMap<>();
        mockRequestData.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        mockRequestData.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(mockRequestData);
            when(offlineSyncLogRepository.save(any())).thenReturn(new OfflineSyncLog());
            when(spiceServiceApiInterface.getFollowUpListV2(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenThrow(new RuntimeException(TestConstants.NAME));

            //then
            ServicesException thrownException = assertThrows(ServicesException.class,
                    () -> offlineSyncService.fetchSyncedFollowUps(requestDTO));
            assertEquals(1006, thrownException.getCode());
        }
    }

    @Test
    void getMemberAssessmentHistory() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of("1", "2"));
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        item.setHouseholdMemberId("member-1");
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            //when
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(requestDTO, Map.class)).thenReturn(new HashMap<>());
            when(offlineSyncLogRepository.save(any())).thenReturn(new OfflineSyncLog());
            when(spiceServiceApiInterface.getMemberAssessmentHistory(TestConstants.TOKEN, TestConstants.CLIENT, requestDTO))
                    .thenReturn(List.of(item));

            //then
            SyncResponsePayload response = offlineSyncService.getMemberAssessmentHistory(requestDTO);
            assertNotNull(response);
            assertNull(response.gzippedStream());
            @SuppressWarnings("unchecked")
            List<AssessmentHistoryItemDTO> items = (List<AssessmentHistoryItemDTO>) response.data();
            assertEquals(1, items.size());
            assertEquals("member-1", items.get(0).getHouseholdMemberId());
        }
    }

    @Test
    void getMemberAssessmentHistory_enrichesUserIdAndRoleFromNonJobUserContext() {
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(77L);
        ctx.setIsJobUser(Boolean.FALSE);
        Role role = new Role();
        role.setName(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_SHASTIYA_KORMI);
        ctx.setRoles(List.of(role));
        UserContextHolder.setUserDto(ctx);

        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of("1"));
        requestDTO.setSkip(0);
        requestDTO.setLimit(10);
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(any(RequestDTO.class), eq(Map.class))).thenReturn(new HashMap<>());
            when(offlineSyncLogRepository.save(any())).thenReturn(new OfflineSyncLog());
            when(spiceServiceApiInterface.getMemberAssessmentHistory(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT),
                    any(RequestDTO.class))).thenReturn(List.of(item));

            offlineSyncService.getMemberAssessmentHistory(requestDTO);

            ArgumentCaptor<RequestDTO> captor = ArgumentCaptor.forClass(RequestDTO.class);
            verify(spiceServiceApiInterface).getMemberAssessmentHistory(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT),
                    captor.capture());
            RequestDTO sent = captor.getValue();
            assertEquals(77L, sent.getUserId());
            assertEquals(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_SHASTIYA_KORMI, sent.getRoleName());
        }
    }

    @Test
    void getMemberAssessmentHistory_chcpRole_resolvesRoleFromContext() {
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(88L);
        ctx.setIsJobUser(Boolean.FALSE);
        Role role = new Role();
        role.setName(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_CHCP);
        ctx.setRoles(List.of(role));
        UserContextHolder.setUserDto(ctx);

        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of("1"));
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(any(RequestDTO.class), eq(Map.class))).thenReturn(new HashMap<>());
            when(offlineSyncLogRepository.save(any())).thenReturn(new OfflineSyncLog());
            when(spiceServiceApiInterface.getMemberAssessmentHistory(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT),
                    any(RequestDTO.class))).thenReturn(List.of(item));

            offlineSyncService.getMemberAssessmentHistory(requestDTO);

            ArgumentCaptor<RequestDTO> captor = ArgumentCaptor.forClass(RequestDTO.class);
            verify(spiceServiceApiInterface).getMemberAssessmentHistory(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT),
                    captor.capture());
            RequestDTO sent = captor.getValue();
            assertEquals(88L, sent.getUserId());
            assertEquals(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_CHCP, sent.getRoleName());
        }
    }

    @Test
    void getMemberAssessmentHistory_jobUserContext_doesNotEnrichUserIdOrRole() {
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(1L);
        ctx.setIsJobUser(Boolean.TRUE);
        UserContextHolder.setUserDto(ctx);

        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of("1"));
        stubAccessTokenFromRedis();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn(TestConstants.TOKEN);
            when(objectMapper.convertValue(any(RequestDTO.class), eq(Map.class))).thenReturn(new HashMap<>());
            when(offlineSyncLogRepository.save(any())).thenReturn(new OfflineSyncLog());
            when(spiceServiceApiInterface.getMemberAssessmentHistory(anyString(), anyString(), any(RequestDTO.class)))
                    .thenReturn(Collections.emptyList());

            offlineSyncService.getMemberAssessmentHistory(requestDTO);

            ArgumentCaptor<RequestDTO> captor = ArgumentCaptor.forClass(RequestDTO.class);
            verify(spiceServiceApiInterface).getMemberAssessmentHistory(anyString(), anyString(), captor.capture());
            assertNull(captor.getValue().getUserId());
            assertNull(captor.getValue().getRoleName());
        }
    }

    @Test
    void createOfflineSync_ConnectionRefusedMessage_ThrowsServicesException() {
        stubCreateOfflineSyncDedup();
        //given – valid requestId; make the first repository save throw with "Connection refused" message
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);

        OfflineSyncLog mockLog = new OfflineSyncLog();
        mockLog.setStatus(Constants.IN_PROGRESS);

        RuntimeException connectionRefusedEx = new RuntimeException("Connection refused: message queue server is down");

        //when – first save (in try block) throws; second save (in finally block) returns normally
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class)))
                .thenThrow(connectionRefusedEx)
                .thenReturn(mockLog);

        //then – "Connection refused" in message → queueUnavailable=true → ServicesException is thrown
        assertThrows(ServicesException.class, () -> offlineSyncService.createOfflineSync(request));
    }

    @Test
    void createOfflineSync_ConnectExceptionAsRootCause_ThrowsServicesException() {
        stubCreateOfflineSyncDedup();
        //given – wrap a ConnectException so root-cause traversal finds it
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);

        OfflineSyncLog mockLog = new OfflineSyncLog();
        mockLog.setStatus(Constants.IN_PROGRESS);

        java.net.ConnectException connectEx = new java.net.ConnectException("Connection refused");
        RuntimeException wrappedException = new RuntimeException("Queue publish error", connectEx);

        //when – first save throws wrapped ConnectException; finally save returns normally
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class)))
                .thenThrow(wrappedException)
                .thenReturn(mockLog);

        //then – ConnectException root cause → queueUnavailable=true → ServicesException(1009, ...) is thrown
        assertThrows(ServicesException.class, () -> offlineSyncService.createOfflineSync(request));
    }

    @Test
    void getOrganizationIdsBasedOnUserId_NullUserId_ReturnsEmptyList() {
        //when
        List<Long> result = offlineSyncService.getOrganizationIdsBasedOnUserId(null);

        //then – should return empty list (not null) after the fix
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void getHhDataByReferenceIdsWithInvalidInput() {
        assertThrows(DataNotAcceptableException.class, () -> offlineSyncService.getHhDataByReferenceIds(null));

        List<String> emptyReferenceIds = List.of();
        assertThrows(DataNotAcceptableException.class,
                () -> offlineSyncService.getHhDataByReferenceIds(emptyReferenceIds));

        List<String> blankOnlyReferenceIds = List.of("   ");
        assertThrows(DataNotAcceptableException.class,
                () -> offlineSyncService.getHhDataByReferenceIds(blankOnlyReferenceIds));
    }

    @Test
    void getHhDataByReferenceIdsReturnsMappedResponse() {
        //given
        String expectedInput = "HM-REF-1001,HM-REF-1002";
        HouseholdMemberReferenceDataProjection rowOne = new HouseholdMemberReferenceDataProjection() {
            @Override
            public String getReferenceId() {
                return "HM-REF-1001";
            }

            @Override
            public String getHouseholdReferenceId() {
                return "HH-REF-9001";
            }

            @Override
            public String getMemberId() {
                return "member-fhir-1";
            }

            @Override
            public String getHouseholdId() {
                return "household-fhir-1";
            }
        };
        HouseholdMemberReferenceDataProjection rowTwo = new HouseholdMemberReferenceDataProjection() {
            @Override
            public String getReferenceId() {
                return "HM-REF-1002";
            }

            @Override
            public String getHouseholdReferenceId() {
                return "HH-REF-9002";
            }

            @Override
            public String getMemberId() {
                return "member-fhir-2";
            }

            @Override
            public String getHouseholdId() {
                return "household-fhir-2";
            }
        };
        when(offlineSyncRepository.getHhDataByReferenceIds(expectedInput)).thenReturn(List.of(rowOne, rowTwo));

        //when
        List<HouseholdMemberReferenceDataDTO> response = offlineSyncService.getHhDataByReferenceIds(
                List.of(" HM-REF-1001 ", "HM-REF-1002"));

        //then
        assertEquals(2, response.size());
        assertEquals("HM-REF-1001", response.get(0).getReferenceId());
        assertEquals("HH-REF-9001", response.get(0).getHouseholdReferenceId());
        assertEquals("member-fhir-1", response.get(0).getMemberId());
        assertEquals("household-fhir-1", response.get(0).getHouseholdId());
        assertEquals("HM-REF-1002", response.get(1).getReferenceId());
        assertEquals("HH-REF-9002", response.get(1).getHouseholdReferenceId());
        assertEquals("member-fhir-2", response.get(1).getMemberId());
        assertEquals("household-fhir-2", response.get(1).getHouseholdId());
        verify(offlineSyncRepository, times(1)).getHhDataByReferenceIds(expectedInput);
    }

    @Test
    void getHhDataByReferenceIdsMapsHouseholdReferenceIdOnlyRow() {
        String expectedInput = "HH-REF-ONLY-1";
        HouseholdMemberReferenceDataProjection householdRow = new HouseholdMemberReferenceDataProjection() {
            @Override
            public String getReferenceId() {
                return "HH-REF-ONLY-1";
            }

            @Override
            public String getHouseholdReferenceId() {
                return "HH-REF-ONLY-1";
            }

            @Override
            public String getMemberId() {
                return null;
            }

            @Override
            public String getHouseholdId() {
                return "household-fhir-only";
            }
        };
        when(offlineSyncRepository.getHhDataByReferenceIds(expectedInput)).thenReturn(List.of(householdRow));

        List<HouseholdMemberReferenceDataDTO> response = offlineSyncService.getHhDataByReferenceIds(
                List.of("HH-REF-ONLY-1"));

        assertEquals(1, response.size());
        assertEquals("HH-REF-ONLY-1", response.get(0).getReferenceId());
        assertEquals("HH-REF-ONLY-1", response.get(0).getHouseholdReferenceId());
        assertNull(response.get(0).getMemberId());
        assertEquals("household-fhir-only", response.get(0).getHouseholdId());
        verify(offlineSyncRepository, times(1)).getHhDataByReferenceIds(expectedInput);
    }

    @Test
    void getHhDataByReferenceIdsPassesCommaSeparatedIdsPreservingOrder() {
        String expectedInput = "HM-REF-A,HH-REF-B,HM-REF-C";
        HouseholdMemberReferenceDataProjection rowA = new HouseholdMemberReferenceDataProjection() {
            @Override
            public String getReferenceId() {
                return "HM-REF-A";
            }

            @Override
            public String getHouseholdReferenceId() {
                return "HH-1";
            }

            @Override
            public String getMemberId() {
                return "m-a";
            }

            @Override
            public String getHouseholdId() {
                return "h-1";
            }
        };
        HouseholdMemberReferenceDataProjection rowB = new HouseholdMemberReferenceDataProjection() {
            @Override
            public String getReferenceId() {
                return "HH-REF-B";
            }

            @Override
            public String getHouseholdReferenceId() {
                return "HH-REF-B";
            }

            @Override
            public String getMemberId() {
                return null;
            }

            @Override
            public String getHouseholdId() {
                return "h-b";
            }
        };
        HouseholdMemberReferenceDataProjection rowC = new HouseholdMemberReferenceDataProjection() {
            @Override
            public String getReferenceId() {
                return "HM-REF-C";
            }

            @Override
            public String getHouseholdReferenceId() {
                return "HH-2";
            }

            @Override
            public String getMemberId() {
                return "m-c";
            }

            @Override
            public String getHouseholdId() {
                return "h-2";
            }
        };
        when(offlineSyncRepository.getHhDataByReferenceIds(expectedInput)).thenReturn(List.of(rowA, rowB, rowC));

        offlineSyncService.getHhDataByReferenceIds(List.of("HM-REF-A", "HH-REF-B", "HM-REF-C"));

        verify(offlineSyncRepository, times(1)).getHhDataByReferenceIds(expectedInput);
    }

    /**
     * Native query returns one row per input id (LATERAL lookups); unknown ids yield referenceId only with nulls
     * elsewhere — same shape the app must map without error.
     */
    @Test
    void getHhDataByReferenceIdsMapsUnknownIdsToNullFieldsPreservingOrder() {
        String expectedInput = "HM-VALID,DOES-NOT-EXIST,HH-VALID";
        HouseholdMemberReferenceDataProjection memberRow = new HouseholdMemberReferenceDataProjection() {
            @Override
            public String getReferenceId() {
                return "HM-VALID";
            }

            @Override
            public String getHouseholdReferenceId() {
                return "HH-FROM-MEMBER";
            }

            @Override
            public String getMemberId() {
                return "m-1";
            }

            @Override
            public String getHouseholdId() {
                return "h-1";
            }
        };
        HouseholdMemberReferenceDataProjection unknownRow = new HouseholdMemberReferenceDataProjection() {
            @Override
            public String getReferenceId() {
                return "DOES-NOT-EXIST";
            }

            @Override
            public String getHouseholdReferenceId() {
                return null;
            }

            @Override
            public String getMemberId() {
                return null;
            }

            @Override
            public String getHouseholdId() {
                return null;
            }
        };
        HouseholdMemberReferenceDataProjection householdRow = new HouseholdMemberReferenceDataProjection() {
            @Override
            public String getReferenceId() {
                return "HH-VALID";
            }

            @Override
            public String getHouseholdReferenceId() {
                return "HH-VALID";
            }

            @Override
            public String getMemberId() {
                return null;
            }

            @Override
            public String getHouseholdId() {
                return "h-hh";
            }
        };
        when(offlineSyncRepository.getHhDataByReferenceIds(expectedInput))
                .thenReturn(List.of(memberRow, unknownRow, householdRow));

        List<HouseholdMemberReferenceDataDTO> response = offlineSyncService.getHhDataByReferenceIds(
                List.of("HM-VALID", "DOES-NOT-EXIST", "HH-VALID"));

        assertEquals(3, response.size());
        assertEquals("HM-VALID", response.get(0).getReferenceId());
        assertEquals("HH-FROM-MEMBER", response.get(0).getHouseholdReferenceId());
        assertEquals("m-1", response.get(0).getMemberId());
        assertEquals("h-1", response.get(0).getHouseholdId());

        assertEquals("DOES-NOT-EXIST", response.get(1).getReferenceId());
        assertNull(response.get(1).getHouseholdReferenceId());
        assertNull(response.get(1).getMemberId());
        assertNull(response.get(1).getHouseholdId());

        assertEquals("HH-VALID", response.get(2).getReferenceId());
        assertEquals("HH-VALID", response.get(2).getHouseholdReferenceId());
        assertNull(response.get(2).getMemberId());
        assertEquals("h-hh", response.get(2).getHouseholdId());

        verify(offlineSyncRepository, times(1)).getHhDataByReferenceIds(expectedInput);
    }

    @Test
    @SuppressWarnings("unchecked")
    void createOfflineSyncEnrichesAssessmentReferredSiteIdFromOrganizationId() throws JsonProcessingException {
        stubCreateOfflineSyncDedup();
        Map<String, Object> provenance = new HashMap<>();
        provenance.put(Constants.ORGANIZATION_ID, TestConstants.ONE);
        Map<String, Object> encounter = new HashMap<>();
        encounter.put(Constants.MEMBER_ID, TestConstants.PATIENT_ID);
        encounter.put(Constants.PROVENANCE, provenance);
        Map<String, Object> summary = new HashMap<>();
        summary.put(Constants.REFERRAL_FACILITY_TYPE, "PHU");
        Map<String, Object> assessment = new HashMap<>();
        assessment.put(Constants.UPDATED_AT, TestConstants.ONE);
        assessment.put(Constants.ENCOUNTER, encounter);
        assessment.put(Constants.SUMMARY, summary);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.APP_VERSION_NAME, TestConstants.APP_VERSION);
        request.put(Constants.DEVICE_ID, TestConstants.DEVICE_ID);
        request.put(Constants.ASSESSMENTS, new ArrayList<>(List.of(assessment)));

        OfflineSyncLog offlineSyncLog = new OfflineSyncLog();
        offlineSyncLog.setStatus(Constants.IN_PROGRESS);
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(offlineSyncLog);
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> invocation.getArgument(0));
        when(objectMapper.writeValueAsString(any(Map.class))).thenReturn("{}");
        when(objectMapper.writeValueAsString(any(List.class))).thenReturn("[{}]");

        offlineSyncService.createOfflineSync(request);

        ArgumentCaptor<List<OfflineSync>> captor = ArgumentCaptor.forClass(List.class);
        verify(offlineSyncRepository).saveAll(captor.capture());
        Map<String, Object> requestData = captor.getValue().get(0).getRequestData();
        List<Map<String, Object>> assessments = (List<Map<String, Object>>) requestData.get(Constants.ASSESSMENTS);
        Map<String, Object> enrichedSummary = (Map<String, Object>) assessments.get(0).get(Constants.SUMMARY);
        assertEquals(String.valueOf(TestConstants.ONE), enrichedSummary.get(Constants.REFERRED_SITE_ID));
    }

    @Test
    void getOrganizationIdsBasedOnUserIdReturnsLinkedOrganizationIds() {
        when(userRepository.findOrganizationIdsByUserId(TestConstants.ONE)).thenReturn(List.of(10L, 20L));

        List<Long> result = offlineSyncService.getOrganizationIdsBasedOnUserId(TestConstants.ONE);

        assertEquals(List.of(10L, 20L), result);
        verify(userRepository, never()).findByIdAndIsDeletedFalse(any());
    }

    @Test
    void getOrganizationIdsBasedOnUserIdReturnsEmptyListWhenUserNotFound() {
        when(userRepository.findOrganizationIdsByUserId(TestConstants.ONE)).thenReturn(List.of());

        List<Long> result = offlineSyncService.getOrganizationIdsBasedOnUserId(TestConstants.ONE);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void saveOfflineSyncLogReturnsTrueWhenRepositorySaveSucceeds() {
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(new OfflineSyncLog());

        assertTrue(offlineSyncService.saveOfflineSyncLog(new OfflineSyncLogDTO()));
    }

    @Test
    void saveOfflineSyncLogReturnsFalseWhenRepositorySaveFails() {
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenThrow(new RuntimeException("save failed"));

        assertEquals(Boolean.FALSE, offlineSyncService.saveOfflineSyncLog(new OfflineSyncLogDTO()));
    }

    @Test
    void fetchUserOfflineSyncDetailsReturnsLatestCreateLogForUser() {
        OfflineSyncLog offlineSyncLog = new OfflineSyncLog();
        when(offlineSyncLogRepository.findFirstByMethodNameAndCreatedByOrderByIdDesc(Constants.CREATE_METHOD,
                TestConstants.ONE)).thenReturn(offlineSyncLog);

        OfflineSyncLog result = offlineSyncService.fetchUserOfflineSyncDetails(TestConstants.ONE);

        assertEquals(offlineSyncLog, result);
    }

    @Test
    void getLatestOfflineSyncStatusReturnsNullWhenProjectionMissing() {
        when(offlineSyncRepository.getLatestOfflineSyncStatus()).thenReturn(null);

        assertNull(offlineSyncService.getLatestOfflineSyncStatus());
    }

    @Test
    void getLatestOfflineSyncStatusMapsProjection() {
        Date updatedAt = new Date();
        OfflineSyncStatusProjection projection = new OfflineSyncStatusProjection() {
            @Override
            public Long getId() {
                return TestConstants.ONE;
            }

            @Override
            public String getStatus() {
                return Constants.IN_PROGRESS;
            }

            @Override
            public Date getUpdatedAt() {
                return updatedAt;
            }
        };
        when(offlineSyncRepository.getLatestOfflineSyncStatus()).thenReturn(projection);

        OfflineSyncStatusDTO result = offlineSyncService.getLatestOfflineSyncStatus();

        assertEquals(TestConstants.ONE, result.getId());
        assertEquals(Constants.IN_PROGRESS, result.getStatus());
        assertEquals(updatedAt, result.getUpdatedAt());
    }

    @Test
    void getNextOfflineSyncStatusReturnsNullWhenProjectionMissing() {
        when(offlineSyncRepository.getNextOfflineSyncStatus(TestConstants.ONE)).thenReturn(null);

        assertNull(offlineSyncService.getNextOfflineSyncStatus(TestConstants.ONE));
    }

    @Test
    void getNextOfflineSyncStatusMapsProjection() {
        Date updatedAt = new Date();
        OfflineSyncStatusProjection projection = new OfflineSyncStatusProjection() {
            @Override
            public Long getId() {
                return TestConstants.TWO;
            }

            @Override
            public String getStatus() {
                return Constants.SUCCESS;
            }

            @Override
            public Date getUpdatedAt() {
                return updatedAt;
            }
        };
        when(offlineSyncRepository.getNextOfflineSyncStatus(TestConstants.ONE)).thenReturn(projection);

        OfflineSyncStatusDTO result = offlineSyncService.getNextOfflineSyncStatus(TestConstants.ONE);

        assertEquals(TestConstants.TWO, result.getId());
        assertEquals(Constants.SUCCESS, result.getStatus());
        assertEquals(updatedAt, result.getUpdatedAt());
    }

    @Test
    void getInProgressCountUsesDefaultStatus() {
        when(offlineSyncRepository.getInProgressCount(Constants.IN_PROGRESS)).thenReturn(5L);

        assertEquals(5L, offlineSyncService.getInProgressCount());
    }

    @Test
    void getInProgressCountUsesProvidedStatus() {
        when(offlineSyncRepository.getInProgressCount(Constants.FAILED)).thenReturn(3L);

        assertEquals(3L, offlineSyncService.getInProgressCount(Constants.FAILED));
    }

    @Test
    void getStatusCountFilteredDelegatesToRepository() {
        List<Integer> spiceUserIds = List.of(1, 2);
        when(offlineSyncRepository.getInProgressCountFiltered(Constants.SUCCESS, Constants.ASSESSMENT,
                TestConstants.NAME, spiceUserIds, "device-1")).thenReturn(7L);

        Long result = offlineSyncService.getStatusCountFiltered(Constants.SUCCESS, Constants.ASSESSMENT,
                TestConstants.NAME, spiceUserIds, "device-1");

        assertEquals(7L, result);
    }

    @Test
    void getOfflineSyncSummaryMapsProjectionRows() {
        Date startDate = new Date();
        Date endDate = new Date();
        List<Integer> spiceUserIds = List.of(1, 2);
        OfflineSyncSummaryProjection projection = new OfflineSyncSummaryProjection() {
            @Override
            public Integer getSpiceUserId() {
                return 101;
            }

            @Override
            public String getType() {
                return Constants.ASSESSMENT;
            }

            @Override
            public String getAssessmentType() {
                return TestConstants.NAME;
            }

            @Override
            public String getStatus() {
                return Constants.SUCCESS;
            }

            @Override
            public Long getCount() {
                return 4L;
            }
        };
        when(offlineSyncRepository.getOfflineSyncSummary(startDate, endDate, spiceUserIds, Constants.SUCCESS))
                .thenReturn(List.of(projection));

        List<OfflineSyncSummaryDTO> result = offlineSyncService.getOfflineSyncSummary(startDate, endDate, spiceUserIds,
                Constants.SUCCESS);

        assertEquals(1, result.size());
        assertEquals(101, result.get(0).getSpiceUserId());
        assertEquals(Constants.ASSESSMENT, result.get(0).getType());
        assertEquals(TestConstants.NAME, result.get(0).getAssessmentType());
        assertEquals(Constants.SUCCESS, result.get(0).getStatus());
        assertEquals(4L, result.get(0).getCount());
    }

    @Test
    void createOfflineSyncEnqueuesOutboxAndDoesNotPublishOnTheRequestThread() {
        stubCreateOfflineSyncDedup();
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(new OfflineSyncLog());
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        when(outbox.saveAllAndEnqueue(any())).thenAnswer(invocation -> {
            List<OfflineSync> rows = invocation.getArgument(0);
            long id = 10L;
            for (OfflineSync row : rows) {
                row.setId(id++);
            }
            return rows;
        });
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        // Always injected in the application: with the outbox the ingest runs as one transaction.
        offlineSyncService.setTransactionManager(transactionManagerStub());
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("hh-outbox", "txn-outbox")));

        offlineSyncService.createOfflineSync(request);

        verify(outbox, atLeastOnce()).saveAllAndEnqueue(any());
        verify(producerService, never()).sendBulkMessage(any(), any(), anyBoolean());
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
    }

    /**
     * UHIS-3190 + UHIS-3069. With the outbox present the request thread publishes nothing, so the lane
     * cannot be decided at publish time: the persisted row must carry the request's deviceId for the
     * outbox to resolve the producer binding from.
     */
    @Test
    void createOfflineSyncPersistsTheRequestDeviceIdOnEveryRowItHandsToTheOutbox() {
        String migrationDevice = "b1e0c790-b228-4b38-b2ea-7316f69d11c3";
        stubCreateOfflineSyncDedup();
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(new OfflineSyncLog());
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        when(outbox.saveAllAndEnqueue(any())).thenAnswer(invocation -> invocation.getArgument(0));
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        // Always injected in the application: with the outbox the ingest runs as one transaction.
        offlineSyncService.setTransactionManager(transactionManagerStub());
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.DEVICE_ID, migrationDevice);
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("hh-lane-outbox", "txn-lane-outbox")));

        offlineSyncService.createOfflineSync(request);

        ArgumentCaptor<List<OfflineSync>> rows = ArgumentCaptor.forClass(List.class);
        verify(outbox, atLeastOnce()).saveAllAndEnqueue(rows.capture());
        List<OfflineSync> handedOver = rows.getAllValues().stream().flatMap(List::stream).toList();
        org.junit.jupiter.api.Assertions.assertFalse(handedOver.isEmpty());
        handedOver.forEach(row -> assertEquals(migrationDevice, row.getDeviceId()));
        verify(producerService, never()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    void consumerRetryOfAMigrationRowIsEnqueuedWithItsDeviceIdAndNotPublishedDirectly()
            throws JsonProcessingException {
        String migrationDevice = "b1e0c790-b228-4b38-b2ea-7316f69d11c3";
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setIsActive(Boolean.FALSE);
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        row.setDeviceId(migrationDevice);
        row.setRetryAttempts(1);
        stubClaimedHousehold(row, household, created);
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        when(objectMapper.writeValueAsString(any())).thenReturn("[{\"payload\":\"{}\"}]");
        when(spiceServiceApiInterface.updatePatientDeceased(anyString(), eq(Constants.CLIENT), any()))
                .thenThrow(new RuntimeException("member update failed"));

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        verify(outbox).enqueueConsumerRetry(eq(row.getId()), anyString(), eq(String.valueOf(row.getId())),
                isNull(), eq(migrationDevice), eq(2));
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
    }

    @Test
    void processRequestQueueSkipsDuplicateWhenAlreadySuccess() {
        OfflineSync row = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null,
                Constants.HOUSEHOLD, Constants.SUCCESS);
        row.setId(5L);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(5L)).thenReturn(row);

        offlineSyncService.processRequestQueue("{}", TestDataProvider.getMessageHeader(5L));

        verify(offlineSyncRepository, never()).save(any());
        verify(spiceServiceApiInterface, never()).createHouseHold(any(), any(), any());
    }


    @Test
    void theDirectPublishFeatureFlagIsOffUnlessConfigured() {
        assertFalse((Boolean) ReflectionTestUtils.getField(offlineSyncService, "directPublishEnabled"));
    }

    /** The direct-publish feature changes only the ingest path: a consumer retry still needs the outbox's backoff. */
    @Test
    void consumerRetryStaysOnTheOutboxWithTheDirectPublishFeatureOn() throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, "directPublishEnabled", true);
        OfflineSyncDirectPublisher publisher = mock(OfflineSyncDirectPublisher.class);
        offlineSyncService.setOfflineSyncDirectPublisher(publisher);
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setIsActive(Boolean.FALSE);
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        row.setRetryAttempts(1);
        stubClaimedHousehold(row, household, created);
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        when(objectMapper.writeValueAsString(any())).thenReturn("[{\"payload\":\"{}\"}]");
        when(spiceServiceApiInterface.updatePatientDeceased(anyString(), eq(Constants.CLIENT), any()))
                .thenThrow(new RuntimeException("member update failed"));

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        verify(outbox).enqueueConsumerRetry(eq(row.getId()), anyString(), eq(String.valueOf(row.getId())),
                isNull(), any(), eq(2));
        verifyNoInteractions(publisher);
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
    }

    private static RabbitMqReliabilityProperties reliability(boolean enabled) {
        RabbitMqReliabilityProperties properties = new RabbitMqReliabilityProperties();
        properties.setEnabled(enabled);
        return properties;
    }

    /** Everything stubClaimedHousehold stubs except the processing claim, which must stay untouched when off. */
    private void stubHouseholdProcessingWithoutClaim(OfflineSync row, HouseholdDTO request, HouseholdDTO response)
            throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String payload = TestDataProvider.serializeData(request);
        String bearerToken = StringUtil.concatString(TestConstants.ACCESS_TOKEN);
        ResponseEntity<HouseholdDTO> body = new ResponseEntity<>(response, HttpStatus.OK);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(row.getId())).thenReturn(row);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(TestConstants.ACCESS_TOKEN);
        when(objectMapper.readValue(payload, HouseholdDTO.class)).thenReturn(request);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, request)).thenReturn(body);
        when(spiceServiceApiInterface.updateHouseHold(bearerToken, Constants.CLIENT, request)).thenReturn(body);
    }

    /** UHIS-3190 off: a request is saved and published exactly as before the ticket, with no outbox row. */
    @Test
    void featureOffCreateOfflineSyncPublishesDirectlyOnTheRowsLaneAndWritesNoOutboxRow()
            throws JsonProcessingException {
        String migrationDevice = "b1e0c790-b228-4b38-b2ea-7316f69d11c3";
        offlineSyncService.setReliability(reliability(false));
        stubCreateOfflineSyncDedup();
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(new OfflineSyncLog());
        when(producerService.isMigrationDevice(migrationDevice)).thenReturn(true);
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.DEVICE_ID, migrationDevice);
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("hh-off", "txn-off")));
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");

        offlineSyncService.createOfflineSync(request);

        verifyNoInteractions(outbox);
        verify(offlineSyncRepository, atLeastOnce()).saveAll(any());
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), eq(true));
    }

    @Test
    void featureOffFieldRequestPublishesDirectlyOnTheFieldLane() throws JsonProcessingException {
        offlineSyncService.setReliability(reliability(false));
        stubCreateOfflineSyncDedup();
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(new OfflineSyncLog());
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.DEVICE_ID, "field-device");
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("hh-off-field", "txn-off-field")));
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");

        offlineSyncService.createOfflineSync(request);

        verifyNoInteractions(outbox);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), eq(false));
    }

    /**
     * UHIS-3190 off: a consumer failure re-queues directly on the row's own lane, without the outbox, without
     * a processing claim, and with the original fixed limit of three re-queues.
     */
    @Test
    void featureOffConsumerFailureRequeuesDirectlyOnTheRowsLaneAndIgnoresTheClaimAndTheConfiguredLimit()
            throws JsonProcessingException {
        String migrationDevice = "b1e0c790-b228-4b38-b2ea-7316f69d11c3";
        offlineSyncService.setReliability(reliability(false));
        ReflectionTestUtils.setField(offlineSyncService, "consumerClaimEnabled", true);
        ReflectionTestUtils.setField(offlineSyncService, "consumerMaxRetries", 1);
        when(producerService.isMigrationDevice(migrationDevice)).thenReturn(true);
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setIsActive(Boolean.FALSE);
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        row.setDeviceId(migrationDevice);
        row.setRetryAttempts(1);
        stubHouseholdProcessingWithoutClaim(row, household, created);
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        when(objectMapper.writeValueAsString(any())).thenReturn("[{\"payload\":\"{}\"}]");
        when(spiceServiceApiInterface.updatePatientDeceased(anyString(), eq(Constants.CLIENT), any()))
                .thenThrow(new RuntimeException("member update failed"));

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        assertEquals(Constants.IN_PROGRESS, row.getStatus());
        assertEquals(2, row.getRetryAttempts());
        verifyNoInteractions(outbox);
        verifyNoInteractions(processingClaim);
        verify(producerService).sendMessage(any(), any(), any(), any(), eq(true));
    }

    @Test
    void featureOffRowOutOfRetriesIsMarkedFailedAtTheOriginalLimitOfThree() throws JsonProcessingException {
        offlineSyncService.setReliability(reliability(false));
        ReflectionTestUtils.setField(offlineSyncService, "consumerMaxRetries", 9);
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setIsActive(Boolean.FALSE);
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        row.setRetryAttempts(Constants.DEFAULT_CONSUMER_MAX_RETRIES);
        stubHouseholdProcessingWithoutClaim(row, household, created);
        when(spiceServiceApiInterface.updatePatientDeceased(anyString(), eq(Constants.CLIENT), any()))
                .thenThrow(new RuntimeException("member update failed"));

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        assertEquals(Constants.FAILED, row.getStatus());
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
    }

    /** UHIS-3190 off: a redelivery of a finished row is processed as it was before the ticket, not skipped. */
    @Test
    void featureOffRedeliveryOfAFinishedRowIsNotSkipped() throws JsonProcessingException {
        offlineSyncService.setReliability(reliability(false));
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        row.setStatus(Constants.SUCCESS);
        stubHouseholdProcessingWithoutClaim(row, household, created);

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        verify(spiceServiceApiInterface, atLeastOnce()).createHouseHold(any(), any(), any());
        verifyNoInteractions(processingClaim);
    }

    @Test
    void householdMemberFailureKeepsTheRowRetryableAndKeepsTheFhirId() throws JsonProcessingException {
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setIsActive(Boolean.FALSE);
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        stubClaimedHousehold(row, household, created);
        when(spiceServiceApiInterface.updatePatientDeceased(anyString(), eq(Constants.CLIENT), any()))
                .thenThrow(new RuntimeException("member update failed"));

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        assertEquals(Constants.IN_PROGRESS, row.getStatus());
        assertEquals(TestConstants.FHIR_ID, row.getFhirId());
        assertEquals(1, row.getRetryAttempts());
        verify(offlineSyncRepository, never()).save(argThat(saved -> Constants.SUCCESS.equals(saved.getStatus())
                && row.getId().equals(saved.getId())));
        verify(producerService).sendMessage(any(), any(), any(), any(), anyBoolean());
    }

    @Test
    void consumerRetryIsEnqueuedWithTheAttemptBackoff() throws JsonProcessingException {
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setIsActive(Boolean.FALSE);
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        row.setRetryAttempts(1);
        stubClaimedHousehold(row, household, created);
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        when(objectMapper.writeValueAsString(any())).thenReturn("[{\"payload\":\"{}\"}]");
        when(spiceServiceApiInterface.updatePatientDeceased(anyString(), eq(Constants.CLIENT), any()))
                .thenThrow(new RuntimeException("member update failed"));

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        assertEquals(Constants.IN_PROGRESS, row.getStatus());
        assertEquals(2, row.getRetryAttempts());
        verify(outbox).enqueueConsumerRetry(eq(row.getId()), anyString(), eq(String.valueOf(row.getId())),
                isNull(), any(), eq(2));
        verify(outbox, never()).enqueueExisting(any(), any(), any(), any(), any());
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
    }

    @Test
    void consumerRetryLimitIsTheConfiguredValueNotAFixedThree() throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, "consumerMaxRetries", 1);
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setIsActive(Boolean.FALSE);
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        row.setRetryAttempts(1);
        stubClaimedHousehold(row, household, created);
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        when(spiceServiceApiInterface.updatePatientDeceased(anyString(), eq(Constants.CLIENT), any()))
                .thenThrow(new RuntimeException("member update failed"));

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        assertEquals(Constants.FAILED, row.getStatus());
        assertEquals(1, row.getRetryAttempts());
        verify(outbox, never()).enqueueConsumerRetry(any(), any(), any(), any(), any(), anyInt());
    }

    @Test
    void consumerRetryLimitDefaultsToThreeWhenNothingConfiguresIt() throws JsonProcessingException {
        assertEquals(Constants.DEFAULT_CONSUMER_MAX_RETRIES, ReflectionTestUtils.getField(offlineSyncService,
                "consumerMaxRetries"));
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setIsActive(Boolean.FALSE);
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        row.setRetryAttempts(Constants.DEFAULT_CONSUMER_MAX_RETRIES);
        stubClaimedHousehold(row, household, created);
        OfflineSyncOutboxService outbox = mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(offlineSyncService, "offlineSyncOutboxService", outbox);
        when(spiceServiceApiInterface.updatePatientDeceased(anyString(), eq(Constants.CLIENT), any()))
                .thenThrow(new RuntimeException("member update failed"));

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        assertEquals(Constants.FAILED, row.getStatus());
        verify(outbox, never()).enqueueConsumerRetry(any(), any(), any(), any(), any(), anyInt());
    }

    @Test
    void retryOfAPartialHouseholdUpdatesTheExistingHouseholdAndThenSucceeds() throws JsonProcessingException {
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        HouseholdDTO updated = TestDataProvider.getHouseholdData();
        updated.setId(TestConstants.FHIR_ID);
        updated.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        row.setFhirId(TestConstants.FHIR_ID);
        stubClaimedHousehold(row, household, updated);

        offlineSyncService.processRequestQueue(TestDataProvider.serializeData(household),
                TestDataProvider.getMessageHeader(row.getId()));

        assertEquals(Constants.SUCCESS, row.getStatus());
        verify(spiceServiceApiInterface, never()).createHouseHold(any(), any(), any());
        verify(spiceServiceApiInterface).updateHouseHold(anyString(), eq(Constants.CLIENT),
                argThat(sent -> TestConstants.FHIR_ID.equals(sent.getId())));
        verify(offlineSyncRepository, atLeastOnce()).save(argThat(saved ->
                Constants.IN_PROGRESS.equals(saved.getStatus()) && TestConstants.FHIR_ID.equals(saved.getFhirId())));
    }

    @Test
    void memberLinkFailureRetriesWithoutCreatingAnotherHousehold() throws JsonProcessingException {
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setAssignHousehold(Boolean.TRUE);
        household.getHouseholdMembers().get(Constants.ZERO).setTxnId("member-txn");
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setAssignHousehold(Boolean.TRUE);
        OfflineSync row = householdRow(household);
        OfflineSync[] memberLedger = new OfflineSync[1];
        stubClaimedHousehold(row, household, created);
        when(offlineSyncRepository.findByTxnIdAndIsDeletedFalse("member-txn"))
                .thenAnswer(invocation -> memberLedger[0]);
        when(offlineSyncRepository.save(any(OfflineSync.class))).thenAnswer(invocation -> {
            OfflineSync saved = invocation.getArgument(0);
            if (Constants.HOUSEHOLD_MEMBER.equals(saved.getType())) {
                memberLedger[0] = saved;
            }
            return saved;
        });
        doThrow(new RuntimeException("link failed")).doNothing()
                .when(spiceServiceApiInterface).updateMemberLink(anyString(), eq(Constants.CLIENT), any());
        MessageHeaders headers = TestDataProvider.getMessageHeader(row.getId());
        String payload = TestDataProvider.serializeData(household);

        offlineSyncService.processRequestQueue(payload, headers);

        assertEquals(Constants.IN_PROGRESS, row.getStatus());
        assertEquals(TestConstants.FHIR_ID, row.getFhirId());
        assertEquals(Constants.SUCCESS, memberLedger[0].getStatus());

        offlineSyncService.processRequestQueue(payload, headers);

        assertEquals(Constants.SUCCESS, row.getStatus());
        verify(spiceServiceApiInterface, times(1)).createHouseHold(any(), any(), any());
        verify(spiceServiceApiInterface, times(1)).updateHouseHold(any(), any(), any());
        verify(spiceServiceApiInterface, times(2)).updateMemberLink(anyString(), eq(Constants.CLIENT), any());
        verify(spiceServiceApiInterface, never()).createHouseHoldMember(any(), any(), any());
    }

    @Test
    void completedHouseholdDeliveryDoesNotRunHouseholdProcessing() {
        ReflectionTestUtils.setField(offlineSyncService, "consumerClaimEnabled", true);
        OfflineSync row = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null,
                Constants.HOUSEHOLD, Constants.SUCCESS);
        row.setId(8L);
        row.setFhirId(TestConstants.FHIR_ID);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(8L)).thenReturn(row);

        offlineSyncService.processRequestQueue("{}", TestDataProvider.getMessageHeader(8L));

        verify(processingClaim, never()).claim(anyLong());
        verify(spiceServiceApiInterface, never()).createHouseHold(any(), any(), any());
        verify(spiceServiceApiInterface, never()).updateHouseHold(any(), any(), any());
        verify(spiceServiceApiInterface, never()).updateMemberLink(any(), any(), any());
    }

    @Test
    void retryableRowWithAFhirIdIsNotProcessedByASecondConsumer() {
        ReflectionTestUtils.setField(offlineSyncService, "consumerClaimEnabled", true);
        OfflineSync row = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null,
                Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        row.setId(9L);
        row.setFhirId(TestConstants.FHIR_ID);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(9L)).thenReturn(row);
        when(processingClaim.claim(9L)).thenReturn(OfflineSyncProcessingClaim.Outcome.rejected());

        offlineSyncService.processRequestQueue("{}", TestDataProvider.getMessageHeader(9L));

        verify(spiceServiceApiInterface, never()).createHouseHold(any(), any(), any());
        verify(spiceServiceApiInterface, never()).updateHouseHold(any(), any(), any());
        verify(processingClaim, never()).track(any());
    }

    @Test
    void redeliveryAfterHouseholdCreationResumesTheStoredFhirId() throws JsonProcessingException {
        HouseholdDTO household = TestDataProvider.getHouseholdData();
        household.getHouseholdMembers().get(Constants.ZERO).setIsActive(Boolean.FALSE);
        HouseholdDTO created = TestDataProvider.getHouseholdData();
        created.setId(TestConstants.FHIR_ID);
        created.getHouseholdMembers().get(Constants.ZERO).setId(TestConstants.FHIR_ID);
        OfflineSync row = householdRow(household);
        stubClaimedHousehold(row, household, created);
        when(spiceServiceApiInterface.updatePatientDeceased(anyString(), eq(Constants.CLIENT), any()))
                .thenThrow(new RuntimeException("crash after household creation"))
                .thenReturn(new ResponseEntity<>("ok", HttpStatus.OK));
        MessageHeaders headers = TestDataProvider.getMessageHeader(row.getId());
        String payload = TestDataProvider.serializeData(household);

        offlineSyncService.processRequestQueue(payload, headers);
        assertEquals(Constants.IN_PROGRESS, row.getStatus());
        assertEquals(TestConstants.FHIR_ID, row.getFhirId());

        offlineSyncService.processRequestQueue(payload, headers);

        assertEquals(Constants.SUCCESS, row.getStatus());
        verify(spiceServiceApiInterface, times(1)).createHouseHold(any(), any(), any());
        verify(spiceServiceApiInterface).updateHouseHold(anyString(), eq(Constants.CLIENT),
                argThat(sent -> TestConstants.FHIR_ID.equals(sent.getId())));
    }

    private OfflineSync householdRow(HouseholdDTO household) {
        OfflineSync row = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                TestDataProvider.convertToHashMap(household), null, Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        row.setRetryAttempts(0);
        return row;
    }

    private void stubClaimedHousehold(OfflineSync row, HouseholdDTO request, HouseholdDTO response)
            throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, "consumerClaimEnabled", true);
        ReflectionTestUtils.setField(offlineSyncService, TestConstants.USERNAME_KEY, TestConstants.USERNAME);
        String payload = TestDataProvider.serializeData(request);
        String bearerToken = StringUtil.concatString(TestConstants.ACCESS_TOKEN);
        ResponseEntity<HouseholdDTO> body = new ResponseEntity<>(response, HttpStatus.OK);
        when(processingClaim.claim(row.getId())).thenReturn(
                new OfflineSyncProcessingClaim.Outcome(row.getId(), new Date(), null));
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(row.getId())).thenReturn(row);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(TestConstants.USERNAME)).thenReturn(TestConstants.ACCESS_TOKEN);
        when(objectMapper.readValue(payload, HouseholdDTO.class)).thenReturn(request);
        when(spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, request)).thenReturn(body);
        when(spiceServiceApiInterface.updateHouseHold(bearerToken, Constants.CLIENT, request)).thenReturn(body);
    }

    @Test
    void processRequestQueueSkipsDuplicateWhileAnotherConsumerHoldsTheClaim() {
        ReflectionTestUtils.setField(offlineSyncService, "consumerClaimEnabled", true);
        OfflineSync row = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null,
                Constants.HOUSEHOLD, Constants.IN_PROGRESS);
        row.setId(6L);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(6L)).thenReturn(row);
        when(processingClaim.claim(6L)).thenReturn(OfflineSyncProcessingClaim.Outcome.rejected());

        offlineSyncService.processRequestQueue("{}", TestDataProvider.getMessageHeader(6L));

        verify(spiceServiceApiInterface, never()).createHouseHold(any(), any(), any());
        verify(processingClaim, never()).track(any());
    }

    @Test
    void processRequestQueueDoesNotRetryWhenTheProcessingLeaseWasLost() {
        ReflectionTestUtils.setField(offlineSyncService, "consumerClaimEnabled", true);
        OfflineSync row = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null,
                "NotAQueueType", Constants.IN_PROGRESS);
        row.setId(6L);
        row.setRetryAttempts(0);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(6L)).thenReturn(row);
        when(processingClaim.claim(6L)).thenReturn(new OfflineSyncProcessingClaim.Outcome(6L, new Date(), null));
        when(offlineSyncRepository.save(any(OfflineSync.class)))
                .thenThrow(new OfflineSyncProcessingClaim.StaleProcessingClaimException(6L));

        offlineSyncService.processRequestQueue("{}", TestDataProvider.getMessageHeader(6L));

        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
        verify(processingClaim).release(6L);
        verify(processingClaim).stopTracking();
    }

    // ---- UHIS-3483: consumer adopts the ledger row when its insert lost the txn_id race ----

    private OfflineSync builtAssessment(String txnId, String marker) {
        OfflineSync built = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                new HashMap<>(Map.of("marker", marker)), new Date(), Constants.ASSESSMENT, Constants.IN_PROGRESS);
        built.setId(null);
        built.setTxnId(txnId);
        built.setReferenceId("ref-" + marker);
        return built;
    }

    private OfflineSync ledgerRow(Long id, String txnId, String status) {
        OfflineSync ledger = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                new HashMap<>(Map.of("marker", "ledger")), null, Constants.ASSESSMENT, status);
        ledger.setId(id);
        ledger.setTxnId(txnId);
        ledger.setReferenceId("ledger-ref");
        return ledger;
    }

    @SuppressWarnings("unchecked")
    private List<OfflineSync> adoptConflictingLedgerRows(List<OfflineSync> constructed, List<OfflineSync> saved) {
        return ReflectionTestUtils.invokeMethod(offlineSyncService, "adoptConflictingLedgerRows",
                constructed, saved, "1.9.0", "device-9");
    }

    @Test
    void droppedTxnIdWithInProgressLedgerRowIsAdoptedAndRefreshed() {
        OfflineSync built = builtAssessment("txn-race", "fresh");
        OfflineSync ledger = ledgerRow(8877856L, "txn-race", Constants.IN_PROGRESS);
        when(offlineSyncRepository.findByTxnIdAndIsDeletedFalse("txn-race")).thenReturn(ledger);

        List<OfflineSync> adopted = adoptConflictingLedgerRows(List.of(built), List.of());

        assertEquals(1, adopted.size());
        assertSame(ledger, adopted.getFirst());
        assertEquals("fresh", ledger.getRequestData().get("marker"));
        assertEquals("ref-fresh", ledger.getReferenceId());
        assertEquals("1.9.0", ledger.getAppVersion());
        assertEquals("device-9", ledger.getDeviceId());
        assertEquals(Constants.IN_PROGRESS, ledger.getStatus());
    }

    @Test
    void droppedTxnIdWithSuccessfulLedgerRowIsNotProcessedAgain() {
        OfflineSync built = builtAssessment("txn-done", "fresh");
        OfflineSync ledger = ledgerRow(11L, "txn-done", Constants.SUCCESS);
        when(offlineSyncRepository.findByTxnIdAndIsDeletedFalse("txn-done")).thenReturn(ledger);

        List<OfflineSync> adopted = adoptConflictingLedgerRows(List.of(built), List.of());

        assertTrue(adopted.isEmpty());
        assertEquals("ledger", ledger.getRequestData().get("marker"));
    }

    @Test
    void insertedRowsAreNeverLookedUpOrAdopted() {
        OfflineSync inserted = builtAssessment("txn-new", "new");
        inserted.setId(5L);

        List<OfflineSync> adopted = adoptConflictingLedgerRows(List.of(inserted), List.of(inserted));

        assertTrue(adopted.isEmpty());
        verify(offlineSyncRepository, never()).findByTxnIdAndIsDeletedFalse(anyString());
    }

    @Test
    void rowsWithoutTxnIdAreIgnored() {
        OfflineSync legacy = builtAssessment(null, "legacy");
        OfflineSync blank = builtAssessment("  ", "blank");

        List<OfflineSync> adopted = adoptConflictingLedgerRows(List.of(legacy, blank), List.of());

        assertTrue(adopted.isEmpty());
        verify(offlineSyncRepository, never()).findByTxnIdAndIsDeletedFalse(anyString());
    }

    @Test
    void missingLedgerRowAfterDroppedInsertIsSkippedWithoutFailing() {
        OfflineSync built = builtAssessment("txn-gone", "fresh");
        when(offlineSyncRepository.findByTxnIdAndIsDeletedFalse("txn-gone")).thenReturn(null);

        List<OfflineSync> adopted = adoptConflictingLedgerRows(List.of(built), List.of());

        assertTrue(adopted.isEmpty());
    }

    @Test
    void sameTxnIdTwiceInOneBatchIsAdoptedOnce() {
        OfflineSync first = builtAssessment("txn-twice", "first");
        OfflineSync second = builtAssessment("txn-twice", "second");
        OfflineSync ledger = ledgerRow(21L, "txn-twice", Constants.IN_PROGRESS);
        when(offlineSyncRepository.findByTxnIdAndIsDeletedFalse("txn-twice")).thenReturn(ledger);

        List<OfflineSync> adopted = adoptConflictingLedgerRows(List.of(first, second), List.of());

        assertEquals(1, adopted.size());
        verify(offlineSyncRepository, times(1)).findByTxnIdAndIsDeletedFalse("txn-twice");
    }

    @Test
    void failedLedgerRowIsAdoptedLikeTheFirstLookupDoes() {
        OfflineSync built = builtAssessment("txn-failed", "fresh");
        OfflineSync ledger = ledgerRow(31L, "txn-failed", Constants.FAILED);
        when(offlineSyncRepository.findByTxnIdAndIsDeletedFalse("txn-failed")).thenReturn(ledger);

        List<OfflineSync> adopted = adoptConflictingLedgerRows(List.of(built), List.of());

        assertEquals(1, adopted.size());
        assertEquals("fresh", ledger.getRequestData().get("marker"));
    }

    // ---- UHIS 1.10 / UHIS-3483: flag-ON ingest is one transaction (queued rows + outbox + txnId ledgers) ----

    private PlatformTransactionManager ingestTransactionManager;

    private OfflineSyncOutboxService ingestOutbox;

    private final List<Long> idsAtEnqueue = new ArrayList<>();

    private static PlatformTransactionManager transactionManagerStub() {
        PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
        when(transactionManager.getTransaction(any())).thenAnswer(invocation -> new SimpleTransactionStatus());
        return transactionManager;
    }

    private void enableAtomicIngest() {
        stubCreateOfflineSyncDedup();
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenAnswer(AdditionalAnswers.returnsFirstArg());
        ingestTransactionManager = transactionManagerStub();
        ingestOutbox = mock(OfflineSyncOutboxService.class);
        when(ingestOutbox.saveAllAndEnqueue(any())).thenAnswer(invocation -> {
            List<OfflineSync> rows = invocation.getArgument(0);
            long id = 500L;
            for (OfflineSync row : rows) {
                idsAtEnqueue.add(row.getId());
                row.setId(id++);
            }
            return rows;
        });
        offlineSyncService.setOfflineSyncOutboxService(ingestOutbox);
        offlineSyncService.setTransactionManager(ingestTransactionManager);
    }

    private static Map<String, Object> ingestAssessment(String txnId) {
        Map<String, Object> encounter = new HashMap<>();
        encounter.put(Constants.MEMBER_ID, "member-1");
        encounter.put(Constants.PROVENANCE, new HashMap<>());
        Map<String, Object> assessment = new HashMap<>();
        assessment.put(Constants.TXN_ID, txnId);
        assessment.put(Constants.REFERENCE_ID, "ref-" + txnId);
        assessment.put(Constants.UPDATED_AT, 1L);
        assessment.put(Constants.ENCOUNTER, encounter);
        return assessment;
    }

    private static Map<String, Object> ingestRequest(String txnId) {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.ASSESSMENTS, new ArrayList<>(List.of(ingestAssessment(txnId))));
        request.put(Constants.FOLLOW_UPS, new ArrayList<>());
        return request;
    }

    @Test
    void flagOnIngestSavesMapOutboxAndLedgerInsideOneTransactionBeforeItCommits() {
        enableAtomicIngest();

        offlineSyncService.createOfflineSync(ingestRequest("txn-one"));

        InOrder order = inOrder(ingestTransactionManager, ingestOutbox, offlineSyncRepository);
        order.verify(ingestTransactionManager).getTransaction(any());
        order.verify(ingestOutbox).saveAllAndEnqueue(any());
        order.verify(offlineSyncRepository).saveAll(any());
        order.verify(offlineSyncRepository).flush();
        order.verify(ingestTransactionManager).commit(any());
        verify(ingestTransactionManager, never()).rollback(any());
        List<OfflineSync> ledgers = capturedSaveAllRows(Constants.ASSESSMENT, Constants.IN_PROGRESS);
        assertEquals(1, ledgers.size());
        assertEquals("txn-one", ledgers.getFirst().getTxnId());
        verify(producerService, never()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    void ingestCollisionRollsBackTheWholeUnitAndTheRetryDropsTheClaimedTxnId() {
        enableAtomicIngest();
        when(offlineSyncRepository.findClaimedTxnIds(any())).thenReturn(List.of()).thenReturn(List.of("txn-race"));
        when(offlineSyncRepository.saveAll(any()))
                .thenThrow(new DataIntegrityViolationException("idx_offline_sync_txn_id_unique"));

        offlineSyncService.createOfflineSync(ingestRequest("txn-race"));

        verify(ingestTransactionManager, times(1)).rollback(any());
        verify(ingestTransactionManager, times(1)).commit(any());
        verify(ingestOutbox, times(2)).saveAllAndEnqueue(any());
        // The retry persists the map row fresh: the rolled-back attempt's identity id was cleared.
        assertEquals(java.util.Arrays.asList(null, null), idsAtEnqueue);
        // The retry's pre-check sees the txnId the other request committed, so no ledger insert is attempted.
        verify(offlineSyncRepository, times(1)).saveAll(any());
    }

    @Test
    void ingestThatKeepsCollidingFailsTheRequestAfterTheBoundedAttemptsWithoutCommitting() {
        enableAtomicIngest();
        when(offlineSyncRepository.findClaimedTxnIds(any())).thenReturn(List.of());
        when(offlineSyncRepository.saveAll(any()))
                .thenThrow(new DataIntegrityViolationException("idx_offline_sync_txn_id_unique"));
        Map<String, Object> request = ingestRequest("txn-hot");

        assertThrows(ServicesException.class, () -> offlineSyncService.createOfflineSync(request));

        verify(ingestTransactionManager, times(Constants.INGEST_TRANSACTION_MAX_ATTEMPTS)).rollback(any());
        verify(ingestTransactionManager, never()).commit(any());
        verify(ingestOutbox, times(Constants.INGEST_TRANSACTION_MAX_ATTEMPTS)).saveAllAndEnqueue(any());
    }

    @Test
    void claimedTxnIdIsDroppedBeforeInsertSoASoftDeletedHolderNeverCausesACollision() {
        enableAtomicIngest();
        when(offlineSyncRepository.findClaimedTxnIds(any())).thenReturn(List.of("txn-deleted"));

        offlineSyncService.createOfflineSync(ingestRequest("txn-deleted"));

        verify(offlineSyncRepository, never()).saveAll(any());
        verify(ingestTransactionManager, times(1)).commit(any());
        verify(ingestTransactionManager, never()).rollback(any());
    }

    @Test
    void flagOffIngestKeepsItsSeparateSavesAndNeverOpensTheIngestTransaction() throws JsonProcessingException {
        enableAtomicIngest();
        offlineSyncService.setReliability(reliability(false));
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");

        offlineSyncService.createOfflineSync(ingestRequest("txn-off"));

        verifyNoInteractions(ingestTransactionManager, ingestOutbox);
        verify(offlineSyncRepository, never()).findClaimedTxnIds(any());
        assertEquals(1, capturedSaveAllRows(Constants.ASSESSMENT, Constants.IN_PROGRESS).size());
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    // ---- Direct publish with outbox fallback (feature flag app.outbox.direct-publish.enabled=true) ----

    private OfflineSyncDirectPublisher directPublisher;

    /** The flag-on ingest with the direct-publish feature on: no outbox row at ingest, direct publish after commit. */
    private void enableDirectIngest() {
        enableAtomicIngest();
        ReflectionTestUtils.setField(offlineSyncService, "directPublishEnabled", true);
        directPublisher = mock(OfflineSyncDirectPublisher.class);
        offlineSyncService.setOfflineSyncDirectPublisher(directPublisher);
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> {
            List<OfflineSync> rows = invocation.getArgument(0);
            long id = 700L;
            for (OfflineSync row : rows) {
                row.setId(id++);
            }
            return rows;
        });
    }

    private Map<String, Object> directRequest(Map<String, Object> request) {
        request.put(Constants.DEVICE_ID, "direct-device");
        return request;
    }

    @SuppressWarnings("unchecked")
    private List<OfflineSync> publishedRows() {
        ArgumentCaptor<List<OfflineSync>> rows = ArgumentCaptor.forClass(List.class);
        verify(directPublisher).publish(rows.capture(), eq("direct-device"));
        return rows.getValue();
    }

    @Test
    void directModeSavesRowsAndLedgersInOneTransactionWithoutAnOutboxRowAndPublishesAfterTheCommit() {
        enableDirectIngest();

        offlineSyncService.createOfflineSync(directRequest(ingestRequest("txn-direct")));

        InOrder order = inOrder(ingestTransactionManager, offlineSyncRepository, directPublisher);
        order.verify(ingestTransactionManager).getTransaction(any());
        order.verify(offlineSyncRepository, times(2)).saveAll(any());
        order.verify(offlineSyncRepository).flush();
        order.verify(ingestTransactionManager).commit(any());
        order.verify(directPublisher).publish(any(), eq("direct-device"));
        verify(ingestTransactionManager, never()).rollback(any());
        verifyNoInteractions(ingestOutbox);
        verify(producerService, never()).sendBulkMessage(any(), any(), anyBoolean());
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
        List<OfflineSync> published = publishedRows();
        assertEquals(1, published.size());
        assertEquals(Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP, published.getFirst().getType());
        assertNotNull(published.getFirst().getId());
        // The txnId ledger is persisted with the queued row and is never published.
        assertEquals(1, capturedSaveAllRows(Constants.ASSESSMENT, Constants.IN_PROGRESS).size());
    }

    @Test
    void directModeRequestSucceedsWhatEverTheBrokerDoesBecauseThePublisherNeverThrowsForIt() {
        enableDirectIngest();
        ArgumentCaptor<OfflineSyncLog> log = ArgumentCaptor.forClass(OfflineSyncLog.class);

        offlineSyncService.createOfflineSync(directRequest(ingestRequest("txn-ok")));

        verify(offlineSyncLogRepository, atLeastOnce()).save(log.capture());
        assertEquals(Constants.SUCCESS, log.getValue().getStatus());
    }

    @Test
    void directModePublishesOnceAfterACollisionRetryAndNeverForTheRolledBackAttempt() {
        enableDirectIngest();
        when(offlineSyncRepository.findClaimedTxnIds(any())).thenReturn(List.of());
        org.mockito.Mockito.doThrow(new DataIntegrityViolationException("idx_offline_sync_txn_id_unique"))
                .doAnswer(invocation -> invocation.getArgument(0))
                .when(offlineSyncRepository).saveAll(any());

        offlineSyncService.createOfflineSync(directRequest(ingestRequest("txn-race-direct")));

        InOrder order = inOrder(ingestTransactionManager, directPublisher);
        order.verify(ingestTransactionManager).rollback(any());
        order.verify(ingestTransactionManager).commit(any());
        order.verify(directPublisher).publish(any(), eq("direct-device"));
        verify(directPublisher, times(1)).publish(any(), any());
    }

    @Test
    void directModeIngestThatNeverCommitsPublishesNothing() {
        enableDirectIngest();
        when(offlineSyncRepository.findClaimedTxnIds(any())).thenReturn(List.of());
        org.mockito.Mockito.doThrow(new DataIntegrityViolationException("idx_offline_sync_txn_id_unique"))
                .when(offlineSyncRepository).saveAll(any());
        Map<String, Object> request = directRequest(ingestRequest("txn-hot-direct"));

        assertThrows(ServicesException.class, () -> offlineSyncService.createOfflineSync(request));

        verify(ingestTransactionManager, never()).commit(any());
        verifyNoInteractions(directPublisher);
    }

    @Test
    void directModeKeepsTheIngestTxnIdDedupExactlyAsTheOutboxModeDoes() {
        // A txnId another request claimed in the meantime drops only its ledger row. The map row carries no txnId
        // of its own, so it is still saved and queued, as in the outbox-only mode; the consumer resolves the item
        // against the existing ledger.
        enableDirectIngest();
        when(offlineSyncRepository.findClaimedTxnIds(any())).thenReturn(List.of("txn-claimed"));

        offlineSyncService.createOfflineSync(directRequest(ingestRequest("txn-claimed")));

        verify(offlineSyncRepository, times(1)).saveAll(any());
        assertEquals(List.of(), capturedSaveAllRows(Constants.ASSESSMENT));
        verify(ingestTransactionManager, times(1)).commit(any());
        List<OfflineSync> published = publishedRows();
        assertEquals(1, published.size());
        assertEquals(Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP, published.getFirst().getType());
        assertNull(published.getFirst().getTxnId());
    }

    @Test
    void directModeSkipsATxnIdAlreadyIngestedByAnEarlierRequest() {
        enableDirectIngest();
        when(offlineSyncRepository.findExistingTxnIds(any())).thenReturn(List.of("txn-earlier"));

        offlineSyncService.createOfflineSync(directRequest(ingestRequest("txn-earlier")));

        verifyNoInteractions(directPublisher);
        verify(offlineSyncRepository, never()).saveAll(any());
    }

    @Test
    void directModeSavesAndPublishesARowWithoutATxnIdAndWritesNoLedgerForIt() {
        enableDirectIngest();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("hh-no-txn", null)));

        offlineSyncService.createOfflineSync(directRequest(request));

        List<OfflineSync> published = publishedRows();
        assertEquals(1, published.size());
        assertEquals(Constants.HOUSEHOLD, published.getFirst().getType());
        assertNull(published.getFirst().getTxnId());
        verify(offlineSyncRepository, times(1)).saveAll(any());
        verifyNoInteractions(ingestOutbox);
    }

    @Test
    void directModePublishesEveryRowOfALargeRequestInOneCallAndLeavesTheBatchingToThePublisher() {
        enableDirectIngest();
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        List<Map<String, Object>> households = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            households.add(householdPayload("hh-many-" + i, "txn-many-" + i));
        }
        request.put(Constants.HOUSEHOLDS, households);

        offlineSyncService.createOfflineSync(directRequest(request));

        assertEquals(12, publishedRows().size());
    }

    @Test
    void featureFlagOffKeepsTheOutboxOnlyIngestAndNeverCallsTheDirectPublisher() {
        enableAtomicIngest();
        directPublisher = mock(OfflineSyncDirectPublisher.class);
        offlineSyncService.setOfflineSyncDirectPublisher(directPublisher);

        offlineSyncService.createOfflineSync(ingestRequest("txn-outbox-only"));

        verify(ingestOutbox, atLeastOnce()).saveAllAndEnqueue(any());
        verifyNoInteractions(directPublisher);
        verify(producerService, never()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    void reliabilityOffNeverCallsTheDirectPublisherEvenWithTheFeatureFlagOn() throws JsonProcessingException {
        enableDirectIngest();
        offlineSyncService.setReliability(reliability(false));
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");

        offlineSyncService.createOfflineSync(directRequest(ingestRequest("txn-off-direct")));

        verifyNoInteractions(directPublisher, ingestOutbox, ingestTransactionManager);
        verify(producerService, atLeastOnce()).sendBulkMessage(any(), any(), anyBoolean());
    }

    @Test
    void theDirectPublisherIsOptionalBecauseItOnlyExistsWithTheFlagOn() throws NoSuchMethodException {
        org.springframework.beans.factory.annotation.Autowired autowired = OfflineSyncServiceImpl.class
                .getMethod("setOfflineSyncDirectPublisher", OfflineSyncDirectPublisher.class)
                .getAnnotation(org.springframework.beans.factory.annotation.Autowired.class);
        assertNotNull(autowired);
        assertFalse(autowired.required());
    }

    // ---- UHIS-3483: a child row is processed only under its own atomic processing claim ----

    private static OfflineSync nestedRow(long id, String status) {
        OfflineSync row = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID,
                new HashMap<>(Map.of("marker", "child")), null, Constants.ASSESSMENT, status);
        row.setId(id);
        row.setTxnId("txn-" + id);
        return row;
    }

    @Test
    void childHeldByAnotherConsumerIsSkippedWithoutBeingSentToSpiceService() throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, "consumerClaimEnabled", true);
        OfflineSync row = nestedRow(42L, Constants.IN_PROGRESS);
        when(processingClaim.claimNested(42L)).thenReturn(OfflineSyncProcessingClaim.Outcome.rejected());

        ReflectionTestUtils.invokeMethod(offlineSyncService, "processNestedRow", row, Constants.ASSESSMENT, "error");

        verify(objectMapper, never()).writeValueAsString(any());
        verify(spiceServiceApiInterface, never()).createAssessment(any(), any(), any());
        verify(processingClaim, never()).endNested(anyLong(), anyBoolean());
    }

    @Test
    void claimedFailedChildIsMovedBackToInProgressAndItsLeaseIsReleasedWhenItIsNotFinished()
            throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, "consumerClaimEnabled", true);
        OfflineSync row = nestedRow(43L, Constants.FAILED);
        Date ownedAt = new Date();
        when(processingClaim.claimNested(43L)).thenReturn(new OfflineSyncProcessingClaim.Outcome(43L, ownedAt, null));
        when(objectMapper.writeValueAsString(row.getRequestData())).thenThrow(new JsonProcessingException("boom") {
        });

        ReflectionTestUtils.invokeMethod(offlineSyncService, "processNestedRow", row, Constants.ASSESSMENT, "error");

        assertEquals(Constants.IN_PROGRESS, row.getStatus());
        assertSame(ownedAt, row.getProcessingStartedAt());
        verify(processingClaim).endNested(43L, true);
    }

    @Test
    void childIsProcessedWithoutAClaimWhenClaimingIsOff() throws JsonProcessingException {
        OfflineSync row = nestedRow(44L, Constants.IN_PROGRESS);
        when(objectMapper.writeValueAsString(row.getRequestData())).thenThrow(new JsonProcessingException("boom") {
        });

        ReflectionTestUtils.invokeMethod(offlineSyncService, "processNestedRow", row, Constants.ASSESSMENT, "error");

        verify(objectMapper).writeValueAsString(row.getRequestData());
        verify(processingClaim, never()).claimNested(anyLong());
        verify(processingClaim, never()).endNested(anyLong(), anyBoolean());
    }

    // ---- I-1 / UHIS-3483: a Failed Sync retry of a child row is processed although its parent finished ----

    private static final long PARENT_ID = 99L;

    private static final long CHILD_ID = 100L;

    private static MessageHeaders childReplayHeaders() {
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, PARENT_ID);
        headers.put(Constants.FIELD_CHILD_REPLAY, Boolean.TRUE.toString());
        return new MessageHeaders(headers);
    }

    private static OfflineSync parentMap(String status) {
        OfflineSync parent = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null,
                Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP, status);
        parent.setId(PARENT_ID);
        parent.setRetryAttempts(0);
        return parent;
    }

    private static AssessmentDTO strandedAssessment() {
        AssessmentDTO assessment = TestDataProvider.getAssessmentData();
        EncounterDetailsDTO encounter = TestDataProvider.getEncounterDetailsDTO();
        encounter.setProvenance(TestDataProvider.getProvenance());
        assessment.setEncounter(encounter);
        assessment.setTxnId("txn-stranded");
        return assessment;
    }

    private static MemberAssessmentFollowupMapDTO envelopeOf(List<AssessmentDTO> assessments) {
        MemberAssessmentFollowupMapDTO envelope = new MemberAssessmentFollowupMapDTO();
        envelope.setHouseholdMemberId(TestConstants.PATIENT_ID);
        envelope.setAssessments(new ArrayList<>(assessments));
        envelope.setFollowUps(null);
        return envelope;
    }

    @Test
    void childReplayOfASuccessParentProcessesTheStrandedChildAndLeavesTheParentUntouched()
            throws JsonProcessingException {
        ReflectionTestUtils.setField(offlineSyncService, "consumerClaimEnabled", true);
        stubAccessTokenFromRedis();
        OfflineSync parent = parentMap(Constants.SUCCESS);
        OfflineSync child = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null,
                Constants.ASSESSMENT, Constants.IN_PROGRESS);
        child.setId(CHILD_ID);
        child.setTxnId("txn-stranded");
        child.setRetryAttempts(0);
        AssessmentDTO assessment = strandedAssessment();
        AssessmentDTO created = new AssessmentDTO();
        created.setId("fhir-100");
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(PARENT_ID)).thenReturn(parent);
        when(objectMapper.readValue("envelope", MemberAssessmentFollowupMapDTO.class))
                .thenReturn(envelopeOf(List.of(assessment)));
        when(offlineSyncRepository.findByTxnIdAndIsDeletedFalse("txn-stranded")).thenReturn(child);
        when(objectMapper.convertValue(any(AssessmentDTO.class), any(TypeReference.class))).thenReturn(new HashMap<>());
        when(processingClaim.claimNested(CHILD_ID))
                .thenReturn(new OfflineSyncProcessingClaim.Outcome(CHILD_ID, new Date(), null));
        when(objectMapper.writeValueAsString(any())).thenReturn("child");
        when(objectMapper.readValue("child", AssessmentDTO.class)).thenReturn(assessment);
        when(spiceServiceApiInterface.createAssessment(any(), any(), any())).thenReturn(ResponseEntity.ok(created));

        offlineSyncService.processRequestQueue("envelope", childReplayHeaders());

        verify(spiceServiceApiInterface, times(1)).createAssessment(any(), any(), any());
        assertEquals(Constants.SUCCESS, child.getStatus());
        assertEquals("fhir-100", child.getFhirId());
        verify(processingClaim).endNested(CHILD_ID, false);
        // The parent is only the envelope's address: never claimed, saved or re-counted.
        verify(processingClaim, never()).claim(anyLong());
        verify(offlineSyncRepository, never()).save(argThat(row -> Long.valueOf(PARENT_ID).equals(row.getId())));
        assertEquals(Constants.SUCCESS, parent.getStatus());
        assertEquals(0, parent.getRetryAttempts());
        verify(processingClaim).stopTracking();
    }

    @Test
    void childReplayWhoseChildAlreadySucceededCreatesNothing() throws JsonProcessingException {
        OfflineSync parent = parentMap(Constants.SUCCESS);
        OfflineSync done = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null,
                Constants.ASSESSMENT, Constants.SUCCESS);
        done.setId(CHILD_ID);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(PARENT_ID)).thenReturn(parent);
        when(objectMapper.readValue("envelope", MemberAssessmentFollowupMapDTO.class))
                .thenReturn(envelopeOf(List.of(strandedAssessment())));
        when(offlineSyncRepository.findByTxnIdAndIsDeletedFalse("txn-stranded")).thenReturn(done);

        offlineSyncService.processRequestQueue("envelope", childReplayHeaders());

        verify(spiceServiceApiInterface, never()).createAssessment(any(), any(), any());
        verify(offlineSyncRepository, never()).save(any());
        verify(offlineSyncRepository, never()).saveAll(any());
    }

    @Test
    void failedChildReplayIsLoggedAndNeitherTouchesTheParentNorRequeues() throws JsonProcessingException {
        OfflineSync parent = parentMap(Constants.SUCCESS);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(PARENT_ID)).thenReturn(parent);
        when(objectMapper.readValue("envelope", MemberAssessmentFollowupMapDTO.class))
                .thenThrow(new JsonProcessingException("broken envelope") {
                });

        offlineSyncService.processRequestQueue("envelope", childReplayHeaders());

        verify(offlineSyncRepository, never()).save(any());
        verify(producerService, never()).sendMessage(any(), any(), any(), any(), anyBoolean());
        assertEquals(0, parent.getRetryAttempts());
        assertEquals(Constants.SUCCESS, parent.getStatus());
    }

    @Test
    void childReplayHeaderOnAHouseholdRowKeepsTheDuplicateDeliveryGuard() {
        OfflineSync household = TestDataProvider.getOfflineSync(TestConstants.REQUEST_ID, new HashMap<>(), null,
                Constants.HOUSEHOLD, Constants.SUCCESS);
        household.setId(PARENT_ID);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(PARENT_ID)).thenReturn(household);

        offlineSyncService.processRequestQueue("{}", childReplayHeaders());

        verify(offlineSyncRepository, never()).save(any());
        verify(spiceServiceApiInterface, never()).createHouseHold(any(), any(), any());
    }

    @Test
    void childReplayIsProcessedAsBeforeWhenTheFeatureIsOff() throws JsonProcessingException {
        offlineSyncService.setReliability(reliability(false));
        OfflineSync parent = parentMap(Constants.SUCCESS);
        when(offlineSyncRepository.findByIdAndIsDeletedFalse(PARENT_ID)).thenReturn(parent);
        when(objectMapper.readValue("envelope", MemberAssessmentFollowupMapDTO.class))
                .thenReturn(envelopeOf(List.of()));

        offlineSyncService.processRequestQueue("envelope", childReplayHeaders());

        // Original behaviour with the feature off: the envelope runs on the parent row, which is saved.
        verify(offlineSyncRepository).save(parent);
        verify(processingClaim, never()).claimNested(anyLong());
    }

    /**
     * {@code logPreSyncFailure} is the shared burst-suppression helper every per-user pre-sync
     * failure site calls: a sustained DB/S3 outage must not log a full stack trace for every one of
     * thousands of candidates, but the first failures of a burst (and a later, unrelated burst) still
     * need the trace to diagnose the cause.
     */
    @Nested
    class LogPreSyncFailureBurstSuppression {

        private final int traceLimit = (int) ReflectionTestUtils.getField(OfflineSyncServiceImpl.class,
                "PRE_SYNC_FAILURE_TRACE_LIMIT");

        private final long burstGapNanos = (long) ReflectionTestUtils.getField(OfflineSyncServiceImpl.class,
                "PRE_SYNC_FAILURE_BURST_GAP_NANOS");

        @Test
        void firstFailureOfABurst_logsErrorWithTheThrowable() {
            RuntimeException exception = new RuntimeException("S3 unreachable");

            try (MockedStatic<com.mdtlabs.coreplatform.commonservice.common.logger.Logger> logger =
                         mockStatic(com.mdtlabs.coreplatform.commonservice.common.logger.Logger.class)) {
                ReflectionTestUtils.invokeMethod(offlineSyncService, "logPreSyncFailure", "slice failed", exception);

                logger.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger
                        .logError("slice failed", exception));
                logger.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger
                        .logWarn(anyString()), never());
            }
        }

        @Test
        void failureAfterTheTraceLimitInTheSameBurst_collapsesToOneWarnLine() {
            RuntimeException exception = new RuntimeException("S3 unreachable");
            ReflectionTestUtils.setField(offlineSyncService, "preSyncFailureBurstCount",
                    new AtomicInteger(traceLimit));
            ReflectionTestUtils.setField(offlineSyncService, "preSyncFailureBurstLastNanos",
                    new AtomicLong(System.nanoTime()));

            try (MockedStatic<com.mdtlabs.coreplatform.commonservice.common.logger.Logger> logger =
                         mockStatic(com.mdtlabs.coreplatform.commonservice.common.logger.Logger.class)) {
                ReflectionTestUtils.invokeMethod(offlineSyncService, "logPreSyncFailure", "slice failed", exception);

                logger.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger
                        .logError(anyString(), any(Exception.class)), never());
                logger.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger.logWarn(
                        argThat(message -> message.contains("slice failed")
                                && message.contains("RuntimeException")
                                && message.contains("S3 unreachable"))));
            }
        }

        @Test
        void failureAfterTheBurstGap_resetsTheCountAndLogsErrorAgain() {
            RuntimeException exception = new RuntimeException("S3 unreachable");
            ReflectionTestUtils.setField(offlineSyncService, "preSyncFailureBurstCount",
                    new AtomicInteger(traceLimit + 5));
            ReflectionTestUtils.setField(offlineSyncService, "preSyncFailureBurstLastNanos",
                    new AtomicLong(System.nanoTime() - burstGapNanos - TimeUnit.SECONDS.toNanos(1)));

            try (MockedStatic<com.mdtlabs.coreplatform.commonservice.common.logger.Logger> logger =
                         mockStatic(com.mdtlabs.coreplatform.commonservice.common.logger.Logger.class)) {
                ReflectionTestUtils.invokeMethod(offlineSyncService, "logPreSyncFailure", "slice failed", exception);

                logger.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger
                        .logError("slice failed", exception));
                logger.verify(() -> com.mdtlabs.coreplatform.commonservice.common.logger.Logger
                        .logWarn(anyString()), never());
            }
        }
    }

    /** Runs a feature-off create request for one household and returns every message handed to the producer. */
    @SuppressWarnings("unchecked")
    private List<Message<String>> createFeatureOffAndCaptureMessages() throws JsonProcessingException {
        offlineSyncService.setReliability(reliability(false));
        stubCreateOfflineSyncDedup();
        AtomicLong nextId = new AtomicLong(500);
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> {
            List<OfflineSync> rows = invocation.getArgument(0);
            rows.forEach(row -> row.setId(nextId.incrementAndGet()));
            return rows;
        });
        when(offlineSyncLogRepository.save(any(OfflineSyncLog.class))).thenReturn(new OfflineSyncLog());
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");
        doNothing().when(producerService).sendBulkMessage(any(), any(), anyBoolean());
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_ID, TestConstants.REQUEST_ID);
        request.put(Constants.HOUSEHOLDS, List.of(householdPayload("ref-mdc", "txn-mdc")));

        offlineSyncService.createOfflineSync(request);

        ArgumentCaptor<List<Message<String>>> captor = ArgumentCaptor.forClass(List.class);
        verify(producerService, atLeastOnce()).sendBulkMessage(captor.capture(), any(), anyBoolean());
        return captor.getAllValues().stream().flatMap(List::stream).toList();
    }

    /** UHIS-3151, legacy direct publish: every queued message carries the request's ids; traceID stays the row id. */
    @Test
    void featureOffPublishCarriesTheRequestContextAndKeepsTheNumericTraceId() throws JsonProcessingException {
        MDC.put(MdcFilter.TRACE_ID, "req-create");
        MDC.put(MdcFilter.USER_ID, "42");
        MDC.put(MdcFilter.TENANT_ID, "7");

        List<Message<String>> messages = createFeatureOffAndCaptureMessages();

        assertFalse(messages.isEmpty());
        for (Message<String> message : messages) {
            assertEquals("req-create", message.getHeaders().get(MdcFilter.HEADER_REQUEST_ID));
            assertEquals("42", message.getHeaders().get(MdcFilter.HEADER_USER_ID));
            assertEquals("7", message.getHeaders().get(MdcFilter.HEADER_TENANT_ID));
            Object rowId = message.getHeaders().get(Constants.FIELD_TRACE_ID);
            assertTrue(rowId instanceof Long && (Long) rowId > 500L, "traceID is still the numeric row id: " + rowId);
        }
    }

    @Test
    void featureOffPublishWithoutARequestContextAddsNoCorrelationHeaders() throws JsonProcessingException {
        List<Message<String>> messages = createFeatureOffAndCaptureMessages();

        assertFalse(messages.isEmpty());
        for (Message<String> message : messages) {
            assertNull(message.getHeaders().get(MdcFilter.HEADER_REQUEST_ID));
            assertNull(message.getHeaders().get(MdcFilter.HEADER_USER_ID));
            assertNull(message.getHeaders().get(MdcFilter.HEADER_TENANT_ID));
            assertTrue(message.getHeaders().get(Constants.FIELD_TRACE_ID) instanceof Long);
        }
    }

    /** The consumer's own retry runs in the restored context, so the retried message keeps the original request id. */
    @Test
    @SuppressWarnings("unchecked")
    void consumerRetryMessageKeepsTheRestoredContextAndTheStringTraceId() throws JsonProcessingException {
        offlineSyncService.setReliability(reliability(false));
        when(objectMapper.writeValueAsString(any())).thenReturn("[]");
        MDC.put(MdcFilter.TRACE_ID, "req-original");
        MDC.put(MdcFilter.USER_ID, "42");
        MDC.put(MdcFilter.TENANT_ID, "7");
        MessageHeaders headers = TestDataProvider.getMessageHeader(7L);

        ReflectionTestUtils.invokeMethod(offlineSyncService, "constructAndSendRetryQueue",
                TestConstants.HASH_STRING, headers, new OfflineSync(), 1);

        ArgumentCaptor<Map<String, Object>> attrs = ArgumentCaptor.forClass(Map.class);
        verify(producerService).sendMessage(anyString(), anyString(), attrs.capture(), any(), anyBoolean());
        assertEquals("7", attrs.getValue().get(Constants.FIELD_TRACE_ID));
        assertEquals("req-original", attrs.getValue().get(MdcFilter.HEADER_REQUEST_ID));
        assertEquals("42", attrs.getValue().get(MdcFilter.HEADER_USER_ID));
        assertEquals("7", attrs.getValue().get(MdcFilter.HEADER_TENANT_ID));
    }
}
