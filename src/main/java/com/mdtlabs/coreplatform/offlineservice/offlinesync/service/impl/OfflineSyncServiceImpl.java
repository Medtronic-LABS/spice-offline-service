package com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl;

import java.io.File;
import java.io.FileOutputStream;
import java.net.ConnectException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.mdtlabs.coreplatform.commonservice.common.model.entity.Organization;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.User;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ConsumerData;
import com.mdtlabs.coreplatform.offlineservice.common.dto.CallRegisterDetailDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.CommunityProfileDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.OfflineSyncLogDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PatientDetailsDTO;
import feign.FeignException;
import org.modelmapper.ModelMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.multipart.MultipartFile;

import com.mdtlabs.coreplatform.commonservice.apiinterface.AuthServiceApiInterface;
import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.RoleDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.commonservice.common.ErrorConstants;
import com.mdtlabs.coreplatform.commonservice.common.exception.BadRequestException;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotAcceptableException;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotFoundException;
import com.mdtlabs.coreplatform.commonservice.common.exception.ServicesException;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.CqlApiInterface;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.SpiceServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AncResultDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpCriteria;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberReferenceDataDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberLinkDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberMapDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.MemberAssessmentFollowupMapDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentHistoryItemDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncStatusDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncSummaryDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PatientRequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ProvenanceDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RxBuddyDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SqsResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.TreatmentDetailsDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
import com.mdtlabs.coreplatform.offlineservice.helper.CallRegisterFollowUpMapper;
import com.mdtlabs.coreplatform.offlineservice.helper.HelperService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncLogRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.HouseholdMemberReferenceDataProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.OfflineSyncStatusProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.OfflineSyncSummaryProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

@Service
public class OfflineSyncServiceImpl implements OfflineSyncService {

    ProducerService producerService;

    ObjectMapper objectMapper;

    HelperService helperService;

    OfflineSyncRepository offlineSyncRepository;

    OfflineSyncLogRepository offlineSyncLogRepository;

    private SpiceServiceApiInterface spiceServiceApiInterface;

    private CqlApiInterface cqlApiInterface;

    private AuthServiceApiInterface authServiceApiInterface;

    private RedisTemplate<String, String> redisTemplate;

    private UserRepository userRepository;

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

    @Value("${app.mq-trace-enabled:false}")
    private boolean mqTraceEnabled;

    @Value("${HOSTNAME:local}")
    private String instanceId;

    /**
     * Time-to-live (in seconds) for the in-process FollowUpCriteria cache. The underlying
     * values are derived from @Value-injected static config in spice-service and do not change
     * at runtime, so a long TTL (default 5 min) is safe and removes one Feign round-trip
     * (offline-service → spice-service) per /fetch-synced-data request per appType.
     */
    @Value("${app.follow-up-criteria-cache-ttl-seconds:300}")
    private long followUpCriteriaCacheTtlSeconds;

    /**
     * Cached FollowUpCriteria keyed by appType (lower-cased, blank → "default").
     * Populated lazily on first request and re-validated on TTL expiry.
     */
    private final java.util.concurrent.ConcurrentHashMap<String, CachedFollowUpCriteria> followUpCriteriaCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Simple value holder with an expiry epoch. Kept private + immutable so the cache can
     * be mutated atomically by replacing the map entry (no partial-update races).
     */
    private static final class CachedFollowUpCriteria {
        final FollowUpCriteria value;
        final long expiresAtEpochMs;
        CachedFollowUpCriteria(FollowUpCriteria value, long expiresAtEpochMs) {
            this.value = value;
            this.expiresAtEpochMs = expiresAtEpochMs;
        }
        boolean isFresh() {
            return System.currentTimeMillis() < expiresAtEpochMs;
        }
    }

    private ModelMapper modelMapper = new ModelMapper();

    public OfflineSyncServiceImpl(ProducerService producerService, ObjectMapper objectMapper, HelperService helperService, OfflineSyncRepository offlineSyncRepository,
                                  OfflineSyncLogRepository offlineSyncLogRepository, SpiceServiceApiInterface spiceServiceApiInterface, CqlApiInterface cqlApiInterface,
                                  AuthServiceApiInterface authServiceApiInterface, RedisTemplate<String, String> redisTemplate, UserRepository userRepository) {
        this.producerService = producerService;
        this.objectMapper = objectMapper;
        this.helperService = helperService;
        this.offlineSyncRepository = offlineSyncRepository;
        this.offlineSyncLogRepository = offlineSyncLogRepository;
        this.spiceServiceApiInterface = spiceServiceApiInterface;
        this.cqlApiInterface = cqlApiInterface;
        this.authServiceApiInterface = authServiceApiInterface;
        this.redisTemplate = redisTemplate;
        this.userRepository = userRepository;
    }

    /**
     * {@inheritDoc}
     */
    public void createOfflineSync(Map<String, Object> request) {
        OfflineSyncLog offlineSyncLog = null;
        try {
            offlineSyncLog = logOfflineSync(request, Constants.CREATE_METHOD);
            if (Objects.isNull(request) || Objects.isNull(request.get(Constants.REQUEST_ID))) {
                throw new DataNotAcceptableException(1003);
            }
            String requestId = (String) request.get(Constants.REQUEST_ID);
            if (offlineSyncRepository.existsByRequestIdAndIsDeletedFalse(requestId)) {
                Logger.logInfo("[DEDUP] Skipping duplicate requestId=" + requestId);
                Map<String, Object> responseMap = new LinkedHashMap<>();
                responseMap.put(Constants.MESSAGE, Constants.OFFLINE_CREATE_MESSAGE);
                offlineSyncLog.setStatus(Constants.SUCCESS);
                offlineSyncLog.setResponseData(responseMap);
                return;
            }
            enrichAssessmentsWithReferredSiteIdFromFacilityType(request);
            Logger.logInfo("Constructing message queue");
            List<OfflineSync> offlineSyncs = constructOfflineSync(request);
            if (mqTraceEnabled) {
                Map<String, Long> byType = offlineSyncs.stream()
                        .collect(Collectors.groupingBy(os -> String.valueOf(os.getType()), Collectors.counting()));
                Logger.logInfo(StringUtil.concatString("[MQ-TRACE] createOfflineSync instance=", instanceId,
                        " requestId=", String.valueOf(request.get(Constants.REQUEST_ID)), " constructedRows=",
                        String.valueOf(offlineSyncs.size()), " byType=", String.valueOf(byType),
                        " traceIds=", String.valueOf(offlineSyncs.stream().map(OfflineSync::getId).toList())));
            }
            if (!offlineSyncs.isEmpty()) {
                processMessageEntries(constructMessageEntries(offlineSyncs));
            }
            Map<String, Object> responseMap = new LinkedHashMap<>();
            responseMap.put(Constants.MESSAGE, Constants.OFFLINE_CREATE_MESSAGE);
            offlineSyncLog.setStatus(Constants.SUCCESS);
            offlineSyncLog.setResponseData(responseMap);
        } catch (Exception e) {
            handleSyncException(e, offlineSyncLog);
        } finally {
            if (offlineSyncLog != null) {
                offlineSyncLogRepository.save(offlineSyncLog);
            }
        }
    }

    /**
     * Handles exceptions thrown during offline sync creation.
     * Marks the log as failed, resolves the root cause, logs the error,
     * and re-throws a ServicesException with an appropriate error code.
     *
     * @param e              the exception that was thrown
     * @param offlineSyncLog the sync log entry to update, may be null if logging itself failed
     */
    private void handleSyncException(Exception e, OfflineSyncLog offlineSyncLog) {
        if (offlineSyncLog != null) {
            offlineSyncLog.setStatus(Constants.FAILED);
        }
        Throwable cause = e;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        String errorDetail = cause.getMessage() != null ? cause.getMessage() : e.getMessage();
        if (offlineSyncLog != null) {
            offlineSyncLog.setErrorMessage(errorDetail);
        }
        Logger.logError(ErrorConstants.EXECUTION_EXCEPTION_MESSAGE + e);
        if (cause != e) {
            Logger.logError("Root cause: " + cause.getClass().getSimpleName() + " - " + errorDetail);
        }
        // Use a clearer error when the message queue (RabbitMQ) is unreachable
        boolean queueUnavailable = cause instanceof ConnectException
                || (errorDetail != null && errorDetail.contains("Connection refused"));
        throw new ServicesException(queueUnavailable ? 1009 : 1006, errorDetail);
    }

    /**
     * When mobile sends only referralFacilityType (and no referredSiteId), resolve facility ID by type
     * and set summary.referredSiteId so it is stored in offline_sync and used downstream.
     * Fetches only the required facility by tenant and type (one API call per distinct tenantId+type).
     *
     * @param request - Offline sync request containing assessments
     */
    private void enrichAssessmentsWithReferredSiteIdFromFacilityType(Map<String, Object> request) {
        if (Constants.NON_COMMUNITY.equals(request.get(Constants.APP_TYPE))) {
            return;
        }
        List<Map<String, Object>> assessments = (List<Map<String, Object>>) request.get(Constants.ASSESSMENTS);
        if (Objects.isNull(assessments) || assessments.isEmpty()) {
            return;
        }
        for (Map<String, Object> assessment : assessments) {
            Object summaryObj = assessment.get(Constants.SUMMARY);
            if (!(summaryObj instanceof Map)) {
                continue;
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> summary = (Map<String, Object>) summaryObj;
            String referralFacilityType = (String) summary.get(Constants.REFERRAL_FACILITY_TYPE);
            Object referredSiteIdObj = summary.get(Constants.REFERRED_SITE_ID);
            String referredSiteId = referredSiteIdObj == null ? null : String.valueOf(referredSiteIdObj).trim();
            if (StringUtil.isBlank(referralFacilityType) || StringUtil.isNotBlank(referredSiteId)) {
                continue;
            }
            Long tenantId = getTenantIdFromAssessment(assessment);
            if (tenantId == null) {
                continue;
            }

            // TODO: Remove this after testing
            summary.put(Constants.REFERRED_SITE_ID, String.valueOf(tenantId));
            
        }
    }

    private Long getTenantIdFromAssessment(Map<String, Object> assessment) {
        Object encounterObj = assessment.get(Constants.ENCOUNTER);
        if (!(encounterObj instanceof Map<?, ?> encounter)) {
            return null;
        }
        Object provenanceObj = encounter.get(Constants.PROVENANCE);
        if (!(provenanceObj instanceof Map<?, ?> provenance)) {
            return null;
        }
        Object orgIdObj = provenance.get(Constants.ORGANIZATION_ID);
        if (orgIdObj == null) {
            return null;
        }
        try {
            return orgIdObj instanceof Number ? ((Number) orgIdObj).longValue() : Long.parseLong(String.valueOf(orgIdObj));
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    /**
     * Construct request and save offline sync request.
     *
     * @param request - Offline sync DTO
     * @return - List of Offline Sync
     */
    private List<OfflineSync> constructOfflineSync(Map<String, Object> request) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        List<OfflineSync> txnLedgers = new ArrayList<>();
        String requestId = (String) request.get(Constants.REQUEST_ID);
        String appVersion = (String) request.get(Constants.APP_VERSION_NAME);
        String deviceId = (String) request.get(Constants.DEVICE_ID);
        Set<String> existingTxnIds = findExistingTxnIds(collectTxnIdsFromRequest(request));
        if (Constants.NON_COMMUNITY.equals(request.get(Constants.APP_TYPE))) {
            List<Map<String, Object>> followUps = (List<Map<String, Object>>) request.get(Constants.FOLLOW_UPS);
            if (Objects.nonNull(followUps)) {
                followUps.forEach(this::enrichMapProvenanceSpiceUserIdFromContext);
                offlineSyncs.addAll(constructOfflineFollowupMapData(followUps, requestId, appVersion, deviceId));
            }
        } else {
            addCommunityOfflineSyncs(request, existingTxnIds, requestId, appVersion, deviceId, offlineSyncs, txnLedgers);
        }
        // Persist ledgers for map-nested txnIds but only queue processable rows.
        if (!txnLedgers.isEmpty()) {
            saveOfflineSyncsIdempotent(txnLedgers);
        }
        return saveOfflineSyncsIdempotent(offlineSyncs);
    }

    /**
     * Builds community (household / member / assessment / follow-up / rx buddy) ingest rows.
     */
    private void addCommunityOfflineSyncs(Map<String, Object> request, Set<String> existingTxnIds,
                                          String requestId, String appVersion, String deviceId,
                                          List<OfflineSync> offlineSyncs, List<OfflineSync> txnLedgers) {
        List<Map<String, Object>> households = filterItemsByTxnId(
                (List<Map<String, Object>>) request.get(Constants.HOUSEHOLDS), existingTxnIds);
        List<Map<String, Object>> householdMembers = filterItemsByTxnId(
                (List<Map<String, Object>>) request.get(Constants.HOUSEHOLD_MEMBERS), existingTxnIds);
        List<Map<String, Object>> assessments = filterItemsByTxnId(
                (List<Map<String, Object>>) request.get(Constants.ASSESSMENTS), existingTxnIds);
        List<Map<String, Object>> followUps = filterItemsByTxnId(
                (List<Map<String, Object>>) request.get(Constants.FOLLOW_UPS), existingTxnIds);
        List<Map<String, Object>> householdMemberLinks =
                (List<Map<String, Object>>) request.get(Constants.HOUSEHOLD_MEMBER_LINKS);
        List<Map<String, Object>> rxBuddies = filterItemsByTxnId(
                (List<Map<String, Object>>) request.get(Constants.RX_BUDDIES), existingTxnIds);
        if (!households.isEmpty()) {
            filterNestedHouseholdMembers(households, existingTxnIds);
            offlineSyncs.addAll(constructOfflineHouseholdData(households, requestId, appVersion, deviceId));
            for (Map<String, Object> household : households) {
                txnLedgers.addAll(constructTxnLedgerRows(
                        (List<Map<String, Object>>) household.get(Constants.HOUSEHOLD_MEMBERS),
                        Constants.HOUSEHOLD_MEMBER, requestId, appVersion, deviceId));
            }
        }
        if (!householdMembers.isEmpty()) {
            // Ledger rows claim member txnIds at ingest; map rows are what get queued.
            txnLedgers.addAll(constructTxnLedgerRows(householdMembers, Constants.HOUSEHOLD_MEMBER,
                    requestId, appVersion, deviceId));
            offlineSyncs.addAll(constructOfflineHouseholdMemberMapData(householdMembers, requestId, appVersion, deviceId));
        }
        if (!assessments.isEmpty() || !followUps.isEmpty()) {
            assessments.forEach(this::enrichAssessmentMapProvenanceSpiceUserIdFromContext);
            followUps.forEach(this::enrichMapProvenanceSpiceUserIdFromContext);
            txnLedgers.addAll(constructTxnLedgerRows(assessments, Constants.ASSESSMENT,
                    requestId, appVersion, deviceId));
            txnLedgers.addAll(constructTxnLedgerRows(followUps, Constants.FOLLOW_UP,
                    requestId, appVersion, deviceId));
            offlineSyncs.addAll(constructOfflineMemberAssessmentFollowupMapData(
                    assessments, followUps, requestId, appVersion, deviceId));
        }
        if (Objects.nonNull(householdMemberLinks)) {
            offlineSyncs.addAll(constructOfflineHouseholdMemberLinksData(householdMemberLinks, requestId, appVersion, deviceId));
        }
        if (!rxBuddies.isEmpty()) {
            rxBuddies.forEach(this::enrichMapProvenanceSpiceUserIdFromContext);
            offlineSyncs.addAll(constructOfflineRxBuddies(rxBuddies, requestId, appVersion, deviceId));
        }
    }

    private void filterNestedHouseholdMembers(List<Map<String, Object>> households, Set<String> existingTxnIds) {
        for (Map<String, Object> household : households) {
            List<Map<String, Object>> nestedMembers =
                    (List<Map<String, Object>>) household.get(Constants.HOUSEHOLD_MEMBERS);
            if (Objects.nonNull(nestedMembers)) {
                household.put(Constants.HOUSEHOLD_MEMBERS, filterItemsByTxnId(nestedMembers, existingTxnIds));
            }
        }
    }

    /**
     * Builds non-queued offline_sync rows that claim txnIds for items later expanded from map rows
     * (members / assessments / follow-ups). Enables txnId dedup before the map consumer runs.
     */
    private List<OfflineSync> constructTxnLedgerRows(List<Map<String, Object>> items, String type,
                                                     String requestId, String appVersion, String deviceId) {
        List<OfflineSync> ledgers = new ArrayList<>();
        if (Objects.isNull(items)) {
            return ledgers;
        }
        for (Map<String, Object> item : items) {
            String txnId = extractTxnId(item);
            if (Objects.isNull(txnId)) {
                continue;
            }
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(type);
            offlineSync.setRequestData(item);
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setTxnId(txnId);
            Object referenceId = item.get(Constants.REFERENCE_ID);
            if (Objects.nonNull(referenceId)) {
                offlineSync.setReferenceId(String.valueOf(referenceId));
            }
            offlineSync.setStatus(Constants.IN_PROGRESS);
            ledgers.add(offlineSync);
        }
        return ledgers;
    }

    /**
     * Collects non-blank txnIds from typed items in the create payload (not householdMemberLinks).
     */
    private Set<String> collectTxnIdsFromRequest(Map<String, Object> request) {
        Set<String> txnIds = new HashSet<>();
        List<Map<String, Object>> households = (List<Map<String, Object>>) request.get(Constants.HOUSEHOLDS);
        addTxnIdsFromItems(txnIds, households);
        if (Objects.nonNull(households)) {
            for (Map<String, Object> household : households) {
                addTxnIdsFromItems(txnIds, (List<Map<String, Object>>) household.get(Constants.HOUSEHOLD_MEMBERS));
            }
        }
        addTxnIdsFromItems(txnIds, (List<Map<String, Object>>) request.get(Constants.HOUSEHOLD_MEMBERS));
        addTxnIdsFromItems(txnIds, (List<Map<String, Object>>) request.get(Constants.ASSESSMENTS));
        addTxnIdsFromItems(txnIds, (List<Map<String, Object>>) request.get(Constants.FOLLOW_UPS));
        addTxnIdsFromItems(txnIds, (List<Map<String, Object>>) request.get(Constants.RX_BUDDIES));
        return txnIds;
    }

    private void addTxnIdsFromItems(Set<String> txnIds, List<Map<String, Object>> items) {
        if (Objects.isNull(items)) {
            return;
        }
        for (Map<String, Object> item : items) {
            String txnId = extractTxnId(item);
            if (Objects.nonNull(txnId)) {
                txnIds.add(txnId);
            }
        }
    }

    private String extractTxnId(Map<String, Object> item) {
        if (Objects.isNull(item) || Objects.isNull(item.get(Constants.TXN_ID))) {
            return null;
        }
        return normalizeTxnId(String.valueOf(item.get(Constants.TXN_ID)));
    }

    /**
     * txnId is optional for backward compatibility with older mobile apps.
     * Blank / literal "null" values are treated as absent so they never hit the unique index.
     */
    private String normalizeTxnId(String txnId) {
        if (Objects.isNull(txnId)) {
            return null;
        }
        String normalized = txnId.trim();
        return normalized.isEmpty() || "null".equalsIgnoreCase(normalized) ? null : normalized;
    }

    private Set<String> findExistingTxnIds(Set<String> txnIds) {
        if (txnIds.isEmpty()) {
            return Set.of();
        }
        List<String> existing = offlineSyncRepository.findExistingTxnIds(new ArrayList<>(txnIds));
        if (Objects.isNull(existing) || existing.isEmpty()) {
            return Set.of();
        }
        return new HashSet<>(existing);
    }

    /**
     * Drops items whose txnId was already ingested.
     * Items without txnId (legacy clients) are never filtered out and sync as before.
     * Returns an empty list when the input list is null; otherwise a (possibly empty) filtered list.
     */
    private List<Map<String, Object>> filterItemsByTxnId(List<Map<String, Object>> items, Set<String> existingTxnIds) {
        if (Objects.isNull(items)) {
            return Collections.emptyList();
        }
        if (existingTxnIds.isEmpty()) {
            return items;
        }
        List<Map<String, Object>> filtered = new ArrayList<>();
        for (Map<String, Object> item : items) {
            String txnId = extractTxnId(item);
            if (Objects.nonNull(txnId) && existingTxnIds.contains(txnId)) {
                Logger.logInfo(Constants.DEDUP_SKIPPING_DUPLICATE_TXN_ID + txnId);
                continue;
            }
            filtered.add(item);
        }
        return filtered;
    }

    /**
     * Persists offline_sync rows after dropping any remaining known txnIds. On a unique-index race,
     * falls back to per-row save so other new items in the batch are not rolled back.
     * Rows without txnId (legacy) are always inserted; blank txnIds are normalized to null first.
     */
    private List<OfflineSync> saveOfflineSyncsIdempotent(List<OfflineSync> offlineSyncs) {
        if (offlineSyncs.isEmpty()) {
            return offlineSyncs;
        }
        for (OfflineSync offlineSync : offlineSyncs) {
            offlineSync.setTxnId(normalizeTxnId(offlineSync.getTxnId()));
        }
        Set<String> incomingTxnIds = offlineSyncs.stream()
                .map(OfflineSync::getTxnId)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        Set<String> existingTxnIds = findExistingTxnIds(incomingTxnIds);
        List<OfflineSync> toInsert = offlineSyncs.stream()
                .filter(offlineSync -> {
                    String txnId = offlineSync.getTxnId();
                    if (Objects.isNull(txnId)) {
                        return true;
                    }
                    if (existingTxnIds.contains(txnId)) {
                        Logger.logInfo(Constants.DEDUP_SKIPPING_DUPLICATE_TXN_ID + txnId);
                        return false;
                    }
                    return true;
                })
                .toList();
        if (toInsert.isEmpty()) {
            return List.of();
        }
        try {
            return offlineSyncRepository.saveAll(toInsert);
        } catch (DataIntegrityViolationException e) {
            Logger.logInfo("[DEDUP] Batch insert hit unique txn_id constraint; retrying per row");
            List<OfflineSync> saved = new ArrayList<>();
            for (OfflineSync offlineSync : toInsert) {
                try {
                    saved.add(offlineSyncRepository.saveAndFlush(offlineSync));
                } catch (DataIntegrityViolationException dive) {
                    Logger.logInfo(Constants.DEDUP_SKIPPING_DUPLICATE_TXN_ID + offlineSync.getTxnId());
                }
            }
            return saved;
        }
    }

    private List<OfflineSync> constructOfflineFollowupMapData(List<Map<String, Object>> followUps, String requestId,
                                                              String appVersion, String deviceId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        followUps.forEach(followUp -> {
            Instant modifiedDateInstant = Instant.parse((String) ((Map<String, Object>) followUp.get(Constants.PROVENANCE)).get(Constants.MODIFIED_DATE));
            followUp.put(Constants.APP_TYPE, Constants.NON_COMMUNITY);
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.FOLLOW_UPS);
            offlineSync.setRequestData(followUp);
            offlineSync.setRequestTime(Date.from(modifiedDateInstant));
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setTxnId(extractTxnId(followUp));
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct household and household member request.
     *
     * @param households - List of Household DTO
     * @param requestId  - Request ID
     * @param appVersion - App version
     * @param deviceId   - Device Id
     * @return - offline Sync
     */
    private List<OfflineSync> constructOfflineHouseholdData(List<Map<String, Object>> households,
                                                            String requestId, String appVersion, String deviceId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        households.forEach(household -> {
            enrichMapProvenanceSpiceUserIdFromContext(household);
            enrichNestedHouseholdMembersProvenanceInHouseholdMap(household);
            Instant modifiedDateInstant = Instant.parse((String) ((Map<String, Object>) household.get(Constants.PROVENANCE)).get(Constants.MODIFIED_DATE));
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.HOUSEHOLD);
            offlineSync.setRequestData(household);
            offlineSync.setRequestTime(Date.from(modifiedDateInstant));
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setReferenceId(String.valueOf(household.get(Constants.REFERENCE_ID)));
            offlineSync.setTxnId(extractTxnId(household));
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct household member map data.
     *
     * @param householdMembers - List of Household member DTO
     * @param requestId        - Request ID
     * @param appVersion       - App version
     * @param deviceId         - Device Id
     * @return - offline Sync
     */
    private List<OfflineSync> constructOfflineHouseholdMemberMapData(List<Map<String, Object>> householdMembers,
                                                                     String requestId, String appVersion, String deviceId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        Map<String, Map<String, Object>> householdMemberMap = new HashMap<>();

        householdMembers.forEach(householdMember -> {
            enrichHouseholdMemberMapProvenanceFromContext(householdMember);
            String householdId = (String) householdMember.get(Constants.HOUSEHOLD_ID);
            if (Objects.isNull(householdMemberMap.get(householdId))) {
                householdMemberMap.put(householdId, Map.of(Constants.HOUSEHOLD_MEMBERS, new ArrayList<>()));
            }
            ((List<Object>) householdMemberMap.get(householdId).get(Constants.HOUSEHOLD_MEMBERS)).add(householdMember);
        });

        householdMemberMap.forEach((key, value) -> {
            Map<String, Object> householdMemberMapDTO = new HashMap<>();
            householdMemberMapDTO.put(Constants.HOUSEHOLD_ID, key);
            householdMemberMapDTO.put(Constants.HOUSEHOLD_MEMBERS, value.get(Constants.HOUSEHOLD_MEMBERS));
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.HOUSEHOLD_MEMBER_MAP);
            offlineSync.setRequestData(householdMemberMapDTO);
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct offline member assessment followup map data.
     *
     * @param assessments - List of AssessmentDTO
     * @param followUps   - List of FollowUpDTO
     * @param requestId   - Request ID
     * @param appVersion  - App version
     * @param deviceId    - Device Id
     * @return - offline Sync
     */
    private List<OfflineSync> constructOfflineMemberAssessmentFollowupMapData(List<Map<String, Object>> assessments, List<Map<String, Object>> followUps,
                                                                              String requestId, String appVersion, String deviceId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        assessments.sort(Comparator.comparingLong(assessment -> (assessment.get(Constants.UPDATED_AT) instanceof Long longValue) ?
                longValue : Long.parseLong(String.valueOf(assessment.get(Constants.UPDATED_AT)))));
        followUps.sort(Comparator.comparingLong(followUp -> (followUp.get(Constants.UPDATED_AT) instanceof Long longValue) ?
                longValue : Long.parseLong(String.valueOf(followUp.get(Constants.UPDATED_AT)))));
        Map<String, Map<String, Object>> memberAssessmentFollowUpMap = new HashMap<>();

        assessments.forEach(assessment -> {
            String memberId = (String) ((Map<String, Object>) assessment.get(Constants.ENCOUNTER)).get(Constants.MEMBER_ID);
            if (Objects.isNull(memberAssessmentFollowUpMap.get(memberId))) {
                memberAssessmentFollowUpMap.put(memberId, Map.of(Constants.ASSESSMENTS, new ArrayList<>(), Constants.FOLLOW_UPS, new ArrayList<>()));
            }
            ((List<Object>) memberAssessmentFollowUpMap.get(memberId).get(Constants.ASSESSMENTS)).add(assessment);
        });

        followUps.forEach(followUp -> {
            String memberId = (String) followUp.get(Constants.MEMBER_ID);
            if (Objects.isNull(memberAssessmentFollowUpMap.get(memberId))) {
                memberAssessmentFollowUpMap.put(memberId, Map.of(Constants.ASSESSMENTS, new ArrayList<>(), Constants.FOLLOW_UPS, new ArrayList<>()));
            }
            ((List<Object>) memberAssessmentFollowUpMap.get(memberId).get(Constants.FOLLOW_UPS)).add(followUp);
        });

        memberAssessmentFollowUpMap.forEach((key, value) -> {
            Map<String, Object> memberAssessmentFollowupDTO = new HashMap<>();
            memberAssessmentFollowupDTO.put(Constants.HOUSEHOLD_MEMBER_ID, key);
            memberAssessmentFollowupDTO.put(Constants.ASSESSMENTS, value.get(Constants.ASSESSMENTS));
            memberAssessmentFollowupDTO.put(Constants.FOLLOW_UPS, value.get(Constants.FOLLOW_UPS));
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP);
            offlineSync.setRequestData(memberAssessmentFollowupDTO);
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct rx buddy request.
     *
     * @param rxBuddies - List of rx buddy DTO
     * @param requestId  - Request ID
     * @param appVersion - App version
     * @param deviceId   - Device Id
     * @return - offline Sync
     */
    private List<OfflineSync> constructOfflineRxBuddies(List<Map<String, Object>> rxBuddies,
                                                        String requestId, String appVersion, String deviceId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        rxBuddies.forEach(rxBuddy -> {
            Instant modifiedDateInstant = Instant.parse((String) ((Map<String, Object>) rxBuddy.get(Constants.PROVENANCE)).get(Constants.MODIFIED_DATE));
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.RX_BUDDY);
            offlineSync.setRequestData(rxBuddy);
            offlineSync.setRequestTime(Date.from(modifiedDateInstant));
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setReferenceId(String.valueOf(rxBuddy.get(Constants.REFERENCE_ID)));
            offlineSync.setTxnId(extractTxnId(rxBuddy));
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Constructs a list of {@link OfflineSync} objects for RxBuddy data synchronization.
     * <p>
     * Each {@link RxBuddyDTO} is transformed into an {@link OfflineSync} object,
     * enriched with metadata such as request ID, app version, device ID, user ID,
     * and the time the record was last modified. The result is used for offline sync.
     *
     * @param rxBuddies  List of RxBuddyDTO objects representing Rx buddy data
     * @param requestId  Unique identifier for the synchronization request
     * @param appVersion Version of the app sending the data
     * @param deviceId   Identifier of the device making the request
     * @param userId     ID of the user initiating the sync
     * @return List of {@link OfflineSync} objects for offline processing
     */
    private List<OfflineSync> constructRxBuddyData(List<RxBuddyDTO> rxBuddies, String requestId,
                                                   String appVersion, String deviceId, Long userId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        rxBuddies.forEach(rxBuddy -> {
            enrichProvenanceSpiceUserIdFromContext(rxBuddy.getProvenance());
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.RX_BUDDY);
            offlineSync.setRequestData(objectMapper.convertValue(rxBuddy, new TypeReference<>() {
            }));
            offlineSync.setRequestTime(rxBuddy.getProvenance().getModifiedDate());
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSync.setTxnId(normalizeTxnId(rxBuddy.getTxnId()));
            offlineSync.setReferenceId(rxBuddy.getReferenceId());
            offlineSync.setCreatedBy(userId);
            offlineSync.setUpdatedBy(userId);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct householdMemberLinks request.
     *
     * @param householdMemberLinks - List of Household DTO
     * @param requestId            - Request ID
     * @param appVersion           - App version
     * @param deviceId             - Device Id
     * @return - offline Sync
     */
    private List<OfflineSync> constructOfflineHouseholdMemberLinksData(List<Map<String, Object>> householdMemberLinks,
                                                                       String requestId, String appVersion, String deviceId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        householdMemberLinks.forEach(householdMemberLink -> {
            enrichMapProvenanceSpiceUserIdFromContext(householdMemberLink);
            Instant modifiedDateInstant = Instant.parse((String) ((Map<String, Object>) householdMemberLink.get(Constants.PROVENANCE)).get(Constants.MODIFIED_DATE));
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.HOUSEHOLD_MEMBER_LINK);
            offlineSync.setRequestData(householdMemberLink);
            offlineSync.setRequestTime(Date.from(modifiedDateInstant));
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct member data.
     *
     * @param householdMembers - List of Household members
     * @param requestId        - Request ID
     * @param appVersion       - App version
     * @param deviceId         - Device Id
     * @param userId           - User ID
     * @return - offline Sync
     */
    private List<OfflineSync> constructMemberData(List<HouseholdMemberDTO> householdMembers, String requestId,
                                                  String appVersion, String deviceId, Long userId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        householdMembers.forEach(householdMember -> {
            enrichHouseholdMemberDtoProvenanceFromContext(householdMember);
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.HOUSEHOLD_MEMBER);
            offlineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
            }));
            offlineSync.setRequestTime(householdMember.getProvenance().getModifiedDate());
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setReferenceId(householdMember.getReferenceId());
            offlineSync.setTxnId(normalizeTxnId(householdMember.getTxnId()));
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSync.setCreatedBy(userId);
            offlineSync.setUpdatedBy(userId);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct assessment data.
     *
     * @param assessments - List of AssessmentDTO
     * @param requestId   - Request ID
     * @param appVersion  - App version
     * @param deviceId    - Device Id
     * @param userId      - User ID
     * @return - offline Sync
     */
    private List<OfflineSync> constructAssessmentData(List<AssessmentDTO> assessments, String requestId,
                                                      String appVersion, String deviceId, Long userId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        assessments.forEach(assessment -> {
            if (assessment.getEncounter() != null) {
                enrichProvenanceSpiceUserIdFromContext(assessment.getEncounter().getProvenance());
            }
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.ASSESSMENT);
            offlineSync.setRequestData(objectMapper.convertValue(assessment, new TypeReference<>() {
            }));
            offlineSync.setRequestTime(assessment.getEncounter().getProvenance().getModifiedDate());
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setReferenceId(assessment.getReferenceId());
            offlineSync.setTxnId(normalizeTxnId(assessment.getTxnId()));
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSync.setCreatedBy(userId);
            offlineSync.setUpdatedBy(userId);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
    }

    /**
     * Construct followup data.
     *
     * @param followUps  - List of FollowUpDTO
     * @param requestId  - Request ID
     * @param appVersion - App version
     * @param deviceId   - Device Id
     * @param userId     - User ID
     * @return - offline Sync
     */
    private List<OfflineSync> constructFollowUpData(List<FollowUpDTO> followUps, String requestId,
                                                    String appVersion, String deviceId, Long userId) {
        List<OfflineSync> offlineSyncs = new ArrayList<>();
        followUps.forEach(followUp -> {
            enrichProvenanceSpiceUserIdFromContext(followUp.getProvenance());
            OfflineSync offlineSync = new OfflineSync();
            offlineSync.setType(Constants.FOLLOW_UP);
            offlineSync.setRequestData(objectMapper.convertValue(followUp, new TypeReference<>() {
            }));
            offlineSync.setRequestTime(followUp.getProvenance().getModifiedDate());
            offlineSync.setRequestId(requestId);
            offlineSync.setAppVersion(appVersion);
            offlineSync.setDeviceId(deviceId);
            offlineSync.setReferenceId(followUp.getReferenceId());
            offlineSync.setTxnId(normalizeTxnId(followUp.getTxnId()));
            offlineSync.setStatus(Constants.IN_PROGRESS);
            offlineSync.setCreatedBy(userId);
            offlineSync.setUpdatedBy(userId);
            offlineSyncs.add(offlineSync);
        });
        return offlineSyncs;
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
                String payload = objectMapper.writeValueAsString(offlineSync.getRequestData());
                Map<String, Object> headerParams = new HashMap<>();
                headerParams.put(Constants.FIELD_TRACE_ID, offlineSync.getId());
                headerParams.put(Constants.FIELD_MESSAGE_GROUP_ID, groupId);
                ConsumerData consumerData = new ConsumerData();
                consumerData.setPayload(payload);
                consumerData.setHeaders(headerParams);
                List<ConsumerData> consumerDataList = List.of(consumerData);
                String messageBody = objectMapper.writeValueAsString(consumerDataList);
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
        if (mqTraceEnabled) {
            Logger.logInfo(StringUtil.concatString("[MQ-TRACE] processMessageEntries totalMessages=",
                    String.valueOf(messageEntries.size()), " mode=",
                    (Constants.TEN < messageEntries.size() ? "batched" : "bulk")));
        }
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
            if (mqTraceEnabled) {
                Logger.logInfo(StringUtil.concatString("[MQ-TRACE] processBatchRequest batch=[",
                        String.valueOf(i), ",", String.valueOf(end), ") of ",
                        String.valueOf(messageEntries.size())));
            }
            producerService.sendBulkMessage(messageEntries.subList(i, end), requestQueueURL);
        }
    }

    /**
     * Construct and send the message to retry queue.
     *
     * @param data          - Content of the message
     * @param headers       - Queue headers
     */
    private void constructAndSendRetryQueue(String data, MessageHeaders headers) {
        Logger.logInfo("Push message to retry queue");
        Map<String, Object> messageAttributes = new HashMap<>();
        messageAttributes.put(Constants.FIELD_TRACE_ID, String.valueOf(headers.get(Constants.FIELD_TRACE_ID)));
        messageAttributes.put(Constants.FIELD_MESSAGE_GROUP_ID, Instant.now().toString());
        ConsumerData consumerData = new ConsumerData();
        consumerData.setPayload(data);
        consumerData.setHeaders(messageAttributes);
        try {
            String messageBody = objectMapper.writeValueAsString(List.of(consumerData));
            producerService.sendMessage(messageBody, Instant.now().toString(),
                    messageAttributes, requestQueueURL);
        } catch (JsonProcessingException e) {
            Logger.logError(ErrorConstants.INVALID_OFFLINE_SYNC_MESSAGE + e);
            throw new ServicesException(1004);
        }
    }

    /**
     * Get Access token from Spice
     *
     * <p>Synchronized because this is a check-then-act cache (read Redis, and on a miss log in as
     * the shared JOB_USER and overwrite the cache) shared by every RabbitMQ consumer thread in this
     * instance. Without serializing it, concurrent misses each mint their own fresh JOB_USER login;
     * since job-user sessions aren't multi-session-safe, a later login can invalidate an earlier
     * one's still-in-flight token, so another thread's cached copy of it starts failing downstream
     * validation with "Token expired" even though it was never actually near its TTL.
     *
     * @return - Bearer Token
     */
    public synchronized String getAccessToken() {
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
     * UHIS-1986: picks the right downstream bearer token for a call to spice-service/fhir-mapper.
     * <p>
     * This must only be used by SYNCHRONOUS request-handling methods (i.e. ones invoked directly
     * from an {@code OfflineSyncController} endpoint on the original request thread) - never by
     * anything reached from {@link #processRequestQueue}. The RabbitMQ consumer runs on a separate
     * thread with no {@link UserContextHolder} populated at all (Spring Cloud Stream/AMQP does not
     * propagate security context across the queue boundary), so JOB_USER is the only viable
     * identity there and must stay unconditional.
     * <p>
     * For a synchronous caller, the real user's own bearer token (and therefore their own FHIR
     * partition/district, resolved once at login per UHIS-1885) is already sitting in
     * {@link UserContextHolder} for the duration of the request - forwarding it instead of minting
     * a JOB_USER token lets fhir-mapper's existing ambient district scoping work correctly, rather
     * than falling back to an unscoped {@code _ALL} read under an identity with no district of its
     * own. Falls back to JOB_USER only if the caller genuinely isn't a real user (e.g. a
     * JOB_USER-authenticated call hitting this endpoint directly), matching prior behavior for that
     * edge case.
     */
    private String resolveDownstreamAuthToken() {
        return activeNonJobUserContext().isPresent() ? CommonUtil.getAuthToken() : getAccessToken();
    }

    /**
     * {@inheritDoc}
     */
    public void processRequestQueue(String data, MessageHeaders headers) {
        Long traceId = Long.valueOf(headers.get(Constants.FIELD_TRACE_ID).toString());
        OfflineSync offlineSync = offlineSyncRepository.findByIdAndIsDeletedFalse(traceId);
        if (offlineSync == null) {
            // Message consumed but no matching offline_sync row for this traceId (e.g. read-before-commit
            // race across replicas, or a stale/duplicate message). Without this guard the next line NPEs
            // and accept() silently swallows it — the message is acked and lost with no trace.
            Logger.logError(StringUtil.concatString(
                    "[MQ-TRACE] CONSUMER row-not-found traceId=", String.valueOf(traceId),
                    " instance=", instanceId, " -- message dropped, no offline_sync row to process"));
            return;
        }
        Logger.logInfo(StringUtil.concatString("Processing request queue - ", String.valueOf(traceId),
                " (", String.valueOf(offlineSync.getRetryAttempts()), ")"));
        try {
            processRequestData(data, offlineSync);
            if (mqTraceEnabled) {
                Logger.logInfo(StringUtil.concatString("[MQ-TRACE] CONSUMER completed traceId=",
                        String.valueOf(traceId), " type=", String.valueOf(offlineSync.getType()),
                        " finalStatus=", String.valueOf(offlineSync.getStatus()), " instance=", instanceId));
            }
        } catch (Exception e) {
            String errorMessage = e instanceof FeignException.FeignClientException feignException ?
                    feignException.contentUTF8() : e.getMessage();
            Logger.logError("Error while processing request queue", errorMessage);
            offlineSync.setErrorMessage(errorMessage);
            if (Constants.THREE <= offlineSync.getRetryAttempts()) {
                offlineSync.setStatus(Constants.FAILED);
                offlineSyncRepository.save(offlineSync);
            } else {
                int retryAttempts = offlineSync.getRetryAttempts() + Constants.ONE;
                offlineSync.setRetryAttempts(retryAttempts);
                offlineSyncRepository.save(offlineSync);
                constructAndSendRetryQueue(data, headers);
            }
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
            case Constants.HOUSEHOLD_MEMBER_MAP:
                processHouseholdMemberData(data, offlineSync);
                break;
            case Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP:
                processMemberAssessmentFollowUpData(data, offlineSync);
                break;
            case Constants.HOUSEHOLD_MEMBER_LINK:
                processHouseholdMemberLink(data, offlineSync);
                break;
            case Constants.FOLLOW_UPS:
                processFollowUpData(data, offlineSync);
                break;
            case Constants.RX_BUDDY:
                processRxBuddyData(data, offlineSync);
                break;
            default:
                break;
        }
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
        HouseholdDTO household = objectMapper.readValue(data, HouseholdDTO.class);
        // Captures/restores rather than unconditionally clearing, since this method calls back
        // into other processXxx methods (updateHouseholdMemberData -> processMultipleAssessments
        // -> ...) that set/restore this same ThreadLocal for their own nested record - clearing it
        // here instead of restoring would wipe out whatever context an *outer* caller (if any) had
        // set for the remainder of its own processing after this call returns.
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(household.getProvenance()) ? household.getProvenance().getSpiceUserId() : null);
        try {
            String bearerToken = getAccessToken();
            HouseholdDTO householdResponse = Objects.isNull(household.getId()) ?
                    spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, household).getBody() :
                    spiceServiceApiInterface.updateHouseHold(bearerToken, Constants.CLIENT, household).getBody();
            offlineSync.setFhirId(householdResponse.getId());
            offlineSync.setStatus(Constants.SUCCESS);
            if (Objects.nonNull(household.getHouseholdMembers())) {
                updateHouseholdMemberData(household.getHouseholdMembers(), householdResponse, offlineSync);
                updateMemberLink(householdResponse.getHouseholdMembers(), bearerToken);
            }
            household.setHouseholdMembers(null);
            offlineSync.setRequestData(objectMapper.convertValue(household, new TypeReference<>() {
            }));
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    /**
     * update HouseholdMemberLink data.
     *
     * @param householdMembersList - household member data
     * @param bearerToken          - token
     */
    private void updateMemberLink(List<HouseholdMemberDTO> householdMembersList, String bearerToken) {
        List<HouseholdMemberDTO> householdMembers = householdMembersList.stream().filter(householdMember -> Boolean.TRUE.equals(householdMember.getAssignHousehold())).toList();
        if (!householdMembers.isEmpty()) {
            spiceServiceApiInterface.updateMemberLink(bearerToken, Constants.CLIENT, householdMembers);
        }
    }

    /**
     * Process HouseholdMemberLink data.
     *
     * @param data        - household and household member data
     * @param offlineSync - offline sync
     */
    private void processHouseholdMemberLink(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo("Push HouseholdMemberLink Notification");
        HouseholdMemberLinkDTO householdMemberLinks = objectMapper.readValue(data, HouseholdMemberLinkDTO.class);
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(householdMemberLinks.getProvenance()) ? householdMemberLinks.getProvenance().getSpiceUserId() : null);
        try {
            String bearerToken = getAccessToken();
            spiceServiceApiInterface.updateHouseholdMemberLink(bearerToken, Constants.CLIENT, householdMemberLinks);
            offlineSync.setStatus(Constants.SUCCESS);
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    /**
     * Update household member data from household response.
     *
     * @param householdMembers     - List of HouseholdMemberDTO
     * @param householdResponse    - HouseholdDTO
     * @param householdOfflineSync - Household Offline Sync
     */
    private void updateHouseholdMemberData(List<HouseholdMemberDTO> householdMembers,
                                           HouseholdDTO householdResponse, OfflineSync householdOfflineSync) {
        String bearerToken = getAccessToken();
        householdMembers.forEach(householdMember -> {
            OfflineSync offlineSync = resolveHouseholdMemberOfflineSync(householdMember, householdOfflineSync);
            if (Objects.isNull(offlineSync)) {
                Logger.logInfo("[DEDUP] Skipping already-successful member txnId=" + householdMember.getTxnId());
                return;
            }
            HouseholdMemberDTO householdMemberResponse = householdResponse.getHouseholdMembers().stream()
                    .filter(member -> member.getReferenceId().equals(householdMember.getReferenceId())).toList().get(Constants.ZERO);
            offlineSync.setFhirId(householdMemberResponse.getId());
            offlineSync.setStatus(Constants.SUCCESS);
            Map<String, String> neonateReference = new HashMap<>();
            if (Objects.nonNull(householdMember.getChildren()) && !householdMember.getChildren().isEmpty()) {
                householdMember.getChildren().forEach(child -> {
                    child.setMotherPatientId(householdMemberResponse.getPatientId());
                    child.setHouseholdId(householdMemberResponse.getHouseholdId());
                    child.setPatientId(processChild(child, householdOfflineSync, neonateReference).getPatientId());
                });
            }
            if (Objects.nonNull(householdMember.getAssessments()) && !householdMember.getAssessments().isEmpty()) {
                householdMember.getAssessments().forEach(assessment -> {
                    if (Objects.nonNull(householdMember.getChildren()) && !householdMember.getChildren().isEmpty()
                            && Constants.PNC_MOTHER.equals(assessment.getAssessmentType())
                            && Objects.isNull(assessment.getAssessmentDetails().getPncMother().getNeonatePatientId())) {
                        assessment.getAssessmentDetails().getPncMother().setNeonatePatientId(neonateReference.get(assessment.getAssessmentDetails().getPncMother().getNeonatePatientReferenceId()));
                    }
                    assessment.getEncounter().setHouseholdId(householdOfflineSync.getFhirId());
                    assessment.getEncounter().setPatientId(householdMemberResponse.getPatientId());
                    assessment.getEncounter().setMemberId(offlineSync.getFhirId());
                });
                processMultipleAssessments(householdMember.getAssessments(), offlineSync.getRequestId(),
                        offlineSync.getAppVersion(), offlineSync.getDeviceId(), offlineSync.getCreatedBy());
                householdMember.setAssessments(null);
                offlineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
                }));
            }
            if (Objects.nonNull(householdMember.getRxBuddies()) && !householdMember.getRxBuddies().isEmpty()) {
                householdMember.getRxBuddies().forEach(rxBuddy -> {
                    rxBuddy.setHouseholdId(householdMemberResponse.getHouseholdId());
                    rxBuddy.getRegistry().setHouseholdMemberId(householdMemberResponse.getId());
                });
                processRxBuddies(householdMember.getRxBuddies(), offlineSync.getRequestId(),
                        offlineSync.getAppVersion(), offlineSync.getDeviceId(), offlineSync.getCreatedBy());
            }
            if (Boolean.FALSE.equals(householdMember.getIsActive())) {
                // Each member in this batch may belong to a different real user - resolve
                // per-iteration rather than once for the whole loop.
                Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
                AsyncSpiceUserContextHolder.set(Objects.nonNull(householdMember.getProvenance()) ? householdMember.getProvenance().getSpiceUserId() : null);
                try {
                    spiceServiceApiInterface.updatePatientDeceased(bearerToken, Constants.CLIENT, householdMember);
                } finally {
                    AsyncSpiceUserContextHolder.set(previousSpiceUserId);
                }
            }
            offlineSyncRepository.save(offlineSync);
        });
    }

    /**
     * Prefer an existing txnId ledger row for nested household members; skip if already successful.
     */
    private OfflineSync resolveHouseholdMemberOfflineSync(HouseholdMemberDTO householdMember,
                                                          OfflineSync householdOfflineSync) {
        String txnId = normalizeTxnId(householdMember.getTxnId());
        if (Objects.nonNull(txnId)) {
            OfflineSync existing = offlineSyncRepository.findByTxnIdAndIsDeletedFalse(txnId);
            if (Objects.nonNull(existing)) {
                if (Constants.SUCCESS.equals(existing.getStatus())) {
                    return null;
                }
                mapHouseholdMemberDataToOfflineSync(householdMember, householdOfflineSync, existing);
                return existing;
            }
        }
        OfflineSync offlineSync = new OfflineSync();
        mapHouseholdMemberDataToOfflineSync(householdMember, householdOfflineSync, offlineSync);
        return offlineSync;
    }

    /**
     * <p>
     * Map household member details to offlineSync Database.
     * </p>
     *
     * @param householdMember      - HouseholdMemberDTO
     * @param householdOfflineSync - Household Offline Sync
     * @param offlineSync          - offline sync
     */
    private void mapHouseholdMemberDataToOfflineSync(HouseholdMemberDTO householdMember, OfflineSync householdOfflineSync, OfflineSync offlineSync) {
        offlineSync.setType(Constants.HOUSEHOLD_MEMBER);
        offlineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
        }));
        offlineSync.setRequestTime(householdMember.getProvenance().getModifiedDate());
        offlineSync.setRequestId(householdOfflineSync.getRequestId());
        offlineSync.setAppVersion(householdOfflineSync.getAppVersion());
        offlineSync.setDeviceId(householdOfflineSync.getDeviceId());
        offlineSync.setReferenceId(householdMember.getReferenceId());
        offlineSync.setTxnId(normalizeTxnId(householdMember.getTxnId()));
        offlineSync.setCreatedBy(householdOfflineSync.getCreatedBy());
        offlineSync.setUpdatedBy(householdOfflineSync.getCreatedBy());
    }

    /**
     * <p>
     * process the pnc-child details from household member.
     * </p>
     *
     * @param householdMember      - HouseholdMemberDTO
     * @param householdOfflineSync - OfflineSync
     * @return HouseholdMemberDTO
     */
    private HouseholdMemberDTO processChild(HouseholdMemberDTO householdMember, OfflineSync householdOfflineSync, Map<String, String> neonateReference) {
        OfflineSync offlineSync = new OfflineSync();
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(householdMember.getProvenance()) ? householdMember.getProvenance().getSpiceUserId() : null);
        try {
            String bearerToken = getAccessToken();
            mapHouseholdMemberDataToOfflineSync(householdMember, householdOfflineSync, offlineSync);
            HouseholdMemberDTO householdMemberResponse = spiceServiceApiInterface.createHouseHoldMember(bearerToken, Constants.CLIENT, householdMember).getBody();
            offlineSync.setFhirId(householdMemberResponse.getId());
            offlineSync.setStatus(Constants.SUCCESS);
            neonateReference.put(householdMember.getReferenceId(), householdMemberResponse.getPatientId());
            if (Objects.nonNull(householdMember.getAssessments()) && !householdMember.getAssessments().isEmpty()) {
                householdMember.getAssessments().forEach(assessment -> {
                    assessment.getEncounter().setHouseholdId(householdMemberResponse.getHouseholdId());
                    assessment.getEncounter().setPatientId(householdMemberResponse.getPatientId());
                    assessment.getEncounter().setMemberId(offlineSync.getFhirId());
                });
                processMultipleAssessments(householdMember.getAssessments(), offlineSync.getRequestId(),
                        offlineSync.getAppVersion(), offlineSync.getDeviceId(), offlineSync.getCreatedBy());
                householdMember.setAssessments(null);
                offlineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
                }));
            }
            if (Boolean.FALSE.equals(householdMember.getIsActive())) {
                spiceServiceApiInterface.updatePatientDeceased(bearerToken, Constants.CLIENT, householdMember);
            }
            offlineSyncRepository.save(offlineSync);
            return householdMemberResponse;
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    /**
     * Process household member data.
     *
     * @param data        - household member data
     * @param offlineSync - offline sync
     */
    private void processHouseholdMemberData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo("Push household member to fhir server");
        HouseholdMemberMapDTO householdMemberMap = objectMapper.readValue(data, HouseholdMemberMapDTO.class);
        if (Objects.nonNull(householdMemberMap.getHouseholdMembers()) && !householdMemberMap.getHouseholdMembers().isEmpty()) {
            processMultipleMembers(householdMemberMap.getHouseholdMembers(), offlineSync.getRequestId(),
                    offlineSync.getAppVersion(), offlineSync.getDeviceId(), offlineSync.getCreatedBy());
        }
        householdMemberMap.setHouseholdMembers(null);
        offlineSync.setRequestData(objectMapper.convertValue(householdMemberMap, new TypeReference<>() {
        }));
        offlineSync.setStatus(Constants.SUCCESS);
        offlineSync.setReferenceId(householdMemberMap.getHouseholdId());
    }

    /**
     * Process member assessment followup data.
     *
     * @param data        - household member data
     * @param offlineSync - offline sync
     */
    private void processMemberAssessmentFollowUpData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo("Push member assessment followup to fhir server");
        MemberAssessmentFollowupMapDTO memberAssessmentFollowup = objectMapper.readValue(data, MemberAssessmentFollowupMapDTO.class);
        if (Objects.nonNull(memberAssessmentFollowup.getFollowUps()) && !memberAssessmentFollowup.getFollowUps().isEmpty()) {
            processMultipleFollowUps(memberAssessmentFollowup.getFollowUps(), offlineSync.getRequestId(),
                    offlineSync.getAppVersion(), offlineSync.getDeviceId(), offlineSync.getCreatedBy());
        }
        if (Objects.nonNull(memberAssessmentFollowup.getAssessments()) && !memberAssessmentFollowup.getAssessments().isEmpty()) {
            processMultipleAssessments(memberAssessmentFollowup.getAssessments(), offlineSync.getRequestId(),
                    offlineSync.getAppVersion(), offlineSync.getDeviceId(), offlineSync.getCreatedBy());
        }
        memberAssessmentFollowup.setFollowUps(null);
        memberAssessmentFollowup.setAssessments(null);
        offlineSync.setRequestData(objectMapper.convertValue(memberAssessmentFollowup, new TypeReference<>() {
        }));
        offlineSync.setStatus(Constants.SUCCESS);
        offlineSync.setReferenceId(memberAssessmentFollowup.getHouseholdMemberId());
    }

    /**
     * Process rx buddy data.
     *
     * @param data        - rx buddy data
     * @param offlineSync - offline sync
     */
    private void processRxBuddyData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo(StringUtil.concatString("Processing rx buddy - ", String.valueOf(offlineSync.getId()),
                " (", String.valueOf(offlineSync.getRetryAttempts()), ")"));
        RxBuddyDTO rxBuddy = objectMapper.readValue(data, RxBuddyDTO.class);
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(rxBuddy.getProvenance()) ? rxBuddy.getProvenance().getSpiceUserId() : null);
        try {
            String bearerToken = getAccessToken();
            rxBuddy.setType(Objects.nonNull(rxBuddy.getRegistry()) && Objects.nonNull(rxBuddy.getRegistry().getRxBuddyDetails())
                    ? Constants.RX_BUDDY : Constants.HOUSEHOLD_MEMBER);
            RxBuddyDTO rxBuddyResponse = Objects.isNull(rxBuddy.getId()) ? spiceServiceApiInterface.createRxBuddy(bearerToken, Constants.CLIENT, rxBuddy)
                    : spiceServiceApiInterface.updateRxBuddyFollowUp(bearerToken, Constants.CLIENT, rxBuddy);
            offlineSync.setStatus(Constants.SUCCESS);
            offlineSync.setFhirId(String.valueOf(rxBuddyResponse.getId()));
            offlineSync.setReferenceId(rxBuddy.getReferenceId());
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    /**
     * Processes a list of RxBuddyDTOs by converting them to {@link OfflineSync} records,
     * saving them to the repository, and invoking the processing logic on each one.
     *
     * @param rxBuddies  List of RxBuddyDTOs to process
     * @param requestId  Unique identifier for this sync request
     * @param appVersion Application version initiating the request
     * @param deviceId   Unique identifier of the source device
     * @param userId     ID of the user performing the sync
     */
    private void processRxBuddies(List<RxBuddyDTO> rxBuddies, String requestId,
                                  String appVersion, String deviceId, Long userId) {
        List<OfflineSync> offlineSyncs = resolveOrCreateOfflineSyncs(
                rxBuddies, requestId, appVersion, deviceId, userId,
                this::constructRxBuddyData, RxBuddyDTO::getTxnId);
        offlineSyncs.forEach(offlineSync -> {
            try {
                processRxBuddyData(objectMapper.writeValueAsString(offlineSync.getRequestData()), offlineSync);
                offlineSyncRepository.save(offlineSync);
            } catch (JsonProcessingException e) {
                Logger.logError(e.getMessage());
            }
        });
    }

    /**
     * Process multiple members.
     *
     * @param householdMembers - List of Household members
     * @param requestId        - Request ID
     * @param appVersion       - App version
     * @param deviceId         - Device Id
     * @param userId           - user ID
     */
    private void processMultipleMembers(List<HouseholdMemberDTO> householdMembers, String requestId,
                                        String appVersion, String deviceId, Long userId) {
        List<OfflineSync> offlineSyncs = resolveOrCreateOfflineSyncs(
                householdMembers, requestId, appVersion, deviceId, userId,
                this::constructMemberData, HouseholdMemberDTO::getTxnId);
        offlineSyncs.forEach(offlineSync -> {
            try {
                processMemberAssessmentFollowup(objectMapper.writeValueAsString(offlineSync.getRequestData()),
                        Constants.HOUSEHOLD_MEMBER, offlineSync);
                offlineSyncRepository.save(offlineSync);
            } catch (JsonProcessingException e) {
                Logger.logError("Error while processing member request", e.getMessage());
            }
        });
    }

    /**
     * Process multiple assessments.
     *
     * @param assessments - List of AssessmentDTO
     * @param requestId   - Request ID
     * @param appVersion  - App version
     * @param deviceId    - Device Id
     * @param userId      - user ID
     */
    private void processMultipleAssessments(List<AssessmentDTO> assessments, String requestId,
                                            String appVersion, String deviceId, Long userId) {
        assessments.sort(Comparator.comparingLong(AssessmentDTO::getUpdatedAt));
        List<OfflineSync> offlineSyncs = resolveOrCreateOfflineSyncs(
                assessments, requestId, appVersion, deviceId, userId,
                this::constructAssessmentData, AssessmentDTO::getTxnId);
        offlineSyncs.forEach(offlineSync -> {
            try {
                processMemberAssessmentFollowup(objectMapper.writeValueAsString(offlineSync.getRequestData()), Constants.ASSESSMENT, offlineSync);
                offlineSyncRepository.save(offlineSync);
            } catch (JsonProcessingException e) {
                Logger.logError("Error while processing assessment request", e.getMessage());
            }
        });
    }

    /**
     * Process multiple followups.
     *
     * @param followUps  - List of FollowUpDTO
     * @param requestId  - Request ID
     * @param appVersion - App version
     * @param deviceId   - Device Id
     * @param userId     - user ID
     */
    private void processMultipleFollowUps(List<FollowUpDTO> followUps, String requestId,
                                          String appVersion, String deviceId, Long userId) {
        followUps.sort(Comparator.comparingLong(FollowUpDTO::getUpdatedAt));
        List<OfflineSync> offlineSyncs = resolveOrCreateOfflineSyncs(
                followUps, requestId, appVersion, deviceId, userId,
                this::constructFollowUpData, FollowUpDTO::getTxnId);
        offlineSyncs.forEach(offlineSync -> {
            try {
                processMemberAssessmentFollowup(objectMapper.writeValueAsString(offlineSync.getRequestData()), Constants.FOLLOW_UP, offlineSync);
                offlineSyncRepository.save(offlineSync);
            } catch (JsonProcessingException e) {
                Logger.logError("Error while processing followup request", e.getMessage());
            }
        });
    }

    @FunctionalInterface
    private interface OfflineSyncListConstructor<T> {
        List<OfflineSync> construct(List<T> items, String requestId, String appVersion, String deviceId, Long userId);
    }

    /**
     * Reuses ingest-time txnId ledger rows when present; skips already-successful items; creates new rows otherwise.
     */
    private <T> List<OfflineSync> resolveOrCreateOfflineSyncs(List<T> items, String requestId, String appVersion,
                                                              String deviceId, Long userId,
                                                              OfflineSyncListConstructor<T> constructor,
                                                              java.util.function.Function<T, String> txnIdGetter) {
        List<T> toCreate = new ArrayList<>();
        List<OfflineSync> toProcess = new ArrayList<>();
        for (T item : items) {
            String txnId = normalizeTxnId(txnIdGetter.apply(item));
            OfflineSync existing = null;
            if (Objects.nonNull(txnId)) {
                existing = offlineSyncRepository.findByTxnIdAndIsDeletedFalse(txnId);
            }
            if (Objects.isNull(existing)) {
                toCreate.add(item);
            } else if (Constants.SUCCESS.equals(existing.getStatus())) {
                Logger.logInfo("[DEDUP] Skipping already-successful txnId=" + txnId);
            } else {
                List<OfflineSync> refreshed = constructor.construct(
                        List.of(item), requestId, appVersion, deviceId, userId);
                if (!refreshed.isEmpty()) {
                    OfflineSync built = refreshed.get(Constants.ZERO);
                    existing.setRequestData(built.getRequestData());
                    existing.setReferenceId(built.getReferenceId());
                    existing.setRequestTime(built.getRequestTime());
                    existing.setAppVersion(appVersion);
                    existing.setDeviceId(deviceId);
                }
                toProcess.add(existing);
            }
        }
        if (!toCreate.isEmpty()) {
            toProcess.addAll(saveOfflineSyncsIdempotent(
                    constructor.construct(toCreate, requestId, appVersion, deviceId, userId)));
        }
        return toProcess;
    }

    /**
     * Process member, assessment, followup.
     *
     * @param data        - household member / assessment / followup data
     * @param type        - type of the data
     * @param offlineSync - offline sync
     */
    /**
     * Base backoff between immediate retries in {@link #processMemberAssessmentFollowup}, in
     * milliseconds. An assessment for a just-created household member can race HAPI FHIR's
     * search-index visibility for that member (the write commits, but a search-by-identifier
     * query - e.g. {@code getHouseholdMemberByPatientId}/{@code createPatient} - can briefly miss
     * it), surfacing as "Household Member not Found." With zero delay, all 3 retries fire and
     * exhaust within milliseconds of each other, never giving that index lag time to resolve.
     * Multiplied by the attempt number for a simple linear backoff (300ms, 600ms, 900ms).
     */
    private static final long ASSESSMENT_RETRY_BACKOFF_MILLIS = 300;

    private String processMemberAssessmentFollowup(String data, String type, OfflineSync offlineSync) {
        String memberId = null;
        try {
            if (Constants.HOUSEHOLD_MEMBER.equals(type)) {
                memberId = processMemberData(data, offlineSync);
            } else if (Constants.FOLLOW_UP.equals(type)) {
                processFollowUpData(data, offlineSync);
            } else if (Constants.ASSESSMENT.equals(type)) {
                processAssessmentData(data, offlineSync);
            }
        } catch (Exception e) {
            String errorMessage = e instanceof FeignException.FeignClientException feignException ?
                    feignException.contentUTF8() : e.getMessage();
            Logger.logError(StringUtil.concatString("Error while processing request ", type), errorMessage);
            offlineSync.setErrorMessage(errorMessage);
            if (Constants.THREE <= offlineSync.getRetryAttempts()) {
                offlineSync.setStatus(Constants.FAILED);
                offlineSyncRepository.save(offlineSync);
            } else {
                int retryAttempts = offlineSync.getRetryAttempts() + Constants.ONE;
                offlineSync.setRetryAttempts(retryAttempts);
                offlineSyncRepository.save(offlineSync);
                try {
                    Thread.sleep(ASSESSMENT_RETRY_BACKOFF_MILLIS * retryAttempts);
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    return memberId;
                }
                processMemberAssessmentFollowup(data, type, offlineSync);
            }
        }
        return memberId;
    }

    /**
     * Process member data.
     *
     * @param data        - household member data
     * @param offlineSync - offline sync
     */
    private String processMemberData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo(StringUtil.concatString("Processing Member - ", String.valueOf(offlineSync.getId()),
                " (", String.valueOf(offlineSync.getRetryAttempts()), ")"));
        HouseholdMemberDTO householdMember = objectMapper.readValue(data, HouseholdMemberDTO.class);
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(householdMember.getProvenance()) ? householdMember.getProvenance().getSpiceUserId() : null);
        try {
            String bearerToken = getAccessToken();
            HouseholdMemberDTO householdMemberResponse = Objects.isNull(householdMember.getId()) ?
                    spiceServiceApiInterface.createHouseHoldMember(bearerToken, Constants.CLIENT, householdMember).getBody() :
                    spiceServiceApiInterface.updateHouseHoldMember(bearerToken, Constants.CLIENT, householdMember).getBody();
            offlineSync.setFhirId(householdMemberResponse.getId());
            offlineSync.setStatus(Constants.SUCCESS);
            Map<String, String> neonateReference = new HashMap<>();
            if (Objects.nonNull(householdMember.getChildren()) && !householdMember.getChildren().isEmpty()) {
                householdMember.getChildren().forEach(child -> {
                    child.setMotherPatientId(householdMemberResponse.getPatientId());
                    child.setHouseholdId(householdMemberResponse.getHouseholdId());
                    child.setPatientId(processChild(child, offlineSync, neonateReference).getPatientId());
                });
            }
            if (Objects.nonNull(householdMember.getAssessments()) && !householdMember.getAssessments().isEmpty()) {
                householdMember.getAssessments().forEach(assessment -> {
                    if (Objects.nonNull(householdMember.getChildren()) && !householdMember.getChildren().isEmpty()
                            && Constants.PNC_MOTHER.equals(assessment.getAssessmentType())
                            && Objects.isNull(assessment.getAssessmentDetails().getPncMother().getNeonatePatientId())) {
                        assessment.getAssessmentDetails().getPncMother().setNeonatePatientId(
                                neonateReference.get(assessment.getAssessmentDetails().getPncMother().getNeonatePatientReferenceId()));
                    }
                    assessment.getEncounter().setMemberId(offlineSync.getFhirId());
                    assessment.getEncounter().setPatientId(householdMemberResponse.getPatientId());
                });
                processMultipleAssessments(householdMember.getAssessments(), offlineSync.getRequestId(),
                        offlineSync.getAppVersion(), offlineSync.getDeviceId(), offlineSync.getCreatedBy());
                householdMember.setAssessments(null);
                offlineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
                }));
            }
            if (Objects.nonNull(householdMember.getRxBuddies()) && !householdMember.getRxBuddies().isEmpty()) {
                householdMember.getRxBuddies().forEach(rxBuddy -> {
                    rxBuddy.setHouseholdId(householdMemberResponse.getHouseholdId());
                    rxBuddy.getRegistry().setHouseholdMemberId(householdMemberResponse.getId());
                });
                processRxBuddies(householdMember.getRxBuddies(), offlineSync.getRequestId(),
                        offlineSync.getAppVersion(), offlineSync.getDeviceId(), offlineSync.getCreatedBy());
            }
            if (Boolean.FALSE.equals(householdMember.getIsActive())) {
                spiceServiceApiInterface.updatePatientDeceased(bearerToken, Constants.CLIENT, householdMember);
            }
            updateMemberLink(List.of(householdMemberResponse), bearerToken);
            return householdMemberResponse.getId();
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    /**
     * Process assessment data.
     *
     * @param data        - assessment data
     * @param offlineSync - offline sync
     */
    private void processAssessmentData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo(StringUtil.concatString("Processing Assessment - ", String.valueOf(offlineSync.getId()),
                " (", String.valueOf(offlineSync.getRetryAttempts()), ")"));
        AssessmentDTO assessment = objectMapper.readValue(data, AssessmentDTO.class);
        alignAssessmentProvenanceWithVisitDate(assessment);
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(assessment.getEncounter()) && Objects.nonNull(assessment.getEncounter().getProvenance())
                ? assessment.getEncounter().getProvenance().getSpiceUserId() : null);
        try {
            String bearerToken = getAccessToken();
            AssessmentDTO assessmentResponse = spiceServiceApiInterface.createAssessment(bearerToken, Constants.CLIENT, assessment).getBody();
            offlineSync.setFhirId(assessmentResponse.getId());
            offlineSync.setStatus(Constants.SUCCESS);
            offlineSync.setReferenceId(assessment.getReferenceId());
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    /**
     * Align encounter.startTime with the assessment date so that the FHIR Encounter period.start
     * (and therefore visitDate returned by /member-assessment-history) equals the assessment date
     * the mobile considers authoritative: encounter.provenance.modifiedDate.
     *
     * <p>The mobile sends the actual assessment date in provenance.modifiedDate, while
     * encounter.startTime may reflect when the form was opened rather than when the assessment
     * was recorded. Overwriting startTime with modifiedDate ensures period.start == assessmentDate.
     * Falls back to encounter.startTime or endTime when modifiedDate is absent.</p>
     *
     * @param assessment - Assessment data being synced
     */
    private void alignAssessmentProvenanceWithVisitDate(AssessmentDTO assessment) {
        if (Objects.isNull(assessment) || Objects.isNull(assessment.getEncounter())
                || Objects.isNull(assessment.getEncounter().getProvenance())) {
            return;
        }
        Date assessmentDate = assessment.getEncounter().getProvenance().getModifiedDate();
        if (Objects.isNull(assessmentDate)) {
            assessmentDate = Objects.nonNull(assessment.getEncounter().getStartTime())
                    ? assessment.getEncounter().getStartTime()
                    : assessment.getEncounter().getEndTime();
        }
        if (Objects.nonNull(assessmentDate)) {
            assessment.getEncounter().setStartTime(assessmentDate);
        }
    }

    /**
     * Process followup data.
     *
     * @param data        - followup data
     * @param offlineSync - offline sync
     */
    private void processFollowUpData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logInfo(StringUtil.concatString("Processing followup - ", String.valueOf(offlineSync.getId()),
                " (", String.valueOf(offlineSync.getRetryAttempts()), ")"));
        FollowUpDTO followUp = objectMapper.readValue(data, FollowUpDTO.class);
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(followUp.getProvenance()) ? followUp.getProvenance().getSpiceUserId() : null);
        try {
            String bearerToken = getAccessToken();
            FollowUpDTO followUpResponse;
            if (CallRegisterFollowUpMapper.hasCallRegisterDetails(followUp)) {
                CallRegisterFollowUpMapper.prepareForCallRegisterSync(followUp);
                syncCallRegisterDetails(bearerToken, followUp);
                followUpResponse = followUp;
            } else {
                followUpResponse = Objects.isNull(followUp.getId()) ?
                        spiceServiceApiInterface.createFollowUp(bearerToken, Constants.CLIENT, followUp) :
                        spiceServiceApiInterface.updateFollowUp(bearerToken, Constants.CLIENT, followUp);
            }
            offlineSync.setStatus(Constants.SUCCESS);
            offlineSync.setReferenceId(String.valueOf(followUpResponse.getId()));
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    private void syncCallRegisterDetails(String bearerToken, FollowUpDTO followUp) {
        for (CallRegisterDetailDTO callRegisterDetail : CallRegisterFollowUpMapper.toCallRegisterDetailDTOs(followUp)) {
            spiceServiceApiInterface.updateCallRegister(bearerToken, Constants.CLIENT, callRegisterDetail);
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
                    messageAttributes, responseQueueURL);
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
            offlineSync.setStatus(Constants.FAILED);
            offlineSync.setErrorMessage(e.getMessage());
        } finally {
            offlineSyncRepository.save(offlineSync);
        }
    }

    /**
     * {@inheritDoc}
     */
    public ResponseListDTO<OfflineSyncDTO> getOfflineSyncStatusList(RequestDTO request) throws ServicesException {
        ResponseListDTO<OfflineSyncDTO> response = new ResponseListDTO<>();
        OfflineSyncLog offlineSyncLog = logOfflineSync(request, Constants.STATUS_METHOD);
        try {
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
            offlineSyncLog.setStatus(Constants.SUCCESS);
            offlineSyncLog.setResponseData(objectMapper.convertValue(response, Map.class));
        } catch (Exception e) {
            offlineSyncLog.setStatus(Constants.FAILED);
            offlineSyncLog.setErrorMessage(e.getMessage());
            Logger.logError(ErrorConstants.EXECUTION_EXCEPTION_MESSAGE + e);
            throw new ServicesException(1006, e.getMessage());
        } finally {
            offlineSyncLogRepository.save(offlineSyncLog);
        }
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

    @Override
    public List<AssessmentHistoryItemDTO> getMemberAssessmentHistory(RequestDTO request) {
        enrichMemberAssessmentHistoryRequestFromUserContext(request);
        String authToken = resolveDownstreamAuthToken();
        String client = CommonUtil.getClient();
        return spiceServiceApiInterface.getMemberAssessmentHistory(authToken, client, request);
    }

    /**
     * Sets {@code userId} and {@code roleName} from the active (non-job) user when the sync payload omits them.
     * Job-user context is skipped so callers can rely on explicit DTO fields or downstream defaults.
     */
    private void enrichMemberAssessmentHistoryRequestFromUserContext(RequestDTO request) {
        Optional<UserContextDTO> ctxOpt = activeNonJobUserContext();
        if (ctxOpt.isEmpty()) {
            return;
        }
        UserContextDTO ctx = ctxOpt.get();
        if (Objects.isNull(request.getUserId())) {
            request.setUserId(ctx.getId());
        }
        if (request.getRoleName() == null || request.getRoleName().isBlank()) {
            resolveMemberAssessmentHistoryRoleNameFromContext(ctx).ifPresent(request::setRoleName);
        }
    }

    private Optional<String> resolveMemberAssessmentHistoryRoleNameFromContext(UserContextDTO ctx) {
        if (ctx.getRoles() == null || ctx.getRoles().isEmpty()) {
            return Optional.empty();
        }
        Set<String> names = ctx.getRoles().stream()
                .map(RoleDTO::getName)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        if (names.contains(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_PROGRAM_ORGANIZER)) {
            return Optional.of(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_PROGRAM_ORGANIZER);
        }
        if (names.contains(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_FIELD_ORGANIZER)) {
            return Optional.of(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_FIELD_ORGANIZER);
        }
        if (names.contains(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_CHCP)) {
            return Optional.of(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_CHCP);
        }
        if (names.contains(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_SHASTIYA_KORMI)) {
            return Optional.of(com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_SHASTIYA_KORMI);
        }
        return Optional.empty();
    }

    @Override
    public List<HouseholdMemberReferenceDataDTO> getHhDataByReferenceIds(List<String> referenceIds) {
        if (Objects.isNull(referenceIds) || referenceIds.isEmpty()) {
            throw new DataNotAcceptableException(1003);
        }

        List<String> normalizedReferenceIds = referenceIds.stream()
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .toList();
        if (normalizedReferenceIds.isEmpty()) {
            throw new DataNotAcceptableException(1003);
        }

        List<HouseholdMemberReferenceDataProjection> projections = offlineSyncRepository
                .getHhDataByReferenceIds(String.join(",", normalizedReferenceIds));

        return projections.stream().map(projection -> {
            HouseholdMemberReferenceDataDTO dto = new HouseholdMemberReferenceDataDTO();
            dto.setReferenceId(projection.getReferenceId());
            dto.setHouseholdReferenceId(projection.getHouseholdReferenceId());
            dto.setMemberId(projection.getMemberId());
            dto.setHouseholdId(projection.getHouseholdId());
            return dto;
        }).toList();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public OfflineSyncResponseDTO fetchSyncedData(RequestDTO request) {
        if (Objects.isNull(request) || Objects.isNull(request.getVillageIds()) || request.getVillageIds().isEmpty()) {
            throw new BadRequestException(1010);
        }
        OfflineSyncResponseDTO offlineSyncResponse = new OfflineSyncResponseDTO();
        OfflineSyncLog offlineSyncLog = logOfflineSync(request, Constants.FETCH_METHOD);
        offlineSyncLog.setLastSyncTime(request.getLastSyncTime());
        String client = CommonUtil.getClient();
        request.setCurrentSyncTime(new Date());
        Optional<UserContextDTO> ctxOpt = activeNonJobUserContext();
        String authToken = ctxOpt.isPresent() ? CommonUtil.getAuthToken() : getAccessToken();
        if (ctxOpt.isPresent()) {
            request.setRoleName(ctxOpt.get().getRoles().get(0).getName());
            if (Objects.isNull(request.getUserId())) {
                request.setUserId(ctxOpt.get().getId());
            }
        }
        try {
            if (Constants.NON_COMMUNITY.equalsIgnoreCase(request.getAppType())
                    && Objects.nonNull(request.getVillageIds()) && !request.getVillageIds().isEmpty()) {
                ExecutorService executor = Executors.newFixedThreadPool(Constants.INT_SIX);
                PatientRequestDTO patientRequestDTO = new PatientRequestDTO();
                patientRequestDTO.setAppType(Constants.NON_COMMUNITY);
                patientRequestDTO.setVillageIds(request.getVillageIds().stream().map(Long::parseLong).toList());
                patientRequestDTO.setCurrentSyncTime(request.getCurrentSyncTime());
                patientRequestDTO.setLastSyncTime(request.getLastSyncTime());
                CompletableFuture<List<PatientDetailsDTO>> patients = CompletableFuture.supplyAsync(
                        () -> spiceServiceApiInterface.listPatientDetails(authToken, client, request), executor);
                CompletableFuture<List<FollowUpDTO>> screeningFollowUps = CompletableFuture.supplyAsync(
                        () -> spiceServiceApiInterface.getScreeningFollowUps(authToken, client, patientRequestDTO),
                        executor);
                CompletableFuture<List<FollowUpDTO>> assessmentFollowUps = CompletableFuture.supplyAsync(
                        () -> spiceServiceApiInterface.getAssessmentFollowUps(authToken, client, patientRequestDTO),
                        executor);
                CompletableFuture<List<FollowUpDTO>> lostToFollowUps = CompletableFuture.supplyAsync(
                        () -> spiceServiceApiInterface.getLostToFollowUps(authToken, client, patientRequestDTO),
                        executor);
                CompletableFuture<List<FollowUpDTO>> medicalReviewFollowUps = CompletableFuture.supplyAsync(
                        () -> spiceServiceApiInterface.getMedicalReviewFollowUps(authToken, client, patientRequestDTO),
                        executor);
                CompletableFuture<FollowUpCriteria> followUpCriteria = CompletableFuture.supplyAsync(
                        () -> getFollowUpCriteriaCached(authToken, client, request), executor);
                CompletableFuture<Void> allOf = CompletableFuture.allOf(screeningFollowUps, assessmentFollowUps,
                        lostToFollowUps, medicalReviewFollowUps, followUpCriteria);
                allOf.thenRun(() -> {
                    try {
                        List<FollowUpDTO> followUps = new ArrayList<>();
                        followUps.addAll(screeningFollowUps.get());
                        followUps.addAll(assessmentFollowUps.get());
                        followUps.addAll(lostToFollowUps.get());
                        followUps.addAll(medicalReviewFollowUps.get());
                        offlineSyncResponse.setFollowUps(followUps);
                        offlineSyncResponse.setFollowUpCriteria(followUpCriteria.get());
                        offlineSyncResponse.setPatientDetails(patients.get());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new ServicesException(1006, e.getMessage());
                    } catch (ExecutionException e) {
                        throw new ServicesException(1006, e.getMessage());
                    }
                }).get();
                 executor.shutdown();
            } else {
                boolean skipVillageScopedData = isVillageScopeSkipRole(request.getRoleName());
                boolean skipFollowUps = isProgramOrganizerOrFieldOrganizerRole(request.getRoleName());
                ExecutorService executor = Executors.newFixedThreadPool(Constants.TEN);
                CompletableFuture<List<HouseholdDTO>> households = supplyListAsyncOrEmpty(
                        skipVillageScopedData,
                        () -> spiceServiceApiInterface.getHouseholdList(authToken, client, request),
                        executor);
                CompletableFuture<List<HouseholdMemberDTO>> members = CompletableFuture.supplyAsync(
                        () -> spiceServiceApiInterface.getHouseholdMemberList(authToken, client, request), executor);
                CompletableFuture<List<PregnancyInfo>> pregnancyInfos = supplyListAsyncOrEmpty(
                        skipVillageScopedData,
                        () -> spiceServiceApiInterface.getPregnancyInfoByVillages(authToken, client, request),
                        executor);
                CompletableFuture<List<FollowUpDTO>> followUps = supplyListAsyncOrEmpty(
                        skipFollowUps,
                        () -> spiceServiceApiInterface.getFollowUpList(authToken, client, request),
                        executor);
                CompletableFuture<FollowUpCriteria> followUpCriteria = CompletableFuture.supplyAsync(() -> getFollowUpCriteriaCached(authToken,
                        client, request), executor);
                CompletableFuture<List<HouseholdMemberLinkDTO>> householdMemberLinks = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getHouseholdMemberLinkList(authToken,
                        client, request), executor);
                CompletableFuture<List<AncResultDTO>> ancResults = CompletableFuture.completedFuture(null);
                CompletableFuture<List<CommunityProfileDTO>> communityProfiles = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getCommunityProfileList(authToken,
                        client, request), executor);
                CompletableFuture<List<TreatmentDetailsDTO>> treatmentDetails = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getTreatmentDetails(authToken,
                        client, request), executor);

                CompletableFuture<List<RxBuddyDTO>> rxBuddies = CompletableFuture.supplyAsync(() -> spiceServiceApiInterface.getRxBuddyList(authToken,
                        client, request), executor);
                if (Boolean.TRUE.equals(isSmartAnc) && !skipVillageScopedData) {
                    ancResults = CompletableFuture.supplyAsync(() -> cqlApiInterface.getAncResultByVillages(authToken,
                            client, request), executor);
                }
                CompletableFuture<Void> allOf = CompletableFuture.allOf(households, members, pregnancyInfos, followUps,
                        householdMemberLinks, followUpCriteria, ancResults, communityProfiles, treatmentDetails, rxBuddies);
                CompletableFuture<List<AncResultDTO>> finalAncResults = ancResults;
                allOf.thenRun(() -> {
                    try {

                        offlineSyncResponse.setHouseholds(households.get());
                        offlineSyncResponse.setMembers(members.get());
                        offlineSyncResponse.setPregnancyInfos(pregnancyInfos.get());
                        offlineSyncResponse.setHouseholdMemberLinks(householdMemberLinks.get());
                        offlineSyncResponse.setFollowUps(followUps.get());
                        offlineSyncResponse.setFollowUpCriteria(followUpCriteria.get());
                        offlineSyncResponse.setCommunityProfiles(communityProfiles.get());
                        offlineSyncResponse.setTreatmentDetails(treatmentDetails.get());
                        offlineSyncResponse.setRxBuddies(rxBuddies.get());
                        if (Boolean.TRUE.equals(isSmartAnc)) {
                            offlineSyncResponse.setAncResults(finalAncResults.get());
                        }

                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new ServicesException(1006, e.getMessage());
                    } catch (ExecutionException e) {
                        throw new ServicesException(1006, e.getMessage());
                    }
                }).get();
                executor.shutdown();
            }
            offlineSyncResponse.setLastSyncTime(request.getCurrentSyncTime());
            offlineSyncLog.setStatus(Constants.SUCCESS);
            // Persist only a compact summary (list sizes), NOT the full response payload.
            // Previously the entire OfflineSyncResponseDTO was converted to a Map and stored in
            // offline_sync_log.response_data, which under load produced 10-80 MB jsonb rows per
            // sync request. That:
            //   (a) doubled the heap footprint of this service on the hot path (convertValue
            //       allocates a map of the same nested shape as the DTO),
            //   (b) issued a large synchronous DB write at the end of every sync,
            //   (c) caused the offline_sync_log table to grow uncontrollably.
            // If the full payload is ever needed for forensics, dump it to S3 asynchronously
            // from a background job instead of storing it inline.
            offlineSyncLog.setResponseData(buildSyncResponseSummary(offlineSyncResponse));
        } catch (Exception e) {
            offlineSyncLog.setStatus(Constants.FAILED);
            offlineSyncLog.setErrorMessage(e.getMessage());
            Logger.logError(ErrorConstants.EXECUTION_EXCEPTION_MESSAGE + e);
            Thread.currentThread().interrupt();
            throw new ServicesException(1006, e.getMessage());
        } finally {
            offlineSyncLogRepository.save(offlineSyncLog);
        }
        return offlineSyncResponse;
    }

    /**
     * Holder for {@link #resolveSyncContext} results, shared by the domain-scoped
     * fetch-synced-* methods below (households/members/pregnancy-info/follow-ups).
     */
    private record SyncContext(String authToken, String client, boolean skipVillageScopedData,
                                boolean skipFollowUps, OfflineSyncLog offlineSyncLog) {
    }

    /**
     * Shared per-request setup for the domain-scoped offline-sync fetch endpoints introduced
     * alongside {@link #fetchSyncedData}: validates villageIds, opens the offline_sync_log row,
     * resolves the downstream auth token/role, and computes the skip-role flags. Mirrors the
     * setup inlined at the top of {@link #fetchSyncedData} (kept separate/untouched there so
     * that existing method's behavior is unaffected by this addition).
     */
    private SyncContext resolveSyncContext(RequestDTO request, String methodName) {
        if (Objects.isNull(request) || Objects.isNull(request.getVillageIds()) || request.getVillageIds().isEmpty()) {
            throw new BadRequestException(1010);
        }
        OfflineSyncLog offlineSyncLog = logOfflineSync(request, methodName);
        offlineSyncLog.setLastSyncTime(request.getLastSyncTime());
        String client = CommonUtil.getClient();
        request.setCurrentSyncTime(new Date());
        Optional<UserContextDTO> ctxOpt = activeNonJobUserContext();
        String authToken = ctxOpt.isPresent() ? CommonUtil.getAuthToken() : getAccessToken();
        if (ctxOpt.isPresent()) {
            request.setRoleName(ctxOpt.get().getRoles().get(0).getName());
            if (Objects.isNull(request.getUserId())) {
                request.setUserId(ctxOpt.get().getId());
            }
        }
        return new SyncContext(authToken, client, isVillageScopeSkipRole(request.getRoleName()),
                isProgramOrganizerOrFieldOrganizerRole(request.getRoleName()), offlineSyncLog);
    }

    /**
     * Finalizes a domain-scoped sync log row opened by {@link #resolveSyncContext}: success with
     * a list-size summary (mirrors {@link #fetchSyncedData}'s use of {@link #buildSyncResponseSummary}),
     * or failure with the error message. Always saves exactly once.
     */
    private void completeSyncLog(OfflineSyncLog offlineSyncLog, OfflineSyncResponseDTO response, Exception error) {
        if (Objects.isNull(error)) {
            offlineSyncLog.setStatus(Constants.SUCCESS);
            offlineSyncLog.setResponseData(buildSyncResponseSummary(response));
        } else {
            offlineSyncLog.setStatus(Constants.FAILED);
            offlineSyncLog.setErrorMessage(error.getMessage());
            Logger.logError(ErrorConstants.EXECUTION_EXCEPTION_MESSAGE + error);
        }
        offlineSyncLogRepository.save(offlineSyncLog);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public OfflineSyncResponseDTO fetchSyncedHouseholds(RequestDTO request) {
        SyncContext ctx = resolveSyncContext(request, Constants.FETCH_HOUSEHOLDS_METHOD);
        OfflineSyncResponseDTO response = new OfflineSyncResponseDTO();
        try {
            response.setHouseholds(ctx.skipVillageScopedData()
                    ? Collections.emptyList()
                    : spiceServiceApiInterface.getHouseholdListV2(ctx.authToken(), ctx.client(), request));
            response.setLastSyncTime(request.getCurrentSyncTime());
            completeSyncLog(ctx.offlineSyncLog(), response, null);
        } catch (Exception e) {
            completeSyncLog(ctx.offlineSyncLog(), response, e);
            throw new ServicesException(1006, e.getMessage());
        }
        return response;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public OfflineSyncResponseDTO fetchSyncedMembers(RequestDTO request) {
        SyncContext ctx = resolveSyncContext(request, Constants.FETCH_MEMBERS_METHOD);
        OfflineSyncResponseDTO response = new OfflineSyncResponseDTO();
        try {
            response.setMembers(spiceServiceApiInterface.getHouseholdMemberListV2(ctx.authToken(), ctx.client(), request));
            response.setLastSyncTime(request.getCurrentSyncTime());
            completeSyncLog(ctx.offlineSyncLog(), response, null);
        } catch (Exception e) {
            completeSyncLog(ctx.offlineSyncLog(), response, e);
            throw new ServicesException(1006, e.getMessage());
        }
        return response;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public OfflineSyncResponseDTO fetchSyncedPregnancyInfo(RequestDTO request) {
        SyncContext ctx = resolveSyncContext(request, Constants.FETCH_PREGNANCY_INFO_METHOD);
        OfflineSyncResponseDTO response = new OfflineSyncResponseDTO();
        try {
            response.setPregnancyInfos(ctx.skipVillageScopedData()
                    ? Collections.emptyList()
                    : spiceServiceApiInterface.getPregnancyInfoByVillagesV2(ctx.authToken(), ctx.client(), request));
            response.setLastSyncTime(request.getCurrentSyncTime());
            completeSyncLog(ctx.offlineSyncLog(), response, null);
        } catch (Exception e) {
            completeSyncLog(ctx.offlineSyncLog(), response, e);
            throw new ServicesException(1006, e.getMessage());
        }
        return response;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public OfflineSyncResponseDTO fetchSyncedFollowUps(RequestDTO request) {
        SyncContext ctx = resolveSyncContext(request, Constants.FETCH_FOLLOW_UPS_METHOD);
        OfflineSyncResponseDTO response = new OfflineSyncResponseDTO();
        try {
            response.setFollowUps(ctx.skipFollowUps()
                    ? Collections.emptyList()
                    : spiceServiceApiInterface.getFollowUpListV2(ctx.authToken(), ctx.client(), request));
            response.setFollowUpCriteria(getFollowUpCriteriaCached(ctx.authToken(), ctx.client(), request));
            response.setLastSyncTime(request.getCurrentSyncTime());
            completeSyncLog(ctx.offlineSyncLog(), response, null);
        } catch (Exception e) {
            completeSyncLog(ctx.offlineSyncLog(), response, e);
            throw new ServicesException(1006, e.getMessage());
        }
        return response;
    }

    /**
     * Returns the FollowUpCriteria for the given appType, served from a short-lived in-process
     * cache (TTL = {@code app.follow-up-criteria-cache-ttl-seconds}, default 300s).
     * <p>
     * The upstream FollowUpCriteria values in spice-service are built purely from
     * {@code @Value}-injected static config (no DB, no FHIR) and never change at runtime, so
     * the cache primarily eliminates a redundant Feign round-trip on every /fetch-synced-data
     * request. Under a 5-thread load test against the same appType this reduces 5 Feign calls
     * per burst to 1 (cold) + 4 (cache hits).
     * <p>
     * Concurrency: we accept a benign race where two threads may both observe an expired
     * entry and both call the upstream (dog-piling). This is a deliberate trade-off for
     * simplicity — the upstream call is cheap and the dog-piling window is tiny. If this ever
     * becomes measurable, wrap the populate path in a {@link java.util.concurrent.ConcurrentHashMap#compute}
     * block keyed on appType.
     */
    private FollowUpCriteria getFollowUpCriteriaCached(String authToken, String client, RequestDTO request) {
        String appType = request == null || request.getAppType() == null || request.getAppType().isBlank()
                ? "default"
                : request.getAppType().trim().toLowerCase(java.util.Locale.ROOT);
        CachedFollowUpCriteria cached = followUpCriteriaCache.get(appType);
        if (cached != null && cached.isFresh()) {
            return cached.value;
        }
        FollowUpCriteria fresh = spiceServiceApiInterface.getFollowUpCriteria(authToken, client, request);
        if (fresh != null) {
            long ttlMs = Math.max(1L, followUpCriteriaCacheTtlSeconds) * 1000L;
            followUpCriteriaCache.put(appType, new CachedFollowUpCriteria(fresh, System.currentTimeMillis() + ttlMs));
        }
        return fresh;
    }

    /**
     * Builds a compact summary of an {@link OfflineSyncResponseDTO} suitable for storing in
     * offline_sync_log.response_data. Captures the size of every sub-list plus lastSyncTime,
     * which is enough to triage "did the client receive data?" without persisting the full
     * response payload.
     */
    private Map<String, Object> buildSyncResponseSummary(OfflineSyncResponseDTO response) {
        Map<String, Object> summary = new LinkedHashMap<>();
        if (response == null) {
            return summary;
        }
        summary.put("households", response.getHouseholds() == null ? 0 : response.getHouseholds().size());
        summary.put("members", response.getMembers() == null ? 0 : response.getMembers().size());
        summary.put("householdMemberLinks", response.getHouseholdMemberLinks() == null ? 0 : response.getHouseholdMemberLinks().size());
        // Unlike the other fields here, the full list is stored (not just a size) because
        // pregnancy info needs to be available for debugging directly from
        // offline_sync_log, not just the count. Keep this in mind if this method grows
        // more such exceptions - each one reintroduces the row-bloat risk the summary
        // approach above was built to avoid.
        summary.put("pregnancyInfos", response.getPregnancyInfos());
        summary.put("followUps", response.getFollowUps() == null ? 0 : response.getFollowUps().size());
        summary.put("communityProfiles", response.getCommunityProfiles() == null ? 0 : response.getCommunityProfiles().size());
        summary.put("treatmentDetails", response.getTreatmentDetails() == null ? 0 : response.getTreatmentDetails().size());
        summary.put("rxBuddies", response.getRxBuddies() == null ? 0 : response.getRxBuddies().size());
        summary.put("ancResults", response.getAncResults() == null ? 0 : response.getAncResults().size());
        summary.put("patientDetails", response.getPatientDetails() == null ? 0 : response.getPatientDetails().size());
        summary.put("hasFollowUpCriteria", response.getFollowUpCriteria() != null);
        summary.put("lastSyncTime", response.getLastSyncTime());
        return summary;
    }

    /**
     * {@inheritDoc}
     */
    public void uploadSignatures(List<MultipartFile> signatureFiles, ProvenanceDTO provenance) {
        String authToken = resolveDownstreamAuthToken();
        String client = CommonUtil.getClient();
        List<CompletableFuture<Void>> futures = signatureFiles.stream()
                .map(file -> helperService.uploadConsentFormFileToS3(file)
                        .thenAccept(url -> {
                            String filename = file.getOriginalFilename();
                            int lastIndexOfDot = filename.lastIndexOf(Constants.DOT);
                            if (lastIndexOfDot != -Constants.ONE) {
                                filename = filename.substring(Constants.ZERO, lastIndexOfDot);
                            }
                            RequestDTO request = new RequestDTO();
                            request.setMemberId(filename);
                            request.setSignature(url);
                            request.setProvenance(provenance);
                            spiceServiceApiInterface.updateSignature(authToken, client, request);
                        })).toList();
        CompletableFuture<Void> allUploads = CompletableFuture.allOf(futures.toArray(new CompletableFuture[Constants.ZERO]));
        try {
            allUploads.get();
        } catch (InterruptedException e) {
            Logger.logError(e);
            Thread.currentThread().interrupt();
            throw new ServicesException(1006, e.getMessage());
        } catch (ExecutionException e) {
            Logger.logError(e);
            throw new ServicesException(1006, e.getMessage());
        }
    }

    @Override
    public OfflineSyncLog fetchUserOfflineSyncDetails(Long userId) {
        return offlineSyncLogRepository.findFirstByMethodNameAndCreatedByOrderByIdDesc(Constants.CREATE_METHOD, userId);
    }

    /**
     * Logs an offline sync request for operations such as creation, fetching, and status retrieval.
     *
     * @param request    - Offline sync data, either as a Map or another object
     * @param methodName - Name of the method initiating the log
     * @return OfflineSyncLog object with populated fields
     */
    private OfflineSyncLog logOfflineSync(Object request, String methodName) {
        OfflineSyncLog offlineSyncLog = new OfflineSyncLog();
        offlineSyncLog.setStatus(Constants.IN_PROGRESS);
        Map<String, Object> requestData = request instanceof Map
                ? (Map<String, Object>) request
                : objectMapper.convertValue(request, Map.class);
        offlineSyncLog.setRequestData(requestData);
        offlineSyncLog.setMethodName(methodName);
        offlineSyncLog.setSyncMode((String) requestData.get(Constants.SYNC_MODE));
        offlineSyncLog.setAppVersion((String) requestData.get(Constants.APP_VERSION_NAME));
        offlineSyncLog.setDeviceId((String) requestData.get(Constants.DEVICE_ID));
        return offlineSyncLogRepository.save(offlineSyncLog);
    }

    private Optional<UserContextDTO> activeNonJobUserContext() {
        UserContextDTO ctx = UserContextHolder.getUserDto();
        if (ctx == null || Boolean.TRUE.equals(ctx.getIsJobUser())) {
            return Optional.empty();
        }
        return Optional.of(ctx);
    }

    private boolean isVillageScopeSkipRole(String roleName) {
        return com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_PROGRAM_ORGANIZER.equals(roleName)
                || com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_FIELD_ORGANIZER.equals(roleName)
                || com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_CHCP.equals(roleName);
    }

    /**
     * PO/FO do not sync village-scoped follow-ups. CHCP syncs follow-ups created by the logged-in user.
     */
    private boolean isProgramOrganizerOrFieldOrganizerRole(String roleName) {
        return com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_PROGRAM_ORGANIZER.equals(roleName)
                || com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_FIELD_ORGANIZER.equals(roleName);
    }

    private static <T> CompletableFuture<List<T>> supplyListAsyncOrEmpty(
            boolean skipCall, Supplier<List<T>> supplier, ExecutorService executor) {
        if (skipCall) {
            return CompletableFuture.completedFuture(Collections.emptyList());
        }
        return CompletableFuture.supplyAsync(supplier, executor);
    }

    /**
     * Snapshot actual Spice user id and role on member provenance while the real user context is active (offline queue).
     */
    private void enrichHouseholdMemberDtoProvenanceFromContext(HouseholdMemberDTO member) {
        Optional<UserContextDTO> ctxOpt = activeNonJobUserContext();
        if (ctxOpt.isEmpty() || member.getProvenance() == null) {
            return;
        }
        UserContextDTO ctx = ctxOpt.get();
        if (member.getProvenance().getSpiceUserId() == null) {
            member.getProvenance().setSpiceUserId(ctx.getId());
        }
        if (member.getProvenance().getSpiceRole() == null || member.getProvenance().getSpiceRole().isBlank()) {
            resolveCreatorRoleNameFromContext(ctx).ifPresent(member.getProvenance()::setSpiceRole);
        }
        if (member.getCreatedBySpiceUserId() == null && member.getProvenance().getSpiceUserId() != null) {
            member.setCreatedBySpiceUserId(member.getProvenance().getSpiceUserId());
        }
        if ((member.getCreatedByRoleName() == null || member.getCreatedByRoleName().isBlank())
                && member.getProvenance().getSpiceRole() != null
                && !member.getProvenance().getSpiceRole().isBlank()) {
            member.setCreatedByRoleName(member.getProvenance().getSpiceRole());
        }
    }

    /**
     * Backfills {@code provenance.spiceUserId} from the real, authenticated caller's own id while
     * that context is still active (this runs synchronously at ingest time, before the record is
     * queued for the JOB_USER-driven async consumer - see {@code AsyncSpiceUserContextHolder}) -
     * mirrors {@link #enrichHouseholdMemberDtoProvenanceFromContext} for record types whose
     * provenance carries no other creator-audit fields. Mobile does not reliably send this field,
     * so without this backfill the async consumer thread has no way to identify which real user a
     * given record belongs to, and district-override resolution for that record silently no-ops.
     */
    private void enrichProvenanceSpiceUserIdFromContext(ProvenanceDTO provenance) {
        if (provenance == null || provenance.getSpiceUserId() != null) {
            return;
        }
        activeNonJobUserContext().ifPresent(ctx -> provenance.setSpiceUserId(ctx.getId()));
    }

    /**
     * Map-based sibling of {@link #enrichProvenanceSpiceUserIdFromContext(ProvenanceDTO)}, for the
     * record types (household, household-member-link) ingested as raw {@code Map<String, Object>}
     * rather than typed DTOs.
     */
    @SuppressWarnings("unchecked")
    private void enrichMapProvenanceSpiceUserIdFromContext(Map<String, Object> recordMap) {
        Object provObj = recordMap.get(Constants.PROVENANCE);
        if (!(provObj instanceof Map)) {
            return;
        }
        Map<String, Object> provenance = (Map<String, Object>) provObj;
        if (provenance.get(Constants.SPICE_USER_ID) != null) {
            return;
        }
        activeNonJobUserContext().ifPresent(ctx -> provenance.put(Constants.SPICE_USER_ID, ctx.getId()));
    }

    /**
     * Assessment-specific sibling of {@link #enrichMapProvenanceSpiceUserIdFromContext} - an
     * assessment's provenance is nested one level down, under {@code encounter}, rather than at
     * the record's own top level.
     */
    @SuppressWarnings("unchecked")
    private void enrichAssessmentMapProvenanceSpiceUserIdFromContext(Map<String, Object> assessment) {
        Object encounterObj = assessment.get(Constants.ENCOUNTER);
        if (encounterObj instanceof Map) {
            enrichMapProvenanceSpiceUserIdFromContext((Map<String, Object>) encounterObj);
        }
    }

    @SuppressWarnings("unchecked")
    private void enrichHouseholdMemberMapProvenanceFromContext(Map<String, Object> householdMember) {
        Optional<UserContextDTO> ctxOpt = activeNonJobUserContext();
        if (ctxOpt.isEmpty()) {
            return;
        }
        UserContextDTO ctx = ctxOpt.get();
        Object provObj = householdMember.get(Constants.PROVENANCE);
        if (!(provObj instanceof Map)) {
            return;
        }
        Map<String, Object> provenance = (Map<String, Object>) provObj;
        provenance.computeIfAbsent(Constants.SPICE_USER_ID, k -> ctx.getId());
        provenance.compute(Constants.SPICE_ROLE, (k, v) -> (v instanceof String s && s.isBlank()) ? null : v);
        if (!provenance.containsKey(Constants.SPICE_ROLE)) {
            resolveCreatorRoleNameFromContext(ctx).ifPresent(r -> provenance.computeIfAbsent(Constants.SPICE_ROLE, k -> r));
        }
        if (householdMember.get(Constants.CREATED_BY_SPICE_USER_ID) == null) {
            Object spiceUserId = provenance.get(Constants.SPICE_USER_ID);
            if (spiceUserId != null) {
                householdMember.put(Constants.CREATED_BY_SPICE_USER_ID, spiceUserId);
            }
        }
        Object roleName = householdMember.get(Constants.CREATED_BY_ROLE_NAME);
        if (roleName == null || (roleName instanceof String s && s.isBlank())) {
            Object spiceRole = provenance.get(Constants.SPICE_ROLE);
            if (spiceRole instanceof String r && !r.isBlank()) {
                householdMember.put(Constants.CREATED_BY_ROLE_NAME, r);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void enrichNestedHouseholdMembersProvenanceInHouseholdMap(Map<String, Object> household) {
        Object membersObj = household.get(Constants.HOUSEHOLD_MEMBERS);
        if (!(membersObj instanceof List<?> list)) {
            return;
        }
        for (Object o : list) {
            if (o instanceof Map<?, ?>) {
                enrichHouseholdMemberMapProvenanceFromContext((Map<String, Object>) o);
            }
        }
    }

    private Optional<String> resolveCreatorRoleNameFromContext(UserContextDTO ctx) {
        if (ctx.getRoles() == null || ctx.getRoles().isEmpty()) {
            return Optional.empty();
        }
        List<String> names = ctx.getRoles().stream()
                .map(RoleDTO::getName)
                .filter(Objects::nonNull)
                .toList();
        if (names.isEmpty()) {
            return Optional.empty();
        }
        List<String> priority = List.of(
                com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_SHASTIYA_KORMI,
                com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_PROGRAM_ORGANIZER,
                com.mdtlabs.coreplatform.commonservice.common.Constants.ROLE_FIELD_ORGANIZER);
        for (String role : priority) {
            if (names.contains(role)) {
                return Optional.of(role);
            }
        }
        return Optional.of(names.get(0));
    }

    /**
     * <p>
     *     This method used to retrieve the linked organization ids bsed on userId.
     * </p>
     *
     * @param userId    user id.
     * @return          linked organization ids.
     */
    public List<Long> getOrganizationIdsBasedOnUserId(Long userId) {
        List<Long> organizationIds = new ArrayList<>();
        if (Objects.nonNull(userId)) {
            User user = userRepository.findByIdAndIsDeletedFalse(userId);
            Set<Organization> organizations = Objects.nonNull(user) ? user.getOrganizations() : null;
            if (Objects.nonNull(organizations) && !organizations.isEmpty()) {
                organizations.stream().forEach(organization -> {
                    organizationIds.add(organization.getId());
                });
            }
        }
        return organizationIds;
    }

    @Override
    public Boolean saveOfflineSyncLog(OfflineSyncLogDTO offlineSyncLogDTO) {
        try {
            offlineSyncLogRepository.save(modelMapper.map(offlineSyncLogDTO, OfflineSyncLog.class));
            return true;
        } catch (Exception exception) {
            Logger.logError(exception);
            return false;
        }

    }

    /**
     * {@inheritDoc}
     */
    @Override
    public OfflineSyncStatusDTO getLatestOfflineSyncStatus() {
        OfflineSyncStatusProjection projection = offlineSyncRepository.getLatestOfflineSyncStatus();
        if (Objects.isNull(projection)) {
            return null;
        }
        OfflineSyncStatusDTO dto = new OfflineSyncStatusDTO();
        dto.setId(projection.getId());
        dto.setStatus(projection.getStatus());
        dto.setUpdatedAt(projection.getUpdatedAt());
        return dto;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public OfflineSyncStatusDTO getNextOfflineSyncStatus(Long id) {
        OfflineSyncStatusProjection projection = offlineSyncRepository.getNextOfflineSyncStatus(id);
        if (Objects.isNull(projection)) {
            return null;
        }
        OfflineSyncStatusDTO dto = new OfflineSyncStatusDTO();
        dto.setId(projection.getId());
        dto.setStatus(projection.getStatus());
        dto.setUpdatedAt(projection.getUpdatedAt());
        return dto;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Long getInProgressCount() {
        return offlineSyncRepository.getInProgressCount(Constants.IN_PROGRESS);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Long getInProgressCount(String status) {
        return offlineSyncRepository.getInProgressCount(status);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Long getStatusCountFiltered(String status, String type, String assessmentType, List<Integer> spiceUserIds) {
        return offlineSyncRepository.getInProgressCountFiltered(status, type, assessmentType, spiceUserIds);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public List<OfflineSyncSummaryDTO> getOfflineSyncSummary(Date startDate, Date endDate, List<Integer> spiceUserIds, String status) {
        List<OfflineSyncSummaryProjection> projections = offlineSyncRepository.getOfflineSyncSummary(startDate, endDate, spiceUserIds, status);
        return projections.stream().map(projection -> new OfflineSyncSummaryDTO(
                projection.getSpiceUserId(),
                projection.getType(),
                projection.getAssessmentType(),
                projection.getStatus(),
                projection.getCount()
        )).toList();
    }
}
