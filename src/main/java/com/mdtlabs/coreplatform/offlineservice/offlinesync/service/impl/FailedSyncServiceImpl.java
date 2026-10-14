package com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ConsumerData;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryRequest;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryResult;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.UserSummaryProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.ParentRowProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.FailedSyncProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.FailedSyncClassifier;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.FailedSyncClassifier.Category;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.FailedSyncService;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

/**
 * Implementation of {@link FailedSyncService}.
 * <p>
 * A Household row is replayed as-is. An Assessment row is replayed through its parent
 * MemberAssessmentFollowUpMap row, and a HouseholdMember row through its parent HouseholdMemberMap row,
 * the same way the first sync processed them, because the consumer only understands the parent envelope -
 * {@code OfflineSyncServiceImpl.processRequestData} has no case for either child type and would silently
 * drop a message sent under one. Every re-queue first claims the row atomically (Failed to InProgress),
 * so two callers cannot queue the same row twice, which for a Household would create a duplicate.
 * </p>
 */
@Service
public class FailedSyncServiceImpl implements FailedSyncService {

    private static final int DEFAULT_LIST_DAYS = 7;
    private static final int DEFAULT_RETRY_DAYS = 3;
    private static final int MAX_DAYS = 90;
    private static final int DEFAULT_LIST_LIMIT = 100;
    private static final int MAX_LIST_LIMIT = 500;
    private static final int DEFAULT_RETRY_MAX = 20;
    private static final int MAX_RETRY_MAX = 50;
    private static final int ERROR_MAX_CHARS = 300;
    private static final List<String> SUPPORTED_TYPES = List.of(Constants.HOUSEHOLD, Constants.ASSESSMENT,
            Constants.HOUSEHOLD_MEMBER);

    /**
     * Child row type to the parent row type whose envelope the consumer replays it through. A type absent
     * from this map (Household) is replayed under its own id.
     */
    private static final Map<String, String> PARENT_TYPES = Map.of(
            Constants.ASSESSMENT, Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP,
            Constants.HOUSEHOLD_MEMBER, Constants.HOUSEHOLD_MEMBER_MAP);

    private static final String STUCK = "STUCK";
    private static final String LOG_PREFIX = "[FAILED-SYNC] ";

    private final OfflineSyncRepository offlineSyncRepository;
    private final UserRepository userRepository;
    private final ProducerService producerService;
    private final ObjectMapper objectMapper;

    /**
     * An InProgress row untouched for this long is treated as stuck. Retrying a row whose original message is
     * still queued or running would process it twice, so keep this well above normal processing time.
     */
    @Value("${app.failed-sync.stuck-minutes:60}")
    private int stuckMinutes;

    @Value("${cloud.aws.sqs.url.requestQueue}")
    private String requestQueueURL;

    public FailedSyncServiceImpl(OfflineSyncRepository offlineSyncRepository, UserRepository userRepository,
                                 ProducerService producerService, ObjectMapper objectMapper) {
        this.offlineSyncRepository = offlineSyncRepository;
        this.userRepository = userRepository;
        this.producerService = producerService;
        this.objectMapper = objectMapper;
    }

    @Override
    public List<FailedSyncDTO> listFailed(Integer sinceDays, String type, String category, Integer limit) {
        int days = clamp(sinceDays, DEFAULT_LIST_DAYS, 1, MAX_DAYS);
        int size = clamp(limit, DEFAULT_LIST_LIMIT, 1, MAX_LIST_LIMIT);
        List<String> types = SUPPORTED_TYPES.stream()
                .filter(supported -> Objects.isNull(type) || supported.equalsIgnoreCase(type)).toList();
        if (types.isEmpty()) {
            return List.of();
        }
        List<FailedSyncProjection> rows = offlineSyncRepository.findFailedSummaries(Constants.FAILED, Constants.IN_PROGRESS,
                stuckBefore(), since(days), types, PageRequest.of(0, size));
        Map<Long, Long> parents = findParentRows(rows);
        Map<Long, UserSummaryProjection> users = findUsers(rows);
        return rows.stream().map(row -> toDto(row, parents.get(row.getId()), users.get(row.getCreatedBy())))
                .filter(dto -> Objects.isNull(category) || dto.category().equalsIgnoreCase(category)).toList();
    }

    @Override
    public List<FailedSyncRetryResult> retry(FailedSyncRetryRequest request) {
        FailedSyncRetryRequest req = Objects.isNull(request)
                ? new FailedSyncRetryRequest(null, false, false, false, null, null) : request;
        int max = clamp(req.max(), DEFAULT_RETRY_MAX, 1, MAX_RETRY_MAX);
        boolean explicit = Objects.nonNull(req.ids()) && !req.ids().isEmpty();
        List<Long> ids = explicit ? req.ids().stream().distinct().limit(max).toList() : pickRetryable(req, max);
        Logger.logInfo(StringUtil.concatString(LOG_PREFIX, "retry requested by ", actor(), " ids=", ids.toString(),
                " force=", String.valueOf(req.force())));
        List<FailedSyncRetryResult> results = new ArrayList<>();
        ids.forEach(id -> results.add(retryOne(id, req.force())));
        return results;
    }

    private List<Long> pickRetryable(FailedSyncRetryRequest req, int max) {
        int days = clamp(req.sinceDays(), DEFAULT_RETRY_DAYS, 1, MAX_DAYS);
        return offlineSyncRepository.findFailedSummaries(Constants.FAILED, Constants.IN_PROGRESS, stuckBefore(),
                        since(days), SUPPORTED_TYPES, PageRequest.of(0, MAX_LIST_LIMIT)).stream()
                .filter(row -> Constants.IN_PROGRESS.equals(row.getStatus()) ? req.includeStuck()
                        : isAutoRetryable(FailedSyncClassifier.classify(row.getErrorMessage()), req))
                .map(FailedSyncProjection::getId).limit(max).toList();
    }

    private boolean isAutoRetryable(Category category, FailedSyncRetryRequest req) {
        return switch (category) {
            case TRANSIENT -> true;
            case BLANK -> req.includeBlank();
            case DETERMINISTIC -> req.force();
            case UNKNOWN -> false;
        };
    }

    private FailedSyncRetryResult retryOne(Long id, boolean force) {
        try {
            OfflineSync row = offlineSyncRepository.findByIdAndIsDeletedFalse(id);
            if (Objects.isNull(row)) {
                return skipped(id, "Row not found");
            }
            boolean stuck = Constants.IN_PROGRESS.equals(row.getStatus()) && Objects.nonNull(row.getUpdatedAt())
                    && row.getUpdatedAt().before(stuckBefore());
            if (!(Constants.FAILED.equals(row.getStatus()) || stuck) || Objects.nonNull(row.getFhirId())) {
                return skipped(id, "Not Failed or stuck InProgress, or already has a FHIR id");
            }
            if (!SUPPORTED_TYPES.contains(row.getType())) {
                return skipped(id, "Type " + row.getType() + " is not retryable here");
            }
            Category category = FailedSyncClassifier.classify(row.getErrorMessage());
            if (category == Category.DETERMINISTIC && !force) {
                return skipped(id, "Error looks deterministic, a retry will fail the same way; use force to override");
            }
            if (Constants.HOUSEHOLD_MEMBER.equals(row.getType()) && hasNoTxnId(row)) {
                return skipped(id, "Member carries no txnId, a replay would create it twice");
            }
            ConsumerData message = buildMessage(row);
            if (Objects.isNull(message)) {
                return skipped(id, "No parent " + PARENT_TYPES.get(row.getType()) + " row found to replay this "
                        + row.getType());
            }
            if (offlineSyncRepository.claimForRetry(id, Constants.FAILED, Constants.IN_PROGRESS,
                    stuckBefore()) == 0) {
                return skipped(id, "Already claimed by another retry");
            }
            return publish(id, message, row.getStatus());
        } catch (Exception e) {
            Logger.logError(StringUtil.concatString(LOG_PREFIX, "retry failed for ", String.valueOf(id), ": ",
                    e.getMessage()));
            return new FailedSyncRetryResult(id, FailedSyncRetryResult.ERROR, e.getClass().getSimpleName());
        }
    }

    private FailedSyncRetryResult publish(Long id, ConsumerData message, String originalStatus) {
        try {
            String body = objectMapper.writeValueAsString(List.of(message));
            producerService.sendMessage(body, Instant.now().toString(), new HashMap<>(message.getHeaders()),
                    requestQueueURL);
            Logger.logInfo(StringUtil.concatString(LOG_PREFIX, "queued ", String.valueOf(id), " by ", actor()));
            return new FailedSyncRetryResult(id, FailedSyncRetryResult.QUEUED,
                    "Queued as " + message.getHeaders().get(Constants.FIELD_TRACE_ID));
        } catch (Exception e) {
            offlineSyncRepository.releaseClaim(id, Constants.IN_PROGRESS, originalStatus);
            Logger.logError(StringUtil.concatString(LOG_PREFIX, "publish failed for ", String.valueOf(id), ": ",
                    e.getMessage()));
            return new FailedSyncRetryResult(id, FailedSyncRetryResult.ERROR, "Publish failed, row left " + originalStatus);
        }
    }

    private ConsumerData buildMessage(OfflineSync row) throws JsonProcessingException {
        String parentType = PARENT_TYPES.get(row.getType());
        if (Objects.isNull(parentType)) {
            return consumerData(objectMapper.writeValueAsString(row.getRequestData()), row.getId());
        }
        Long parentId = findParents(parentType, List.of(row.getRequestId())).get(row.getRequestId());
        if (Objects.isNull(parentId)) {
            return null;
        }
        return Constants.HOUSEHOLD_MEMBER.equals(row.getType())
                ? memberMessage(row, parentId) : assessmentMessage(row, parentId);
    }

    private ConsumerData assessmentMessage(OfflineSync row, Long parentId) throws JsonProcessingException {
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put(Constants.HOUSEHOLD_MEMBER_ID, memberIdOf(row.getRequestData()));
        envelope.put(Constants.FOLLOW_UPS, null);
        envelope.put(Constants.ASSESSMENTS, List.of(row.getRequestData()));
        return consumerData(objectMapper.writeValueAsString(envelope), parentId);
    }

    /**
     * Rebuilds the parent HouseholdMemberMap envelope carrying only this one member, so the consumer's
     * {@code processHouseholdMemberData} replays it exactly as the first sync did and the other members of
     * that request - which may well have succeeded - are left alone.
     * <p>
     * The envelope is the parent's own stored request_data with {@code householdMembers} put back, rather
     * than a fabricated one, so {@code householdId} and anything else the parent carries survive the replay
     * instead of being nulled out when the consumer re-saves the parent row.
     * </p>
     *
     * @param row      the failed member row
     * @param parentId its parent HouseholdMemberMap row
     * @return the message, or null when the parent row has gone
     */
    private ConsumerData memberMessage(OfflineSync row, Long parentId) throws JsonProcessingException {
        OfflineSync parent = offlineSyncRepository.findByIdAndIsDeletedFalse(parentId);
        if (Objects.isNull(parent)) {
            return null;
        }
        Map<String, Object> envelope = new LinkedHashMap<>(Objects.isNull(parent.getRequestData())
                ? Map.of() : parent.getRequestData());
        envelope.put(Constants.HOUSEHOLD_MEMBERS, List.of(row.getRequestData()));
        return consumerData(objectMapper.writeValueAsString(envelope), parentId);
    }

    /**
     * The consumer dedupes a replayed member against its existing row by the txnId inside request_data
     * ({@code OfflineSyncServiceImpl.resolveOrCreateOfflineSyncs}). With no txnId it takes the create branch
     * instead, inserting a second row and pushing the member to FHIR a second time, so a member row that
     * carries none is never replayed. Matches {@code normalizeTxnId}, which also treats the literal string
     * "null" as absent.
     *
     * @param row the failed member row
     * @return true when request_data carries no usable txnId
     */
    private boolean hasNoTxnId(OfflineSync row) {
        Object txnId = Objects.isNull(row.getRequestData()) ? null : row.getRequestData().get(Constants.TXN_ID);
        String value = Objects.isNull(txnId) ? "" : String.valueOf(txnId).trim();
        return value.isEmpty() || "null".equalsIgnoreCase(value);
    }

    @SuppressWarnings("unchecked")
    private Object memberIdOf(Map<String, Object> requestData) {
        Object encounter = Objects.isNull(requestData) ? null : requestData.get(Constants.ENCOUNTER);
        return encounter instanceof Map<?, ?> map ? ((Map<String, Object>) map).get(Constants.MEMBER_ID) : null;
    }

    private ConsumerData consumerData(String payload, Long traceId) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, String.valueOf(traceId));
        headers.put(Constants.FIELD_MESSAGE_GROUP_ID, Instant.now().toString());
        ConsumerData data = new ConsumerData();
        data.setPayload(payload);
        data.setHeaders(headers);
        return data;
    }

    private Map<String, Long> findParents(String parentType, List<String> requestIdList) {
        List<String> requestIds = requestIdList.stream().filter(Objects::nonNull).distinct().toList();
        if (requestIds.isEmpty()) {
            return Map.of();
        }
        return offlineSyncRepository.findParentsByRequestId(parentType, requestIds)
                .stream().collect(Collectors.toMap(ParentRowProjection::getRequestId,
                        ParentRowProjection::getId, (first, second) -> first, HashMap::new));
    }

    /**
     * Parent row id per child row id, one query per parent type present in the page. Keyed by row id and
     * not by request_id because one sync request routinely carries both an Assessment and a
     * HouseholdMember, whose parents are two different rows sharing that same request_id.
     *
     * @param rows the page being listed
     * @return parent id per child row id, with no entry for a row that has no parent
     */
    private Map<Long, Long> findParentRows(List<FailedSyncProjection> rows) {
        Map<Long, Long> parentByRowId = new HashMap<>();
        PARENT_TYPES.forEach((childType, parentType) -> {
            Map<String, Long> byRequestId = findParents(parentType, rows.stream()
                    .filter(row -> childType.equals(row.getType())).map(FailedSyncProjection::getRequestId).toList());
            rows.stream().filter(row -> childType.equals(row.getType()))
                    .filter(row -> Objects.nonNull(byRequestId.get(row.getRequestId())))
                    .forEach(row -> parentByRowId.put(row.getId(), byRequestId.get(row.getRequestId())));
        });
        return parentByRowId;
    }

    private Map<Long, UserSummaryProjection> findUsers(List<FailedSyncProjection> rows) {
        List<Long> userIds = rows.stream().map(FailedSyncProjection::getCreatedBy).filter(Objects::nonNull)
                .distinct().toList();
        if (userIds.isEmpty()) {
            return Map.of();
        }
        return userRepository.findUserSummaries(userIds).stream()
                .collect(Collectors.toMap(UserSummaryProjection::getUserId, Function.identity(), (a, b) -> a));
    }

    private FailedSyncDTO toDto(FailedSyncProjection row, Long parentId, UserSummaryProjection user) {
        boolean stuckRow = Constants.IN_PROGRESS.equals(row.getStatus());
        Category category = FailedSyncClassifier.classify(row.getErrorMessage());
        String categoryName = stuckRow ? STUCK : category.name();
        // A member with no txnId is refused by retryOne (it would be created twice); the txn_id column is
        // written from the same DTO value as the one in request_data that the dedupe keys off.
        boolean replayable = (!PARENT_TYPES.containsKey(row.getType()) || Objects.nonNull(parentId))
                && (!Constants.HOUSEHOLD_MEMBER.equals(row.getType()) || Objects.nonNull(row.getTxnId()));
        return new FailedSyncDTO(row.getId(), row.getType(), row.getStatus(), row.getRetryAttempts(), row.getTxnId(),
                row.getRequestId(), row.getAppVersion(), row.getDeviceId(), row.getCreatedBy(),
                Objects.isNull(user) ? null : user.getUsername(), rolesOf(user), truncate(row.getErrorMessage()), categoryName,
                replayable && !stuckRow && category == Category.TRANSIENT, parentId, row.getUpdatedAt());
    }

    private List<String> rolesOf(UserSummaryProjection user) {
        return Objects.isNull(user) || Objects.isNull(user.getRoles()) ? List.of()
                : Arrays.stream(user.getRoles().split(",")).filter(role -> !role.isBlank()).toList();
    }

    private String truncate(String text) {
        return Objects.nonNull(text) && text.length() > ERROR_MAX_CHARS ? text.substring(0, ERROR_MAX_CHARS) : text;
    }

    private FailedSyncRetryResult skipped(Long id, String detail) {
        return new FailedSyncRetryResult(id, FailedSyncRetryResult.SKIPPED, detail);
    }

    private Date stuckBefore() {
        return Date.from(Instant.now().minus(stuckMinutes, ChronoUnit.MINUTES));
    }

    private Date since(int days) {
        return Date.from(Instant.now().minus(days, ChronoUnit.DAYS));
    }

    private int clamp(Integer value, int fallback, int min, int maxValue) {
        return Math.clamp(Objects.isNull(value) ? fallback : value, min, maxValue);
    }

    private String actor() {
        return Objects.nonNull(UserContextHolder.getUserDto())
                ? String.valueOf(UserContextHolder.getUserDto().getUsername()) : "system";
    }
}
