package com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl;

import com.mdtlabs.coreplatform.offlineservice.reliability.RabbitMqReliabilityProperties;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.util.Pagination;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.MdcMessageHeaders;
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
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncOutboxService;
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
    private static final int DEFAULT_SKIP = 0;
    private static final int MAX_SKIP = 1_000_000;
    /**
     * How far a category-filtered listing reads into the look-back window before giving up. Rows past this
     * are not reachable by that filter; narrow sinceDays to bring them into view.
     */
    private static final int MAX_CATEGORY_SCAN = 2_000;
    private static final int DEFAULT_RETRY_MAX = 20;
    private static final int MAX_RETRY_MAX = 50;
    private static final int ERROR_MAX_CHARS = 300;
    private static final List<String> SUPPORTED_TYPES = List.of(Constants.HOUSEHOLD, Constants.ASSESSMENT,
            Constants.HOUSEHOLD_MEMBER);
    /** Times a replay is offered to the outbox while an earlier pending entry for the same parent blocks it. */
    private static final int ENQUEUE_MAX_ATTEMPTS = 8;

    /** How an attempt to put a replay in the outbox ended. */
    private enum EnqueueOutcome {
        /** The replay is in the outbox. */
        QUEUED,
        /** A pending entry for the parent still blocked it after the bounded wait. */
        BLOCKED,
        /** The thread was interrupted during the wait, so the replay was not offered again. */
        INTERRUPTED
    }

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
    private OfflineSyncOutboxService offlineSyncOutboxService;

    /** UHIS-3190 flag. Off keeps the replay on the original direct publish. */
    private RabbitMqReliabilityProperties reliability = new RabbitMqReliabilityProperties();

    /**
     * An InProgress row untouched for this long is treated as stuck. Retrying a row whose original message is
     * still queued or running would process it twice, so keep this well above normal processing time.
     */
    @Value("${app.failed-sync.stuck-minutes:60}")
    private int stuckMinutes;

    /** Wait between those attempts; the publisher runs every second, so 8 x 250 ms covers a normal tick. */
    @Value("${app.failed-sync.enqueue-wait-ms:250}")
    private long enqueueWaitMillis;

    @Value("${cloud.aws.sqs.url.requestQueue}")
    private String requestQueueURL;

    /** Absent from the context while the UHIS-3190 feature is off. */
    @Autowired(required = false)
    public void setOfflineSyncOutboxService(OfflineSyncOutboxService offlineSyncOutboxService) {
        this.offlineSyncOutboxService = offlineSyncOutboxService;
    }

    @Autowired
    public void setReliability(RabbitMqReliabilityProperties reliability) {
        this.reliability = reliability;
    }

    /** The outbox when the feature is on, otherwise null so the caller publishes directly. */
    private OfflineSyncOutboxService outbox() {
        return reliability.isEnabled() ? offlineSyncOutboxService : null;
    }

    public FailedSyncServiceImpl(OfflineSyncRepository offlineSyncRepository, UserRepository userRepository,
                                 ProducerService producerService, ObjectMapper objectMapper) {
        this.offlineSyncRepository = offlineSyncRepository;
        this.userRepository = userRepository;
        this.producerService = producerService;
        this.objectMapper = objectMapper;
    }

    @Override
    public ResponseListDTO<FailedSyncDTO> listFailed(Integer sinceDays, String type, String category, Integer skip,
                                                     Integer limit, Long spiceUserId) {
        List<String> types = typesFor(type);
        if (types.isEmpty()) {
            return new ResponseListDTO<>(List.of(), 0L);
        }
        Pageable pageable = pageableFor(skip, limit);
        // Both queries must see one window, or a row crossing the stuck threshold mid-call would be counted
        // but not listed.
        Date stuckBefore = stuckBefore();
        Date since = since(clamp(sinceDays, DEFAULT_LIST_DAYS, 1, MAX_DAYS));
        return Objects.isNull(category) ? pageInSql(types, stuckBefore, since, pageable, spiceUserId)
                : pageByCategory(types, stuckBefore, since, category, pageable, spiceUserId);
    }

    @Override
    public ResponseListDTO<FailedSyncDTO> listRecovered(Integer sinceDays, String type, String category, Integer skip,
                                                        Integer limit, Long spiceUserId) {
        List<String> types = typesFor(type);
        if (types.isEmpty()) {
            return new ResponseListDTO<>(List.of(), 0L);
        }
        Pageable pageable = pageableFor(skip, limit);
        Date since = since(clamp(sinceDays, DEFAULT_LIST_DAYS, 1, MAX_DAYS));
        if (Objects.isNull(category)) {
            // One window for both, as in listFailed: the count must describe the page it is reported with.
            long total = Objects.isNull(spiceUserId)
                    ? offlineSyncRepository.countRecoveredSummaries(Constants.SUCCESS, since, types)
                    : offlineSyncRepository.countRecoveredSummariesByUser(Constants.SUCCESS, since, types, spiceUserId);
            return new ResponseListDTO<>(toDtos(recoveredRows(since, types, spiceUserId, pageable)), total);
        }
        // Same bounded scan as the Failed listing, for the same reason: the classifier runs in Java, so the
        // rows have to be read before they can be filtered. The scan takes the newest rows first here.
        return sliceByCategory(recoveredRows(since, types, spiceUserId, PageRequest.of(0, MAX_CATEGORY_SCAN)),
                category, pageable);
    }

    /**
     * The supported types the filter leaves, empty when {@code type} names none of them.
     */
    private List<String> typesFor(String type) {
        return SUPPORTED_TYPES.stream()
                .filter(supported -> Objects.isNull(type) || supported.equalsIgnoreCase(type)).toList();
    }

    /**
     * Built by the shared util so these endpoints skip exactly like every other list endpoint, and so the
     * SQL and in-memory paths take their offset from one place.
     */
    private Pageable pageableFor(Integer skip, Integer limit) {
        return Pagination.setPagination(clamp(skip, DEFAULT_SKIP, 0, MAX_SKIP),
                clamp(limit, DEFAULT_LIST_LIMIT, 1, MAX_LIST_LIMIT));
    }

    /**
     * No category filter, so every filter is in the query: read just this page and count the rest.
     */
    private ResponseListDTO<FailedSyncDTO> pageInSql(List<String> types, Date stuckBefore, Date since,
                                                     Pageable pageable, Long spiceUserId) {
        long total = Objects.isNull(spiceUserId)
                ? offlineSyncRepository.countFailedSummaries(Constants.FAILED, Constants.IN_PROGRESS, stuckBefore,
                        since, types)
                : offlineSyncRepository.countFailedSummariesByUser(Constants.FAILED, Constants.IN_PROGRESS,
                        stuckBefore, since, types, spiceUserId);
        return new ResponseListDTO<>(toDtos(failedRows(stuckBefore, since, types, spiceUserId, pageable)), total);
    }

    /**
     * Category comes from {@link FailedSyncClassifier}, which the database cannot run, so the rows have to be
     * read before they can be filtered. Scanning a capped window keeps that bounded; classifying the
     * projections and slicing before building DTOs keeps the parent and user lookups to one page's worth.
     * The slice uses the same {@link Pageable} as the SQL path, so both skip alike.
     */
    private ResponseListDTO<FailedSyncDTO> pageByCategory(List<String> types, Date stuckBefore, Date since,
                                                          String category, Pageable pageable, Long spiceUserId) {
        return sliceByCategory(failedRows(stuckBefore, since, types, spiceUserId,
                PageRequest.of(0, MAX_CATEGORY_SCAN)), category, pageable);
    }

    /** The Failed rows, for one uploading user when {@code spiceUserId} is given, otherwise for everyone. */
    private List<FailedSyncProjection> failedRows(Date stuckBefore, Date since, List<String> types,
                                                  Long spiceUserId, Pageable pageable) {
        return Objects.isNull(spiceUserId)
                ? offlineSyncRepository.findFailedSummaries(Constants.FAILED, Constants.IN_PROGRESS, stuckBefore,
                        since, types, pageable)
                : offlineSyncRepository.findFailedSummariesByUser(Constants.FAILED, Constants.IN_PROGRESS,
                        stuckBefore, since, types, spiceUserId, pageable);
    }

    /** The recovered rows, for one uploading user when {@code spiceUserId} is given, otherwise for everyone. */
    private List<FailedSyncProjection> recoveredRows(Date since, List<String> types, Long spiceUserId,
                                                     Pageable pageable) {
        return Objects.isNull(spiceUserId)
                ? offlineSyncRepository.findRecoveredSummaries(Constants.SUCCESS, since, types, pageable)
                : offlineSyncRepository.findRecoveredSummariesByUser(Constants.SUCCESS, since, types, spiceUserId,
                        pageable);
    }

    /**
     * Keeps the scanned rows of one category and cuts the requested page out of them, so a category-filtered
     * listing pages and counts the same way whichever query produced the scan.
     */
    private ResponseListDTO<FailedSyncDTO> sliceByCategory(List<FailedSyncProjection> scanned, String category,
                                                           Pageable pageable) {
        List<FailedSyncProjection> matches = scanned.stream()
                .filter(row -> categoryOf(row).equalsIgnoreCase(category)).toList();
        int from = (int) Math.min(pageable.getOffset(), matches.size());
        int to = Math.min(from + pageable.getPageSize(), matches.size());
        return new ResponseListDTO<>(toDtos(matches.subList(from, to)), (long) matches.size());
    }

    private List<FailedSyncDTO> toDtos(List<FailedSyncProjection> rows) {
        Map<Long, Long> parents = findParentRows(rows);
        Map<Long, UserSummaryProjection> users = findUsers(rows);
        return rows.stream().map(row -> toDto(row, parents.get(row.getId()), users.get(row.getCreatedBy()))).toList();
    }

    @Override
    public List<FailedSyncRetryResult> retry(FailedSyncRetryRequest request) {
        FailedSyncRetryRequest req = Objects.isNull(request)
                ? new FailedSyncRetryRequest(null, false, false, false, null, null, null) : request;
        int max = clamp(req.max(), DEFAULT_RETRY_MAX, 1, MAX_RETRY_MAX);
        boolean explicit = Objects.nonNull(req.ids()) && !req.ids().isEmpty();
        List<Long> ids = explicit ? req.ids().stream().distinct().limit(max).toList() : pickRetryable(req, max);
        Logger.logInfo(StringUtil.concatString(LOG_PREFIX, "retry requested by ", actor(), " ids=", ids.toString(),
                " force=", String.valueOf(req.force())));
        List<FailedSyncRetryResult> results = new ArrayList<>();
        // Parents whose outbox slot stayed blocked during this call: their remaining siblings fail at once
        // instead of each waiting out the same bounded wait, which would add up to minutes for a bulk retry.
        Set<Long> blockedParents = new HashSet<>();
        ids.forEach(id -> results.add(retryOne(id, req.force(), blockedParents)));
        return results;
    }

    private List<Long> pickRetryable(FailedSyncRetryRequest req, int max) {
        int days = clamp(req.sinceDays(), DEFAULT_RETRY_DAYS, 1, MAX_DAYS);
        return failedRows(stuckBefore(), since(days), SUPPORTED_TYPES, req.spiceUserId(),
                        PageRequest.of(0, MAX_LIST_LIMIT)).stream()
                .filter(row -> Constants.IN_PROGRESS.equals(row.getStatus()) ? req.includeStuck()
                        : isAutoRetryable(FailedSyncClassifier.classify(row.getErrorMessage()), req))
                .map(FailedSyncProjection::getId).limit(max).toList();
    }

    private boolean isAutoRetryable(Category category, FailedSyncRetryRequest req) {
        return switch (category) {
            case TRANSIENT -> true;
            case BLANK -> req.includeBlank();
            case DETERMINISTIC -> req.force();
            case DUPLICATE, UNKNOWN -> false;
        };
    }

    private FailedSyncRetryResult retryOne(Long id, boolean force, Set<Long> blockedParents) {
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
            // Not even force retries a duplicate: replaying it would create the record its txnId check rejected.
            if (category == Category.DUPLICATE) {
                return skipped(id, "Rejected as a duplicate txnId within its request; duplicates are never retried");
            }
            if (category == Category.DETERMINISTIC && !force) {
                return skipped(id, "Error looks deterministic, a retry will fail the same way; use force to override");
            }
            if (stuck && needsTxnId(row)) {
                return skipped(id, "Stuck InProgress row has no txnId: a consumer that is still running could "
                        + "overwrite a stamped one and create a second row; retry it once it is Failed");
            }
            ConsumerData message = buildMessage(row);
            if (Objects.isNull(message)) {
                return skipped(id, "No parent " + PARENT_TYPES.get(row.getType()) + " row found to replay this "
                        + row.getType());
            }
            if (offlineSyncRepository.claimForRetry(id, Constants.FAILED, Constants.IN_PROGRESS,
                    stuckBefore(), actorId()) == 0) {
                return skipped(id, "Already claimed by another retry");
            }
            return replayClaimedRow(row, id, message, blockedParents);
        } catch (Exception e) {
            Logger.logError(StringUtil.concatString(LOG_PREFIX, "retry failed for ", String.valueOf(id), ": ",
                    e.getMessage()));
            return new FailedSyncRetryResult(id, FailedSyncRetryResult.ERROR, e.getClass().getSimpleName());
        }
    }

    /**
     * Stamps a txnId when the row needs one, then publishes. Anything that goes wrong after the row was
     * claimed gives the claim back, so a failure here never leaves the row InProgress.
     */
    private FailedSyncRetryResult replayClaimedRow(OfflineSync row, Long id, ConsumerData message,
                                                   Set<Long> blockedParents) {
        try {
            ConsumerData toSend = message;
            if (needsTxnId(row)) {
                toSend = withAssignedTxnId(row, id);
                if (Objects.isNull(toSend)) {
                    giveClaimBack(id, row);
                    return new FailedSyncRetryResult(id, FailedSyncRetryResult.ERROR,
                            "Could not assign a txnId, row left " + row.getStatus());
                }
            }
            return publish(id, toSend, row, blockedParents);
        } catch (Exception e) {
            giveClaimBack(id, row);
            Logger.logError(StringUtil.concatString(LOG_PREFIX, "replay failed for ", String.valueOf(id), ": ",
                    e.getMessage()));
            return new FailedSyncRetryResult(id, FailedSyncRetryResult.ERROR,
                    "Replay failed, row left " + row.getStatus());
        }
    }

    /**
     * Gives a claimed row back to its original status and puts back the {@code updated_at} it had before the
     * claim, so a stuck InProgress row is still stuck, and retryable, right after a failed attempt.
     */
    private void giveClaimBack(Long id, OfflineSync row) {
        offlineSyncRepository.releaseClaim(id, Constants.IN_PROGRESS, row.getStatus(),
                Objects.requireNonNullElseGet(row.getUpdatedAt(), Date::new));
    }

    /**
     * Enqueues the replay, waiting briefly while an earlier replay for the same parent is still pending.
     * <p>
     * The outbox allows one pending entry per offline_sync id and a replay of a child is addressed to its
     * parent, so siblings retried back to back collide: {@code enqueueExisting} answers false and nothing is
     * published. Ignoring that answer reported QUEUED for a message that was never sent and left the child
     * InProgress (UHIS-3483). The earlier entry is normally published within the publisher's next tick, so a
     * short bounded wait lets every sibling through; if it is still pending after that, the caller reports
     * an error instead of a false QUEUED.
     * </p>
     * <p>
     * The blocking entry is not necessarily a replay: it can be the parent's original create message that is
     * still waiting to be published.
     * </p>
     *
     * @return whether the replay was queued, still blocked after the wait, or the wait was interrupted
     */
    private EnqueueOutcome enqueueWhenFree(OfflineSyncOutboxService outboxService, Long parentId, String body,
                                           String traceId, String txnId, String deviceId) {
        int attempt = 1;
        while (!outboxService.enqueueExisting(parentId, body, traceId, txnId, deviceId)) {
            if (attempt == ENQUEUE_MAX_ATTEMPTS) {
                return EnqueueOutcome.BLOCKED;
            }
            if (!waitBeforeNextEnqueue()) {
                return EnqueueOutcome.INTERRUPTED;
            }
            attempt++;
        }
        return EnqueueOutcome.QUEUED;
    }

    /** @return false when the thread was interrupted, so the retry stops waiting */
    private boolean waitBeforeNextEnqueue() {
        if (enqueueWaitMillis <= 0) {
            return true;
        }
        try {
            Thread.sleep(enqueueWaitMillis);
            return true;
        } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * @param row the claimed row. Its own deviceId decides whether the replay goes back to the migration
     *            queue or the field queue (UHIS-3069), for the outbox and for the direct publish alike; it is
     *            never taken from the caller, because a replay runs as whichever admin triggered it from the
     *            Failed Sync screen. Its status and updated_at are what a failed attempt gives back.
     */
    private FailedSyncRetryResult publish(Long id, ConsumerData message, OfflineSync row,
                                          Set<Long> blockedParents) {
        String originalStatus = row.getStatus();
        String txnId = row.getTxnId();
        String deviceId = row.getDeviceId();
        try {
            String body = objectMapper.writeValueAsString(List.of(message));
            OfflineSyncOutboxService outboxService = outbox();
            if (outboxService != null) {
                Object trace = message.getHeaders().get(Constants.FIELD_TRACE_ID);
                Long parentId = Long.valueOf(String.valueOf(trace));
                if (blockedParents.contains(parentId)) {
                    giveClaimBack(id, row);
                    return new FailedSyncRetryResult(id, FailedSyncRetryResult.ERROR, blockedMessage(originalStatus));
                }
                EnqueueOutcome outcome = enqueueWhenFree(outboxService, parentId, body, String.valueOf(trace),
                        txnId, deviceId);
                if (outcome != EnqueueOutcome.QUEUED) {
                    giveClaimBack(id, row);
                    return notQueued(id, parentId, outcome, originalStatus, blockedParents);
                }
                Logger.logInfo(StringUtil.concatString(LOG_PREFIX, "queued ", String.valueOf(id), " by ", actor()));
                return new FailedSyncRetryResult(id, FailedSyncRetryResult.QUEUED,
                        "Queued as " + message.getHeaders().get(Constants.FIELD_TRACE_ID));
            }
            producerService.sendMessage(body, Instant.now().toString(), new HashMap<>(message.getHeaders()),
                    requestQueueURL, producerService.isMigrationDevice(deviceId));
            Logger.logInfo(StringUtil.concatString(LOG_PREFIX, "queued ", String.valueOf(id), " by ", actor()));
            return new FailedSyncRetryResult(id, FailedSyncRetryResult.QUEUED,
                    "Queued as " + message.getHeaders().get(Constants.FIELD_TRACE_ID));
        } catch (Exception e) {
            giveClaimBack(id, row);
            Logger.logError(StringUtil.concatString(LOG_PREFIX, "publish failed for ", String.valueOf(id), ": ",
                    e.getMessage()));
            return new FailedSyncRetryResult(id, FailedSyncRetryResult.ERROR, "Publish failed, row left " + originalStatus);
        }
    }

    private FailedSyncRetryResult notQueued(Long id, Long parentId, EnqueueOutcome outcome, String originalStatus,
                                            Set<Long> blockedParents) {
        if (outcome == EnqueueOutcome.INTERRUPTED) {
            Logger.logWarn(StringUtil.concatString(LOG_PREFIX, "not queued ", String.valueOf(id),
                    ": interrupted while waiting for the outbox, row left ", originalStatus));
            return new FailedSyncRetryResult(id, FailedSyncRetryResult.ERROR,
                    "Retry was interrupted while waiting for the outbox, row left " + originalStatus
                            + ". Retry it again.");
        }
        blockedParents.add(parentId);
        Logger.logWarn(StringUtil.concatString(LOG_PREFIX, "not queued ", String.valueOf(id),
                ": an outbox entry for parent ", String.valueOf(parentId),
                " is still pending, row left ", originalStatus));
        return new FailedSyncRetryResult(id, FailedSyncRetryResult.ERROR, blockedMessage(originalStatus));
    }

    private String blockedMessage(String originalStatus) {
        return "An earlier outbox entry for the same parent (a replay, or the original create message) is still "
                + "waiting to be published, row left " + originalStatus + ". Retry it again in a moment.";
    }

    /**
     * Builds the replay message. A Household is replayed as stored, under its own id.
     * <p>
     * Known risk, not handled here (UHIS-3030): nested members of a Household that carry no txnId cannot be
     * matched on replay, so each replay creates new member rows for them, and could create members again in
     * FHIR if spice-service's createHouseHold can fail halfway. Do not bulk-retry Failed Households that have
     * txnId-less members until that is confirmed.
     * </p>
     */
    private ConsumerData buildMessage(OfflineSync row) throws JsonProcessingException {
        String parentType = PARENT_TYPES.get(row.getType());
        if (Objects.isNull(parentType)) {
            return consumerData(objectMapper.writeValueAsString(row.getRequestData()), row.getId(), false);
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
        return consumerData(objectMapper.writeValueAsString(envelope), parentId, true);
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
        return consumerData(objectMapper.writeValueAsString(envelope), parentId, true);
    }

    /**
     * Gives a member or assessment row that has no txnId one, then rebuilds the replay message with it.
     * <p>
     * The consumer matches a replayed member or assessment to its existing row by txnId
     * ({@code OfflineSyncServiceImpl.resolveOrCreateOfflineSyncs}). With none it takes the create branch,
     * inserting a second row. Rows written by the migration script, or by old app versions, carry no txnId,
     * so one is stamped on the row (column and request_data) first. The replay then reuses the row.
     * Called only after the row has been claimed.
     * </p>
     *
     * @param row the claimed member or assessment row
     * @param id  its id
     * @return the message carrying the new txnId, or null when the row could not be updated
     */
    private ConsumerData withAssignedTxnId(OfflineSync row, Long id) throws JsonProcessingException {
        String txnId = UUID.randomUUID().toString();
        if (offlineSyncRepository.assignTxnId(id, txnId, Constants.IN_PROGRESS) == 0) {
            return null;
        }
        Map<String, Object> data = new LinkedHashMap<>(Objects.isNull(row.getRequestData())
                ? Map.of() : row.getRequestData());
        data.put(Constants.TXN_ID, txnId);
        row.setRequestData(data);
        row.setTxnId(txnId);
        Logger.logInfo(StringUtil.concatString(LOG_PREFIX, "assigned txnId to ", row.getType(), " row ",
                String.valueOf(id), " before replay"));
        return buildMessage(row);
    }

    /**
     * Members and assessments are matched to their existing row by txnId on replay, so those need one.
     * A Household is replayed under its own row id and is not matched by txnId.
     *
     * @param row the failed row
     * @return true when the row is a member or assessment with no usable txnId
     */
    private boolean needsTxnId(OfflineSync row) {
        return (Constants.HOUSEHOLD_MEMBER.equals(row.getType()) || Constants.ASSESSMENT.equals(row.getType()))
                && hasNoTxnId(row);
    }

    /**
     * Decided from the txn_id column, which is what the consumer's lookup uses. request_data is not a reliable
     * signal: a row rejected as an in-request duplicate has a null column but carries the accepted item's txnId
     * in request_data, and replaying that would overwrite the accepted item's row. Such a row is a distinct
     * record that never reached FHIR, so it gets a fresh txnId of its own. Matches {@code normalizeTxnId},
     * which also treats the literal string "null" as absent.
     *
     * @param row the failed row
     * @return true when the txn_id column holds no usable txnId
     */
    private boolean hasNoTxnId(OfflineSync row) {
        String value = Objects.isNull(row.getTxnId()) ? "" : row.getTxnId().trim();
        return value.isEmpty() || "null".equalsIgnoreCase(value);
    }

    @SuppressWarnings("unchecked")
    private Object memberIdOf(Map<String, Object> requestData) {
        Object encounter = Objects.isNull(requestData) ? null : requestData.get(Constants.ENCOUNTER);
        return encounter instanceof Map<?, ?> map ? ((Map<String, Object>) map).get(Constants.MEMBER_ID) : null;
    }

    /**
     * @param childReplay true for an Assessment / HouseholdMember replayed through its parent's envelope. The
     *                    header lets the consumer process the child even when the parent already finished; it
     *                    would otherwise drop the message as a duplicate delivery of a Success parent (I-1).
     */
    private ConsumerData consumerData(String payload, Long traceId, boolean childReplay) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, String.valueOf(traceId));
        headers.put(Constants.FIELD_MESSAGE_GROUP_ID, Instant.now().toString());
        MdcMessageHeaders.copyTo(headers);
        if (childReplay) {
            headers.put(Constants.FIELD_CHILD_REPLAY, Boolean.TRUE.toString());
        }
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

    /**
     * The category as the listing reports it, so filtering and display can never disagree. A stuck
     * InProgress row is STUCK whatever its error says.
     */
    private String categoryOf(FailedSyncProjection row) {
        return Constants.IN_PROGRESS.equals(row.getStatus()) ? STUCK
                : FailedSyncClassifier.classify(row.getErrorMessage()).name();
    }

    /**
     * A row that already reached Success is never retryable, whatever error it still carries from before:
     * it is done, and a replay of a succeeded Household would create a duplicate.
     */
    private FailedSyncDTO toDto(FailedSyncProjection row, Long parentId, UserSummaryProjection user) {
        String categoryName = categoryOf(row);
        boolean replayable = !Constants.SUCCESS.equals(row.getStatus())
                && (!PARENT_TYPES.containsKey(row.getType()) || Objects.nonNull(parentId));
        return new FailedSyncDTO(row.getId(), row.getType(), row.getStatus(), row.getRetryAttempts(),
                row.getManualRetryCount(), row.getTxnId(),
                row.getRequestId(), row.getAppVersion(), row.getDeviceId(), row.getCreatedBy(),
                Objects.isNull(user) ? null : user.getUsername(), rolesOf(user), truncate(row.getErrorMessage()), categoryName,
                replayable && Category.TRANSIENT.name().equals(categoryName), parentId, row.getUpdatedAt(),
                row.getUpdatedBy(), row.getUpdatedByUsername());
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

    /**
     * Id of the user who triggered this retry, written to {@code updated_by}. Null only when the call has no
     * user context; the controller rejects that before it reaches here.
     */
    private Long actorId() {
        return Objects.nonNull(UserContextHolder.getUserDto()) ? UserContextHolder.getUserDto().getId() : null;
    }
}
