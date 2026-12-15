package com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.EnumMap;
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
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.mdtlabs.coreplatform.offlineservice.common.dto.ConsumerData;
import com.mdtlabs.coreplatform.offlineservice.common.dto.CallRegisterDetailDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.OfflineSyncLogDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PatientDetailsDTO;
import feign.FeignException;
import org.apache.commons.lang3.StringUtils;
import org.modelmapper.ModelMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import com.mdtlabs.coreplatform.commonservice.apiinterface.AuthServiceApiInterface;
import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.commonservice.common.contexts.InternalAssertionContextHolder;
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
import com.mdtlabs.coreplatform.offlineservice.common.MdcMessageHeaders;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AncResultDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpCriteria;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberReferenceDataDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberMapDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.JobUserAuthCacheDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.MemberAssessmentFollowupMapDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentHistoryItemDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncStatusDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncSummaryDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PatientRequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncCandidate;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncCollection;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncOutcome;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ProvenanceDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SqsResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncResponsePayload;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
import com.mdtlabs.coreplatform.offlineservice.common.model.PreSyncFile;
import com.mdtlabs.coreplatform.offlineservice.helper.CallRegisterFollowUpMapper;
import com.mdtlabs.coreplatform.offlineservice.helper.HelperService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncLogRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.PreSyncFileRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.HouseholdMemberReferenceDataProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.OfflineSyncStatusProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.OfflineSyncSummaryProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.claim.OfflineSyncProcessingClaim;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncDirectPublisher;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncOutboxService;
import com.mdtlabs.coreplatform.offlineservice.reliability.OfflineSyncPublishMode;
import com.mdtlabs.coreplatform.offlineservice.reliability.RabbitMqReliabilityProperties;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

@Service
public class OfflineSyncServiceImpl implements OfflineSyncService {

    ProducerService producerService;

    private OfflineSyncOutboxService offlineSyncOutboxService;

    private OfflineSyncDirectPublisher offlineSyncDirectPublisher;

    /**
     * Direct-publish feature flag, {@code app.outbox.direct-publish.enabled}. Only acts with the UHIS-3190
     * flag on: true publishes each ingested row directly after commit and uses the outbox only when that
     * fails; false (default) keeps the outbox for every ingested row, exactly as before.
     * See {@link OfflineSyncPublishMode}.
     */
    @Value(OfflineSyncPublishMode.DIRECT_PUBLISH_ENABLED_PROPERTY)
    private boolean directPublishEnabled;

    /** UHIS-3190 flag. Off bypasses the outbox, the processing claim and the consumer retry policy. */
    private RabbitMqReliabilityProperties reliability = new RabbitMqReliabilityProperties();

    private TransactionTemplate ingestTransactions;

    /**
     * When true, a second delivery of a message that is already InProgress is skipped unless this
     * consumer wins the processing claim. Unit tests leave this false; the Spring context sets it true.
     */
    @Value("${app.outbox.consumer-claim-enabled:true}")
    private boolean consumerClaimEnabled;

    /**
     * Automatic re-queues after a consumer processing failure before the row is marked Failed, so a
     * row is executed at most {@code consumerMaxRetries + 1} times. 0 disables the automatic retry.
     * The initializer only serves instances built outside Spring (unit tests); the container always
     * injects the configured value.
     */
    @Value("${app.outbox.consumer-max-retries:3}")
    private int consumerMaxRetries = Constants.DEFAULT_CONSUMER_MAX_RETRIES;

    private OfflineSyncProcessingClaim processingClaim;

    ObjectMapper objectMapper;

    HelperService helperService;

    OfflineSyncRepository offlineSyncRepository;

    OfflineSyncLogRepository offlineSyncLogRepository;

    private SpiceServiceApiInterface spiceServiceApiInterface;

    private CqlApiInterface cqlApiInterface;

    private AuthServiceApiInterface authServiceApiInterface;

    private RedisTemplate<String, String> redisTemplate;

    private UserRepository userRepository;

    /**
     * Shared, bounded pool used for the /fetch-synced-data downstream Feign fan-out. Previously
     * this method created a fresh {@code Executors.newFixedThreadPool(6|10)} per request, so the
     * JVM's total thread count scaled with the number of concurrent requests (10 concurrent
     * requests -> 60-100 new OS threads) instead of being bounded by anything. A single shared
     * pool caps total fan-out threads regardless of how many requests are in flight; excess work
     * queues instead of spawning more threads. See {@link OfflineSyncExecutorConfig}.
     */
    private final ExecutorService offlineSyncFetchExecutor;

    /**
     * Upper bound on how long the /fetch-synced-data downstream fan-out may take before this
     * request gives up, cancels the outstanding futures, and fails fast. Without this, a single
     * stuck/slow downstream call left the calling thread (and this method's caller, the Tomcat
     * request thread) blocked on an unbounded {@code CompletableFuture.get()} until Nginx's own
     * ~300s timeout cut the connection - by then the request thread had been unusable for minutes.
     */
    @Value("${app.offlineSync.fetchTimeoutSeconds:300}")
    private long fetchTimeoutSeconds;

    private PreSyncFileRepository preSyncFileRepository;

    private PreSyncPayloadMerger preSyncPayloadMerger;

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

    /**
     * How long (seconds) a Redis-cached internal assertion may be reused before this instance mints
     * a replacement. Kept safely under {@code InternalAssertionService}'s ~300s mint TTL (common-service)
     * so a cached assertion is never handed to a Feign call after it has actually expired there.
     */
    @Value("${app.internal-assertion-cache-ttl-seconds:45}")
    private long internalAssertionCacheTtlSeconds;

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

    @Value("${cloud.aws.s3.bucket.pre-sync-folder:pre-sync/}")
    private String preSyncBucketFolder;

    /**
     * How often a pre-generated file is rebuilt from scratch instead of refreshed with deltas.
     * This is the only mechanism that drops records which left a user's scope, since such a
     * departure has no representation in any delta response - so the interval bounds how long a
     * stale record can survive in a first-sync payload.
     */
    @Value("${app.pre-sync.full-rebuild-interval-days:7}")
    private int preSyncFullRebuildIntervalDays;

    /**
     * A file generated more recently than this is left alone. Purely an idempotence guard so an
     * overlapping or manually re-run job does not redo the same night's work; it is not a
     * "already synced once, skip forever" rule, which would strand users who reinstall the app
     * months later with no pre-built file.
     */
    @Value("${app.pre-sync.freshness-window-hours:20}")
    private int preSyncFreshnessWindowHours;

    /**
     * How many of a single user's slices are assembled at once. The mobile first sync fetches the
     * split collections concurrently (its wall time is the slowest slice, not their sum); generating
     * them one after another instead makes a full rebuild take the sum, which is why generation can
     * look slower than the login it replaces. Fanning the slices out mirrors the client, so a user's
     * generation wall time collapses back to its slowest slice. Bounded because it multiplies with
     * {@code app.pre-sync.concurrency} (users in parallel) into downstream FHIR load - the product of
     * the two is the real concurrent-full-sync pressure on spice-service/fhir-mapper.
     */
    @Value("${app.pre-sync.slice-concurrency:5}")
    private int sliceConcurrency;

    /**
     * How the scheduled run decides whether a user's slice needs regenerating.
     * <p>
     * {@code LAZY} (default): a slice is (re)generated only when it is missing, its owner's scope
     * (villages/role/app) changed, or the full-rebuild interval elapsed. Otherwise it is left in
     * place and served stale - the client's follow-up delta sync, from the cursor embedded in the
     * served file, closes the gap. Most users are not about to do a first sync on any given day, so
     * this keeps the run cheap: it touches FHIR only for the users who actually need a new file, plus
     * the periodic full recreate that drops out-of-scope records and tombstones.
     * <p>
     * {@code PROACTIVE}: the original behaviour - past a short freshness window every slice is
     * refreshed with a delta merge on each run, keeping the follow-up delta minimal at the cost of
     * nightly FHIR load across the whole user base.
     */
    @Value("${app.pre-sync.refresh-strategy:LAZY}")
    private String preSyncRefreshStrategy;

    /**
     * Master switch for serving (and request-path persisting) pre-generated first-sync files.
     * Defaults to {@code false} so first sync uses the proven live API path until object storage
     * is validated. When {@code false}, every first sync skips the bucket entirely - so a broken
     * S3/GCS credential or bucket outage cannot strand users. The nightly generator is controlled
     * separately by {@code PRE_SYNC_SCHEDULING_ENABLED}; keep that off too during an incident.
     */
    @Value("${app.pre-sync.serve-enabled:false}")
    private boolean preSyncServeEnabled;

    /**
     * How many per-user pre-sync failures in a row get a full ERROR + stack trace before the rest of
     * the burst is collapsed to one WARN line with just the exception class and message. A sustained
     * DB/S3 outage otherwise fails every candidate in the nightly run (or every first-sync request),
     * each logging its own full trace - at prod user counts that is thousands of ELK docs in minutes
     * for what is a single underlying cause. See {@link #logPreSyncFailure}.
     */
    private static final int PRE_SYNC_FAILURE_TRACE_LIMIT = 20;

    /**
     * How long a gap between per-user pre-sync failures ends the current burst, giving the next
     * failure (a new incident, or an unrelated later one) its own full-trace budget.
     */
    private static final long PRE_SYNC_FAILURE_BURST_GAP_NANOS = TimeUnit.MINUTES.toNanos(5);

    private final AtomicInteger preSyncFailureBurstCount = new AtomicInteger(0);

    private final AtomicLong preSyncFailureBurstLastNanos = new AtomicLong(0);

    /**
     * How many times a single slice's downstream assembly is attempted before it is marked
     * {@link PreSyncOutcome#FAILED}. Only <em>transient</em> failures (a downstream 5xx or a
     * connection error - typically a fhirserver bounce mid-run) are retried; a business/4xx error
     * fails fast. Retrying matters because under the LAZY nightly cron a slice marked FAILED is not
     * reattempted until the next run, leaving that user's first sync on the slower live-assembly
     * fallback for ~24h. {@code 1} disables retrying.
     */
    @Value("${app.pre-sync.slice-retry-max-attempts:3}")
    private int preSyncSliceRetryMaxAttempts;

    /**
     * Base backoff between slice retry attempts; it doubles each attempt (e.g. 2s, 4s, 8s). Gives a
     * bounced downstream a moment to come back before the next attempt instead of hammering it.
     */
    @Value("${app.pre-sync.slice-retry-backoff-ms:2000}")
    private long preSyncSliceRetryBackoffMs;

    /**
     * Private, owner-only directory for gzipped pre-sync temp files. Defaults under {@code user.home}
     * (not the world-writable system temp) so Sonar S5443 stays clear - same approach as spice-service
     * in-app analytics.
     */
    @Value("${app.pre-sync.temp-dir:${user.home}/.offline-service/pre-sync}")
    private String preSyncTempDirPath;

    /** Lazily resolved owner-only directory backing {@link #preSyncTempDirPath}. */
    private final AtomicReference<Path> privatePreSyncTempDirectoryRef = new AtomicReference<>();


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
                                  AuthServiceApiInterface authServiceApiInterface, RedisTemplate<String, String> redisTemplate, UserRepository userRepository,
                                  ExecutorService offlineSyncFetchExecutor,
                                  PreSyncFileRepository preSyncFileRepository, PreSyncPayloadMerger preSyncPayloadMerger) {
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
        this.offlineSyncFetchExecutor = offlineSyncFetchExecutor;
        this.preSyncFileRepository = preSyncFileRepository;
        this.preSyncPayloadMerger = preSyncPayloadMerger;
    }

    /** Absent from the context while the UHIS-3190 feature is off. */
    @Autowired(required = false)
    public void setOfflineSyncOutboxService(OfflineSyncOutboxService offlineSyncOutboxService) {
        this.offlineSyncOutboxService = offlineSyncOutboxService;
    }

    /** Absent from the context while the UHIS-3190 feature is off. */
    @Autowired(required = false)
    public void setOfflineSyncDirectPublisher(OfflineSyncDirectPublisher offlineSyncDirectPublisher) {
        this.offlineSyncDirectPublisher = offlineSyncDirectPublisher;
    }

    /** Absent from the context while the UHIS-3190 feature is off. */
    @Autowired(required = false)
    public void setProcessingClaim(OfflineSyncProcessingClaim processingClaim) {
        this.processingClaim = processingClaim;
    }

    @Autowired
    public void setReliability(RabbitMqReliabilityProperties reliability) {
        this.reliability = reliability;
    }

    /** Runs one create request's UHIS-3190 ingest (queued rows, outbox entries and txnId ledgers) as one unit. */
    @Autowired
    public void setTransactionManager(PlatformTransactionManager transactionManager) {
        this.ingestTransactions = new TransactionTemplate(transactionManager);
    }

    /**
     * The outbox when the UHIS-3190 feature is on, otherwise null. Every publish decision goes through
     * here, so a null means the original direct publish.
     */
    private OfflineSyncOutboxService outbox() {
        return reliability.isEnabled() ? offlineSyncOutboxService : null;
    }

    /**
     * How a newly ingested row is published. Only the ingest path depends on it: consumer retries keep
     * using {@link #outbox()} whenever the feature is on, because they need the delayed backoff.
     */
    private OfflineSyncPublishMode publishMode() {
        return OfflineSyncPublishMode.resolve(Objects.nonNull(outbox()), directPublishEnabled);
    }

    /** The outbox when every ingested row is written to it ({@link OfflineSyncPublishMode#OUTBOX_ONLY}), otherwise null. */
    private OfflineSyncOutboxService ingestOutbox() {
        return publishMode() == OfflineSyncPublishMode.OUTBOX_ONLY ? offlineSyncOutboxService : null;
    }

    /** True when this delivery takes and renews a processing lease: the feature is on and claiming is on. */
    private boolean claimingEnabled() {
        return reliability.isEnabled() && consumerClaimEnabled;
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
                Logger.logDebug("[DEDUP] Skipping duplicate requestId=" + requestId);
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
                        " syncIds=", String.valueOf(offlineSyncs.stream().map(OfflineSync::getId).toList())));
            }
            if (!offlineSyncs.isEmpty()) {
                publishIngested(offlineSyncs, (String) request.get(Constants.DEVICE_ID));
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
     * Publishes the rows one create request saved. Runs after {@link #constructOfflineSync} has returned,
     * so with the UHIS-3190 flag on the ingest transaction (rows and txnId ledgers) has committed. One sync
     * request carries one deviceId, so the whole batch belongs to one lane (UHIS-3069).
     *
     * @param offlineSyncs - the persisted rows to publish
     * @param deviceId     - the request's deviceId
     */
    private void publishIngested(List<OfflineSync> offlineSyncs, String deviceId) {
        switch (publishMode()) {
            case ORIGINAL -> processMessageEntries(constructMessageEntries(offlineSyncs),
                    producerService.isMigrationDevice(deviceId));
            // A broker failure does not fail the request: the message is confirmed or stored in the outbox.
            case DIRECT_WITH_OUTBOX_FALLBACK -> offlineSyncDirectPublisher.publish(offlineSyncs, deviceId);
            case OUTBOX_ONLY -> {
                // The outbox rows were written in the ingest transaction; the outbox publisher sends them.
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
        Logger.logError(ErrorConstants.EXECUTION_EXCEPTION_MESSAGE, e);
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
            enrichAssessmentReferredSiteId(assessment);
        }
    }

    private void enrichAssessmentReferredSiteId(Map<String, Object> assessment) {
        if (!(assessment.get(Constants.SUMMARY) instanceof Map<?, ?>)) {
            return;
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> summary = (Map<String, Object>) assessment.get(Constants.SUMMARY);
        String referralFacilityType = (String) summary.get(Constants.REFERRAL_FACILITY_TYPE);
        Object referredSiteIdObj = summary.get(Constants.REFERRED_SITE_ID);
        String referredSiteId = referredSiteIdObj == null ? null : String.valueOf(referredSiteIdObj).trim();
        if (StringUtil.isBlank(referralFacilityType) || StringUtil.isNotBlank(referredSiteId)) {
            return;
        }
        Long tenantId = getTenantIdFromAssessment(assessment);
        if (tenantId != null) {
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
            return orgIdObj instanceof Number number ? number.longValue() : Long.parseLong(String.valueOf(orgIdObj));
        } catch (NumberFormatException _) {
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
        OfflineSyncPublishMode mode = publishMode();
        if (mode != OfflineSyncPublishMode.ORIGINAL) {
            // Outbox-only writes the outbox row with each queued row; direct mode saves the row alone and
            // publishes it after this transaction commits.
            UnaryOperator<List<OfflineSync>> queuedPersister = mode == OfflineSyncPublishMode.OUTBOX_ONLY
                    ? offlineSyncOutboxService::saveAllAndEnqueue
                    : offlineSyncRepository::saveAll;
            return persistIngestAtomically(queuedPersister, offlineSyncs, txnLedgers, requestId, appVersion, deviceId);
        }
        // Feature off: nothing is published until createOfflineSync has persisted every row below, so the
        // separate transactions cannot expose a queued row before its ledgers.
        // Persist processable rows first, then claim nested member txnIds only for households that were
        // actually saved, so a skipped household never leaves an orphan InProgress ledger behind.
        List<OfflineSync> savedOfflineSyncs = saveOfflineSyncsIdempotent(offlineSyncs, true);
        txnLedgers.addAll(constructNestedHouseholdMemberLedgers(savedOfflineSyncs, requestId, appVersion, deviceId));
        if (!txnLedgers.isEmpty()) {
            saveOfflineSyncsIdempotent(txnLedgers);
        }
        return savedOfflineSyncs;
    }

    /**
     * UHIS-3190 ingest, one transaction per create request: the queued rows (household / member map /
     * assessment-follow-up map), their outbox entries and every txnId ledger row commit together. The outbox is
     * published by an AFTER_COMMIT listener and the scheduled publisher only claims committed PENDING rows, so a
     * consumer can never receive a queued row before the ledgers it resolves by txnId are visible. Previously the
     * ledgers committed in a later transaction: a consumer that got there first built its own row for the same
     * txnId, lost the unique index, skipped the item and left the ledger InProgress (UHIS 1.10).
     *
     * <p>A txn_id collision with a concurrent request aborts the PostgreSQL transaction, so the per-row fallback of
     * {@link #saveOfflineSyncsIdempotent} cannot run inside it. The whole unit is rolled back instead (an outbox
     * entry of a rolled-back attempt is never published) and retried; the retry's pre-check sees the txnIds the
     * other request committed and drops them, as the per-row fallback did. Households are still saved before their
     * nested member ledgers are built, so a household dropped that way leaves no orphan member ledger.</p>
     *
     * <p>In {@link OfflineSyncPublishMode#DIRECT_WITH_OUTBOX_FALLBACK} the same unit runs with a plain
     * {@code saveAll} for the queued rows and no outbox entry; {@link #publishIngested} publishes them once this
     * method has returned, which is after the commit and after any collision retry.</p>
     */
    private List<OfflineSync> persistIngestAtomically(UnaryOperator<List<OfflineSync>> queuedPersister,
                                                      List<OfflineSync> offlineSyncs, List<OfflineSync> txnLedgers,
                                                      String requestId, String appVersion, String deviceId) {
        for (int attempt = Constants.ONE; attempt < Constants.INGEST_TRANSACTION_MAX_ATTEMPTS; attempt++) {
            try {
                return ingestOnce(queuedPersister, offlineSyncs, txnLedgers, requestId, appVersion, deviceId);
            } catch (DataIntegrityViolationException _) {
                Logger.logWarn(StringUtil.concatString(Constants.LOG_INGEST_TXN_ID_COLLISION, requestId,
                        " attempt=", String.valueOf(attempt)));
                // The rolled-back attempt assigned identity ids; clear them so the rows are persisted fresh
                // instead of merged (Hibernate 6.6 rejects merging a row that does not exist).
                offlineSyncs.forEach(offlineSync -> offlineSync.setId(null));
                txnLedgers.forEach(offlineSync -> offlineSync.setId(null));
            }
        }
        return ingestOnce(queuedPersister, offlineSyncs, txnLedgers, requestId, appVersion, deviceId);
    }

    private List<OfflineSync> ingestOnce(UnaryOperator<List<OfflineSync>> queuedPersister, List<OfflineSync> offlineSyncs,
                                         List<OfflineSync> txnLedgers, String requestId, String appVersion,
                                         String deviceId) {
        List<OfflineSync> saved = ingestTransactions.execute(status -> {
            // saveAllAndEnqueue joins this transaction, so its pending event fires after the ledgers commit too.
            // In direct mode the persister is a plain saveAll and the caller publishes after the commit.
            List<OfflineSync> queued = insertUnclaimedTxnIds(offlineSyncs, queuedPersister);
            List<OfflineSync> ledgers = new ArrayList<>(txnLedgers);
            ledgers.addAll(constructNestedHouseholdMemberLedgers(queued, requestId, appVersion, deviceId));
            insertUnclaimedTxnIds(ledgers, offlineSyncRepository::saveAll);
            // Raise any constraint violation inside the callback, where it is retried, not at commit.
            offlineSyncRepository.flush();
            return queued;
        });
        return Objects.isNull(saved) ? List.of() : saved;
    }

    /**
     * Inserts the rows whose txnId no row holds yet, deleted or not (the unique index covers both), through
     * {@code persister}. Unlike {@link #saveOfflineSyncsIdempotent} there is no per-row fallback: this runs inside
     * the single ingest transaction, and a collision is retried by {@link #persistIngestAtomically}.
     */
    private List<OfflineSync> insertUnclaimedTxnIds(List<OfflineSync> rows,
                                                    UnaryOperator<List<OfflineSync>> persister) {
        if (rows.isEmpty()) {
            return List.of();
        }
        List<OfflineSync> toInsert = withoutKnownTxnIds(rows, this::findClaimedTxnIds);
        return toInsert.isEmpty() ? List.of() : persister.apply(toInsert);
    }

    private Set<String> findClaimedTxnIds(Set<String> txnIds) {
        if (txnIds.isEmpty()) {
            return Set.of();
        }
        List<String> claimed = offlineSyncRepository.findClaimedTxnIds(new ArrayList<>(txnIds));
        return Objects.isNull(claimed) ? Set.of() : new HashSet<>(claimed);
    }

    /**
     * Builds txnId ledger rows for the members nested inside the given, already persisted, household rows.
     */
    private List<OfflineSync> constructNestedHouseholdMemberLedgers(List<OfflineSync> savedOfflineSyncs,
                                                                    String requestId, String appVersion,
                                                                    String deviceId) {
        List<OfflineSync> ledgers = new ArrayList<>();
        // Relies on saveAll/saveAndFlush returning the persisted instances, whose requestData is still the
        // household payload map (with its nested members); a mapped copy would silently drop the ledgers.
        for (OfflineSync offlineSync : savedOfflineSyncs) {
            if (Constants.HOUSEHOLD.equals(offlineSync.getType()) && Objects.nonNull(offlineSync.getRequestData())) {
                ledgers.addAll(constructTxnLedgerRows(
                        (List<Map<String, Object>>) offlineSync.getRequestData().get(Constants.HOUSEHOLD_MEMBERS),
                        Constants.HOUSEHOLD_MEMBER, requestId, appVersion, deviceId));
            }
        }
        return ledgers;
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
        // txnIds must be unique across the whole payload (single unique index); resolve repeats up front
        // so the batch insert never collides with a row from the same request.
        RequestTxnTracker txnTracker = new RequestTxnTracker(requestId);
        households = dedupeTxnIdsWithinRequest(households, Constants.HOUSEHOLD, txnTracker);
        if (!households.isEmpty()) {
            filterNestedHouseholdMembers(households, existingTxnIds);
            for (Map<String, Object> household : households) {
                List<Map<String, Object>> nestedMembers =
                        (List<Map<String, Object>>) household.get(Constants.HOUSEHOLD_MEMBERS);
                if (Objects.nonNull(nestedMembers)) {
                    household.put(Constants.HOUSEHOLD_MEMBERS,
                            dedupeTxnIdsWithinRequest(nestedMembers, Constants.HOUSEHOLD_MEMBER, txnTracker));
                }
            }
            // Nested member ledgers are built after the household rows are saved (constructOfflineSync).
            offlineSyncs.addAll(constructOfflineHouseholdData(households, requestId, appVersion, deviceId));
        }
        householdMembers = dedupeTxnIdsWithinRequest(householdMembers, Constants.HOUSEHOLD_MEMBER, txnTracker);
        assessments = dedupeTxnIdsWithinRequest(assessments, Constants.ASSESSMENT, txnTracker);
        followUps = dedupeTxnIdsWithinRequest(followUps, Constants.FOLLOW_UP, txnTracker);
        // Rejected repeats are persisted (not queued) alongside the ledgers, as FAILED rows.
        txnLedgers.addAll(constructRejectedTxnRows(txnTracker, appVersion, deviceId));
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
     * Collects non-blank txnIds from typed items in the create payload.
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
                Logger.logDebug(Constants.DEDUP_SKIPPING_DUPLICATE_TXN_ID + txnId);
                continue;
            }
            filtered.add(item);
        }
        return filtered;
    }

    /**
     * Resolves txnIds repeated within a single create request (the DB pre-filter cannot see these).
     * The first item to use a txnId is accepted. A repeat of the exact same record (same type and
     * referenceId) is dropped, since that record is already being ingested. Any other repeat - e.g. a
     * ghost-tap duplicate saved under a new referenceId - is rejected: it is not ingested, and is recorded
     * so it can be persisted as a FAILED row with a duplicate error message.
     *
     * @param items   payload items of one type; returned unchanged when null or empty
     * @param type    offline_sync type the items would be stored as
     * @param tracker txnIds seen so far in this request (shared across types) and the rejected items
     * @return the items to ingest
     */
    private List<Map<String, Object>> dedupeTxnIdsWithinRequest(List<Map<String, Object>> items, String type,
                                                                RequestTxnTracker tracker) {
        if (Objects.isNull(items) || items.isEmpty()) {
            return items;
        }
        List<Map<String, Object>> accepted = new ArrayList<>();
        for (Map<String, Object> item : items) {
            String txnId = extractTxnId(item);
            Object referenceId = item.get(Constants.REFERENCE_ID);
            String recordKey = StringUtil.concatString(type, " referenceId=", Objects.toString(referenceId, ""));
            // null when the item has no txnId or this is the first time the txnId is seen in the request
            String firstRecordKey = Objects.isNull(txnId) ? null : tracker.seenTxnIds.putIfAbsent(txnId, recordKey);
            if (Objects.isNull(firstRecordKey)) {
                accepted.add(item);
            } else if (Objects.nonNull(referenceId) && firstRecordKey.equals(recordKey)) {
                Logger.logWarn(StringUtil.concatString("[DEDUP] Duplicate txnId within request requestId=",
                        tracker.requestId, Constants.LOG_TXN_ID, txnId, " record=", recordKey, " action=dropped-same-record"));
            } else {
                String errorMessage = StringUtil.concatString(Constants.DUPLICATE_TXN_ID_ERROR, txnId,
                        " within request; already used by ", firstRecordKey);
                Logger.logWarn(StringUtil.concatString("[DEDUP] Duplicate txnId within request requestId=",
                        tracker.requestId, Constants.LOG_TXN_ID, txnId, " record=", recordKey, " firstRecord=", firstRecordKey,
                        " action=failed"));
                tracker.rejected.add(new RejectedTxnItem(type, item, errorMessage));
            }
        }
        return accepted;
    }

    /**
     * Builds the non-queued FAILED rows for items rejected by {@link #dedupeTxnIdsWithinRequest}, so the
     * device's status poll gets a terminal state. A rejected household also fails its nested members.
     * The rows carry no txnId: the txnId belongs to the accepted item and is unique across offline_sync.
     */
    private List<OfflineSync> constructRejectedTxnRows(RequestTxnTracker tracker, String appVersion,
                                                       String deviceId) {
        List<OfflineSync> rows = new ArrayList<>();
        for (RejectedTxnItem rejected : tracker.rejected) {
            rows.add(constructFailedRow(rejected.type(), rejected.item(), rejected.errorMessage(),
                    tracker.requestId, appVersion, deviceId));
            List<Map<String, Object>> nestedMembers = Constants.HOUSEHOLD.equals(rejected.type())
                    ? (List<Map<String, Object>>) rejected.item().get(Constants.HOUSEHOLD_MEMBERS) : null;
            if (Objects.nonNull(nestedMembers)) {
                String memberErrorMessage = StringUtil.concatString("Household rejected: ", rejected.errorMessage());
                nestedMembers.forEach(member -> rows.add(constructFailedRow(Constants.HOUSEHOLD_MEMBER, member,
                        memberErrorMessage, tracker.requestId, appVersion, deviceId)));
            }
        }
        return rows;
    }

    private OfflineSync constructFailedRow(String type, Map<String, Object> item, String errorMessage,
                                           String requestId, String appVersion, String deviceId) {
        OfflineSync offlineSync = new OfflineSync();
        offlineSync.setType(type);
        offlineSync.setRequestData(item);
        offlineSync.setRequestId(requestId);
        offlineSync.setAppVersion(appVersion);
        offlineSync.setDeviceId(deviceId);
        Object referenceId = item.get(Constants.REFERENCE_ID);
        if (Objects.nonNull(referenceId)) {
            offlineSync.setReferenceId(String.valueOf(referenceId));
        }
        offlineSync.setStatus(Constants.FAILED);
        offlineSync.setErrorMessage(errorMessage);
        return offlineSync;
    }

    /** txnIds seen within one create request (txnId to "type referenceId=..."), and the items rejected as repeats. */
    private static final class RequestTxnTracker {
        private final String requestId;
        private final Map<String, String> seenTxnIds = new HashMap<>();
        private final List<RejectedTxnItem> rejected = new ArrayList<>();

        private RequestTxnTracker(String requestId) {
            this.requestId = requestId;
        }
    }

    /** A payload item rejected because its txnId was already used by another item in the same request. */
    private record RejectedTxnItem(String type, Map<String, Object> item, String errorMessage) {
    }

    /**
     * Persists offline_sync rows after dropping any remaining known txnIds. On a unique-index race,
     * falls back to per-row save so other new items in the batch are not rolled back.
     * Rows without txnId (legacy) are always inserted; blank txnIds are normalized to null first.
     */
    private List<OfflineSync> saveOfflineSyncsIdempotent(List<OfflineSync> offlineSyncs) {
        return saveOfflineSyncsIdempotent(offlineSyncs, false);
    }

    private List<OfflineSync> saveOfflineSyncsIdempotent(List<OfflineSync> offlineSyncs, boolean publishable) {
        if (offlineSyncs.isEmpty()) {
            return offlineSyncs;
        }
        List<OfflineSync> toInsert = withoutKnownTxnIds(offlineSyncs, this::findExistingTxnIds);
        if (toInsert.isEmpty()) {
            return List.of();
        }
        try {
            return persist(toInsert, publishable);
        } catch (DataIntegrityViolationException _) {
            Logger.logInfo("[DEDUP] Batch insert hit unique txn_id constraint; retrying per row");
            List<OfflineSync> saved = new ArrayList<>();
            for (OfflineSync offlineSync : toInsert) {
                // The rolled-back batch may have assigned identity ids; clear them so the row is persisted
                // fresh instead of merged (Hibernate 6.6 rejects merging a row that does not exist).
                offlineSync.setId(null);
                try {
                    saved.add(persistOne(offlineSync, publishable));
                } catch (DataIntegrityViolationException _) {
                    Logger.logDebug(Constants.DEDUP_SKIPPING_DUPLICATE_TXN_ID + offlineSync.getTxnId());
                }
            }
            return saved;
        }
    }

    /**
     * Normalizes the rows' txnIds and drops each row whose txnId {@code knownTxnIds} reports as already held.
     * Rows without txnId (legacy clients) are always kept.
     */
    private List<OfflineSync> withoutKnownTxnIds(List<OfflineSync> rows, UnaryOperator<Set<String>> knownTxnIds) {
        for (OfflineSync offlineSync : rows) {
            offlineSync.setTxnId(normalizeTxnId(offlineSync.getTxnId()));
        }
        Set<String> incomingTxnIds = rows.stream()
                .map(OfflineSync::getTxnId)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        Set<String> known = knownTxnIds.apply(incomingTxnIds);
        return rows.stream()
                .filter(offlineSync -> {
                    String txnId = offlineSync.getTxnId();
                    if (Objects.nonNull(txnId) && known.contains(txnId)) {
                        Logger.logDebug(Constants.DEDUP_SKIPPING_DUPLICATE_TXN_ID + txnId);
                        return false;
                    }
                    return true;
                })
                .toList();
    }

    private List<OfflineSync> persist(List<OfflineSync> rows, boolean publishable) {
        OfflineSyncOutboxService outboxService = ingestOutbox();
        if (publishable && outboxService != null) {
            return outboxService.saveAllAndEnqueue(rows);
        }
        return offlineSyncRepository.saveAll(rows);
    }

    private OfflineSync persistOne(OfflineSync row, boolean publishable) {
        OfflineSyncOutboxService outboxService = ingestOutbox();
        if (publishable && outboxService != null) {
            return outboxService.saveOneAndEnqueue(row);
        }
        return offlineSyncRepository.saveAndFlush(row);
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
                MdcMessageHeaders.copyTo(headerParams);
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
                Logger.logError(ErrorConstants.INVALID_OFFLINE_SYNC_MESSAGE, e);
                throw new ServicesException(1004);
            }
        });
        return messageEntries;
    }

    /**
     * Process message entries to push the data to queue.
     *
     * @param messageEntries - List of message entries
     * @param migration      - true to publish on the data-migration lane (UHIS-3069)
     */
    private void processMessageEntries(List<Message<String>> messageEntries, boolean migration) {
        if (mqTraceEnabled) {
            Logger.logInfo(StringUtil.concatString("[MQ-TRACE] processMessageEntries totalMessages=",
                    String.valueOf(messageEntries.size()), " mode=",
                    (Constants.TEN < messageEntries.size() ? "batched" : "bulk"),
                    " lane=", migration ? Constants.LANE_MIGRATION : Constants.LANE_FIELD));
        }
        if (Constants.TEN < messageEntries.size()) {
            processBatchRequest(messageEntries, migration);
        } else {
            Logger.logInfo("Sending Bulk message");
            producerService.sendBulkMessage(messageEntries, requestQueueURL, migration);
        }
    }

    /**
     * Process batch request for push the data to queue.
     *
     * @param messageEntries - List of message entries
     * @param migration      - true to publish on the data-migration lane (UHIS-3069)
     */
    private void processBatchRequest(List<Message<String>> messageEntries, boolean migration) {
        int batchSize = Constants.TEN;
        for (int i = Constants.ZERO; i < messageEntries.size(); i += batchSize) {
            int end = Math.min(i + batchSize, messageEntries.size());
            if (mqTraceEnabled) {
                Logger.logInfo(StringUtil.concatString("[MQ-TRACE] processBatchRequest batch=[",
                        String.valueOf(i), ",", String.valueOf(end), ") of ",
                        String.valueOf(messageEntries.size())));
            }
            producerService.sendBulkMessage(messageEntries.subList(i, end), requestQueueURL, migration);
        }
    }

    /**
     * Construct and send the message to retry queue. A consumer retry written to the outbox is not
     * due until {@code app.outbox.initial-backoff-ms} doubled for this attempt.
     *
     * @param data          - Content of the message
     * @param headers       - Queue headers
     * @param retryAttempts - Attempts already used on the business row, after this failure
     * @param offlineSync   - the row being retried; its deviceId decides which queue the retry goes
     *                        back to (UHIS-3069)
     */
    private void constructAndSendRetryQueue(String data, MessageHeaders headers, OfflineSync offlineSync,
                                            int retryAttempts) {
        Logger.logInfo(StringUtil.concatString("Push message to retry queue attempt=",
                String.valueOf(retryAttempts)));
        Map<String, Object> messageAttributes = new HashMap<>();
        Object traceId = headers.get(Constants.FIELD_TRACE_ID);
        messageAttributes.put(Constants.FIELD_TRACE_ID, String.valueOf(traceId));
        messageAttributes.put(Constants.FIELD_MESSAGE_GROUP_ID, Instant.now().toString());
        MdcMessageHeaders.copyTo(messageAttributes);
        ConsumerData consumerData = new ConsumerData();
        consumerData.setPayload(data);
        consumerData.setHeaders(messageAttributes);
        try {
            String messageBody = objectMapper.writeValueAsString(List.of(consumerData));
            OfflineSyncOutboxService outboxService = outbox();
            if (outboxService != null) {
                // The retry is addressed from the row's own deviceId (resolved when the outbox row is
                // written), so it returns to the lane the message came from (UHIS-3069).
                outboxService.enqueueConsumerRetry(Long.valueOf(String.valueOf(traceId)), messageBody,
                        String.valueOf(traceId), null, offlineSync.getDeviceId(), retryAttempts);
                return;
            }
            // Read from the row the consumer already loaded, so a retry goes back to the queue the
            // message came from. This thread runs as JOB_USER and has no request to read (UHIS-3069).
            producerService.sendMessage(messageBody, Instant.now().toString(),
                    messageAttributes, requestQueueURL,
                    producerService.isMigrationDevice(offlineSync.getDeviceId()));
        } catch (JsonProcessingException e) {
            Logger.logError(ErrorConstants.INVALID_OFFLINE_SYNC_MESSAGE, e);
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
     * <p>Also ensures {@link InternalAssertionContextHolder} holds a live assertion for this
     * thread before returning, so {@code FeignConfig}'s {@code internalAssertionHeaderInterceptor}
     * picks it up on this thread's next outbound Feign call instead of falling through to full
     * legacy auth. The assertion is cached in Redis alongside the bearer token (see
     * {@link JobUserAuthCacheDTO}) so every consumer thread/instance - not just this one - can reuse a
     * still-fresh assertion instead of round-tripping to auth-service on every RabbitMQ message.
     *
     * @return - Bearer Token
     */
    public synchronized String getAccessToken() {
        JobUserAuthCacheDTO cache = readJobUserAuthCache();
        if (Objects.isNull(cache) || StringUtils.isBlank(cache.getBearerToken())) {
            cache = mintAndCacheJobUserAuthCache();
        } else if (isAssertionStale(cache)) {
            refreshCachedAssertion(cache);
        }
        if (StringUtils.isNotBlank(cache.getInternalAssertion())) {
            InternalAssertionContextHolder.set(cache.getInternalAssertion());
        }
        return cache.getBearerToken();
    }

    /**
     * Reads the cached {@link JobUserAuthCacheDTO} from Redis. A legacy bare-token entry (left over
     * from before assertion caching was added) is treated as a cache hit with no cached assertion -
     * the bearer token is still good, so no re-login is needed, but {@link #isAssertionStale} will
     * report it stale (no mint timestamp) and trigger an assertion-only mint on this call. A
     * corrupted/unparseable JSON entry is treated the same as a full miss.
     */
    private JobUserAuthCacheDTO readJobUserAuthCache() {
        String cached = redisTemplate.opsForValue().get(username);
        if (StringUtils.isBlank(cached)) {
            return null;
        }
        if (!cached.startsWith("{")) {
            return new JobUserAuthCacheDTO(cached, null, Constants.ZERO);
        }
        try {
            return objectMapper.readValue(cached, JobUserAuthCacheDTO.class);
        } catch (JsonProcessingException e) {
            Logger.logError("Failed to parse cached JOB_USER auth; treating as cache miss", e);
            return null;
        }
    }

    /**
     * Full cache miss: logs in as JOB_USER and caches the fresh token together with the assertion
     * auth-service's login response already minted for it (see {@code AuthenticationSuccess}) -
     * read straight off the login response's {@code X-Internal-Assertion} header, with no second
     * round trip to auth-service to obtain one. Cached together with the same TTL the
     * bearer-token-only cache used before assertion caching was added.
     */
    private JobUserAuthCacheDTO mintAndCacheJobUserAuthCache() {
        HttpHeaders loginResponseHeaders = getJobUserHeaders(username, encryptedPassword);
        String bearerToken = loginResponseHeaders.getFirst(HttpHeaders.AUTHORIZATION);
        String internalAssertion = loginResponseHeaders.getFirst(
                com.mdtlabs.coreplatform.commonservice.common.Constants.HEADER_INTERNAL_ASSERTION);
        JobUserAuthCacheDTO cache = new JobUserAuthCacheDTO(bearerToken, internalAssertion, Instant.now().toEpochMilli());
        writeJobUserAuthCache(cache,
                com.mdtlabs.coreplatform.commonservice.common.Constants.AUTH_TOKEN_EXPIRY_MINUTES - Constants.TEN, TimeUnit.MINUTES);
        return cache;
    }

    /**
     * Assertion-only refresh: the cached bearer token is still good, so this mints a fresh assertion
     * against it (no re-login) and writes the pair back to Redis - preserving whatever TTL the token
     * entry already had left, so refreshing the assertion never resets (or accidentally shortens) how
     * long the token itself is considered cached.
     */
    private void refreshCachedAssertion(JobUserAuthCacheDTO cache) {
        cache.setInternalAssertion(mintInternalAssertionForJobUser(cache.getBearerToken()));
        cache.setAssertionMintedAtEpochMillis(Instant.now().toEpochMilli());
        Long remainingTtlSeconds = redisTemplate.getExpire(username, TimeUnit.SECONDS);
        if (Objects.nonNull(remainingTtlSeconds) && remainingTtlSeconds > Constants.ZERO) {
            writeJobUserAuthCache(cache, remainingTtlSeconds, TimeUnit.SECONDS);
        } else {
            writeJobUserAuthCache(cache,
                    com.mdtlabs.coreplatform.commonservice.common.Constants.AUTH_TOKEN_EXPIRY_MINUTES - Constants.TEN, TimeUnit.MINUTES);
        }
    }

    private void writeJobUserAuthCache(JobUserAuthCacheDTO cache, long ttl, TimeUnit unit) {
        try {
            redisTemplate.opsForValue().set(username, objectMapper.writeValueAsString(cache));
            redisTemplate.expire(username, ttl, unit);
        } catch (JsonProcessingException e) {
            Logger.logError("Failed to cache JOB_USER auth", e);
        }
    }

    /**
     * True when the cached assertion is missing or old enough that {@code InternalAssertionService}
     * on the receiving end may already consider it expired (see {@link #internalAssertionCacheTtlSeconds}).
     */
    private boolean isAssertionStale(JobUserAuthCacheDTO cache) {
        if (StringUtils.isBlank(cache.getInternalAssertion())) {
            return true;
        }
        long ageSeconds = TimeUnit.MILLISECONDS.toSeconds(
                Instant.now().toEpochMilli() - cache.getAssertionMintedAtEpochMillis());
        return ageSeconds >= internalAssertionCacheTtlSeconds;
    }

    /**
     * Mints a fresh internal assertion for an already-cached JOB_USER bearer token (no re-login),
     * used only by {@link #refreshCachedAssertion} - the periodic ~45s reuse-window refresh, where
     * there is no login response to read one off of. Piggybacks on auth-service's
     * {@code /authenticate} full-validate call - the same call that already mints one for every
     * other caller on {@code AuthenticationFilter}'s legacy path - rather than minting locally,
     * since only auth-service holds the signing key. Never blocks on failure: a null assertion
     * just means this message's Feign calls fall back to full legacy auth on the receiving end,
     * exactly as they do today.
     */
    private String mintInternalAssertionForJobUser(String bearerToken) {
        try {
            return authServiceApiInterface.validateToken(bearerToken, Constants.CLIENT, null).getInternalAssertion();
        } catch (Exception e) {
            Logger.logError("Failed to mint internal assertion for JOB_USER", e);
            return null;
        }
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

    private static final String UNKNOWN_REQUEST_DETAIL = "unknown";

    /**
     * Finds the Feign exception (4xx {@link FeignException.FeignClientException} or 5xx
     * {@link FeignException.FeignServerException}) in the cause chain, since the circuit breaker
     * can wrap it in {@code NoFallbackAvailableException} (whose own message is "No fallback
     * available.") with the Spice error body only on the cause.
     */
    private static FeignException findFeignException(Throwable throwable) {
        for (Throwable current = throwable; current != null; current = current.getCause() == current
                ? null : current.getCause()) {
            if (current instanceof FeignException.FeignClientException
                    || current instanceof FeignException.FeignServerException) {
                return (FeignException) current;
            }
        }
        return null;
    }

    /**
     * UHIS-2324: derives a non-blank, diagnosable error message for a request-queue processing
     * failure. {@link FeignException#contentUTF8()} legitimately returns an empty string (not
     * null) for a response with no body (e.g. an auth rejection) - persisting/logging that empty
     * string verbatim previously left zero diagnostic info. This layers fallbacks so the result
     * always carries at least the HTTP status and target URL: raw body (if non-blank) -&gt;
     * {@code e.getMessage()} (Feign's default {@code ErrorDecoder}, the only one in use here,
     * already embeds status/method/url in this even for an empty body) -&gt; a
     * manually-synthesized status/method/url string, guarding {@link FeignException#hasRequest()}
     * to avoid an NPE for an exception built without a request.
     * <p>
     * UHIS-3620: covers 4xx ({@code FeignClientException}) and 5xx ({@code FeignServerException})
     * alike - {@code getMessage()} already embeds the body for both, but truncates it to 400
     * bytes ({@code FeignException}'s own message builder). The 4xx body keeps flowing through
     * as-is (unchanged from prior behavior - {@link FailedSyncClassifier}'s {@code DETERMINISTIC}
     * patterns match on body content, not a status prefix). A non-blank 5xx body, though, is
     * prefixed with the same {@code [status] during [method] to [url]} shape Feign's own message
     * uses (status/method/url read directly off the exception, since there's no public accessor
     * for Feign's internal {@code methodKey}) before the full, untruncated body is appended - this
     * keeps {@code FailedSyncClassifier}'s {@code TRANSIENT} pattern (which matches on
     * {@code [50[234]] during}) working for a 5xx with a non-empty body, instead of losing the
     * prefix entirely the way a bare {@code contentUTF8()} would. The result is capped (see
     * {@link #capErrorMessage}) before being returned, since a non-blank 5xx body is no longer
     * guaranteed to be Feign's own short preview.
     * </p>
     */
    private static String buildErrorMessage(Exception e) {
        return capErrorMessage(resolveErrorMessage(e));
    }

    /**
     * Max length (chars) stored in {@code offline_sync.error_message} and returned by the Failed
     * Sync list API. UHIS-3620 code review: removing Feign's 400-byte truncation for a 5xx body
     * means a routine, recurring condition - a downstream service mid-deploy/Flyway-migration
     * returning the gateway's own HTML "service unavailable" page instead of a small JSON body -
     * would otherwise write a multi-KB page into every affected row, bloating that list response
     * (already a known latency concern, UHIS-3618) and the logs. This cap is about response/log
     * size only - {@link FailedSyncClassifier} has its own, much smaller classification window that
     * actually bounds which part of the message its patterns can match against.
     */
    private static final int MAX_ERROR_MESSAGE_LENGTH = 4000;

    private static String capErrorMessage(String message) {
        if (message.length() <= MAX_ERROR_MESSAGE_LENGTH) {
            return message;
        }
        return StringUtil.concatString(message.substring(0, MAX_ERROR_MESSAGE_LENGTH), "... (truncated, ",
                String.valueOf(message.length()), " chars total)");
    }

    private static String resolveErrorMessage(Exception e) {
        FeignException feignException = findFeignException(e);
        if (Objects.isNull(feignException)) {
            return StringUtils.defaultIfBlank(e.getMessage(), e.toString());
        }
        String method = feignException.hasRequest()
                ? String.valueOf(feignException.request().httpMethod())
                : UNKNOWN_REQUEST_DETAIL;
        String url = feignException.hasRequest()
                ? feignException.request().url()
                : UNKNOWN_REQUEST_DETAIL;
        String body = feignException.contentUTF8();
        if (StringUtils.isNotBlank(body)) {
            if (feignException instanceof FeignException.FeignServerException) {
                return StringUtil.concatString("[", String.valueOf(feignException.status()), "] during [",
                        method, "] to [", url, "]: ", body);
            }
            return body;
        }
        if (StringUtils.isNotBlank(feignException.getMessage())) {
            return feignException.getMessage();
        }
        return StringUtil.concatString("[", String.valueOf(feignException.status()), "] ", method, " ", url,
                " - empty response body");
    }

    /**
     * {@inheritDoc}
     */
    public void processRequestQueue(String data, MessageHeaders headers) {
        Long traceId = traceIdOf(headers);
        OfflineSync offlineSync = offlineSyncRepository.findByIdAndIsDeletedFalse(traceId);
        if (offlineSync == null) {
            // Message consumed but no matching offline_sync row for this traceId (e.g. read-before-commit
            // race across replicas, or a stale/duplicate message). Without this guard the next line NPEs
            // and accept() silently swallows it — the message is acked and lost with no trace.
            Logger.logError(StringUtil.concatString(
                    "[MQ-TRACE] CONSUMER row-not-found syncId=", String.valueOf(traceId),
                    " instance=", instanceId, " -- message dropped, no offline_sync row to process"));
            return;
        }
        if (isChildReplay(headers, offlineSync)) {
            replayChildThroughParent(data, offlineSync);
            return;
        }
        // SUCCESS means the whole workflow finished. FAILED is terminal: validation, a removed type,
        // or the retry budget. A retryable failure stays InProgress, including after a FHIR id is stored.
        // UHIS-3190 only: with the feature off a redelivery is processed as it always was.
        if (reliability.isEnabled() && (Constants.SUCCESS.equals(offlineSync.getStatus())
                || Constants.FAILED.equals(offlineSync.getStatus()))) {
            Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                    "duplicate delivery skipped syncId=", String.valueOf(traceId),
                    Constants.LOG_STATUS, offlineSync.getStatus()));
            return;
        }
        OfflineSyncProcessingClaim.Outcome claim = claimForProcessing(offlineSync);
        if (claimingEnabled() && claim == null) {
            return;
        }
        Logger.logDebug(StringUtil.concatString("Processing request queue - ", String.valueOf(traceId),
                " (", String.valueOf(offlineSync.getRetryAttempts()), ")"));
        long startNanos = System.nanoTime();
        try {
            processRequestData(data, offlineSync);
            if (mqTraceEnabled) {
                Logger.logInfo(StringUtil.concatString("[MQ-TRACE] CONSUMER completed syncId=",
                        String.valueOf(traceId), " type=", String.valueOf(offlineSync.getType()),
                        " finalStatus=", String.valueOf(offlineSync.getStatus()), " instance=", instanceId));
            }
        } catch (BadRequestException e) {
            Logger.logWarn(StringUtil.concatString("Validation error while processing request queue: ", e.getMessage()));
            offlineSync.setErrorMessage(e.getMessage());
            offlineSync.setStatus(Constants.FAILED);
            saveProcessingOutcome(offlineSync);
        } catch (Exception e) {
            if (OfflineSyncProcessingClaim.StaleProcessingClaimException.causedBy(e)) {
                logLeaseConflict(offlineSync);
            } else {
                recordProcessingFailure(data, headers, offlineSync, e);
            }
        } finally {
            String finalStatus = offlineSync.getStatus();
            if (Constants.IN_PROGRESS.equals(offlineSync.getStatus())) {
                releaseProcessingClaim(offlineSync);
            }
            if (claim != null) {
                processingClaim.stopTracking();
            }
            // getAccessToken() may have populated this on the consumer thread for this message's
            // Feign calls; clear it so a pooled thread never carries JOB_USER's assertion into
            // whatever it processes next.
            InternalAssertionContextHolder.clear();
            // Logged last so cleanup above never depends on logging.
            Logger.logInfo(StringUtil.concatString("Processed request queue id=", String.valueOf(traceId),
                    " type=", String.valueOf(offlineSync.getType()), Constants.LOG_STATUS, finalStatus,
                    " retry=", String.valueOf(offlineSync.getRetryAttempts()),
                    " durationMs=", String.valueOf((System.nanoTime() - startNanos) / 1_000_000L)));
        }
    }

    /**
     * @return the acquired lease when claiming is enabled, or null when this delivery must not process the row.
     *         Null also means claiming is disabled and the caller should continue.
     */
    private OfflineSyncProcessingClaim.Outcome claimForProcessing(OfflineSync offlineSync) {
        if (!claimingEnabled()) {
            return null;
        }
        OfflineSyncProcessingClaim.Outcome claim = processingClaim.claim(offlineSync.getId());
        if (claim.acquired()) {
            offlineSync.setProcessingStartedAt(claim.ownedAt());
            processingClaim.track(claim);
            if (claim.previousStartedAt() == null) {
                Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                        "processing claim acquired offlineSyncId=", String.valueOf(offlineSync.getId()),
                        Constants.LOG_TRACE_ID, String.valueOf(offlineSync.getId())));
            } else {
                Logger.logWarn(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                        "stale processing claim taken over offlineSyncId=", String.valueOf(offlineSync.getId()),
                        Constants.LOG_TRACE_ID, String.valueOf(offlineSync.getId()),
                        Constants.LOG_TXN_ID, String.valueOf(offlineSync.getTxnId())));
            }
            return claim;
        }
        OfflineSync fresh = offlineSyncRepository.findByIdAndIsDeletedFalse(offlineSync.getId());
        if (fresh == null || Constants.SUCCESS.equals(fresh.getStatus()) || Constants.FAILED.equals(fresh.getStatus())) {
            Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                    "duplicate delivery already finished syncId=", String.valueOf(offlineSync.getId())));
            return null;
        }
        Logger.logWarn(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                "already processing syncId=", String.valueOf(offlineSync.getId()),
                Constants.LOG_TXN_ID, String.valueOf(fresh.getTxnId())));
        return null;
    }

    private void recordProcessingFailure(String data, MessageHeaders headers, OfflineSync offlineSync, Exception e) {
        String errorMessage = buildErrorMessage(e);
        Logger.logError(StringUtil.concatString("Error while processing request queue - ", errorMessage), e);
        offlineSync.setErrorMessage(errorMessage);
        // The configurable limit is a UHIS-3190 setting; with the feature off the original fixed limit applies.
        int maxRetries = reliability.isEnabled() ? consumerMaxRetries : Constants.DEFAULT_CONSUMER_MAX_RETRIES;
        if (maxRetries <= offlineSync.getRetryAttempts()) {
            offlineSync.setStatus(Constants.FAILED);
            saveProcessingOutcome(offlineSync);
            return;
        }
        int retryAttempts = offlineSync.getRetryAttempts() + Constants.ONE;
        offlineSync.setRetryAttempts(retryAttempts);
        if (!saveProcessingOutcome(offlineSync)) {
            return;
        }
        releaseProcessingClaim(offlineSync);
        constructAndSendRetryQueue(data, headers, offlineSync, retryAttempts);
    }

    private boolean saveProcessingOutcome(OfflineSync offlineSync) {
        try {
            offlineSyncRepository.save(offlineSync);
            return true;
        } catch (RuntimeException exception) {
            if (OfflineSyncProcessingClaim.StaleProcessingClaimException.causedBy(exception)) {
                logLeaseConflict(offlineSync);
                return false;
            }
            throw exception;
        }
    }

    private void releaseProcessingClaim(OfflineSync offlineSync) {
        if (!claimingEnabled() || offlineSync.getId() == null) {
            return;
        }
        int released = processingClaim.release(offlineSync.getId());
        if (released == 1) {
            offlineSync.setProcessingStartedAt(null);
            return;
        }
        logLeaseConflict(offlineSync);
    }

    private static void logLeaseConflict(OfflineSync offlineSync) {
        Logger.logWarn(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                "processing completion rejected, claim no longer owned offlineSyncId=",
                String.valueOf(offlineSync.getId()),
                Constants.LOG_TRACE_ID, String.valueOf(offlineSync.getId()),
                Constants.LOG_TXN_ID, String.valueOf(offlineSync.getTxnId())));
    }

    /**
     * Constructing session api call from feignClient.
     *
     * @param username - Name of the user
     * @param password - password of the user
     * @return - the full login response headers, including {@code Authorization} and the
     * {@code X-Internal-Assertion} auth-service's login response mints alongside it
     */
    public HttpHeaders getJobUserHeaders(String username, String password) {
        MultiValueMap<String, String> formData = new LinkedMultiValueMap<>();
        formData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.USERNAME, username);
        formData.add(com.mdtlabs.coreplatform.commonservice.common.Constants.PASSWORD, password);
        return authServiceApiInterface.login(formData, Constants.CLIENT).getHeaders();
    }

    /**
     * Constructing householdData and householdMembers
     *
     * @param data        - Data for Household and for its members
     * @param offlineSync - Offline sync
     */
    private void processRequestData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        applyRequestData(data, offlineSync);
        offlineSyncRepository.save(offlineSync);
    }

    /**
     * True for a Failed Sync retry of one Assessment / HouseholdMember row, replayed through an envelope addressed
     * to its parent map row (UHIS-3190 only; with the feature off such a replay is processed as it always was).
     */
    private boolean isChildReplay(MessageHeaders headers, OfflineSync parent) {
        return reliability.isEnabled()
                && Boolean.parseBoolean(String.valueOf(headers.get(Constants.FIELD_CHILD_REPLAY)))
                && (Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP.equals(parent.getType())
                    || Constants.HOUSEHOLD_MEMBER_MAP.equals(parent.getType()));
    }

    /**
     * Processes the children in a child-replay envelope without touching the parent row (I-1 / UHIS-3483).
     * <p>
     * The parent is only the envelope's address: it usually finished long ago (Success), which is exactly why the
     * normal path would drop this message as a duplicate delivery and leave the retried child InProgress. Here
     * the envelope runs on a copy of the parent, which is never saved, so the parent keeps its status, request
     * data and retry budget, and its own processing claim is not taken. Each child is still processed only under
     * its own nested claim, and a child that already succeeded is skipped, so a replay cannot create a duplicate.
     * A failure is logged and leaves the child as it stands; the admin can retry it again.
     * </p>
     */
    private void replayChildThroughParent(String data, OfflineSync parent) {
        Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX, Constants.LOG_CHILD_REPLAY,
                String.valueOf(parent.getId()), " parentStatus=", parent.getStatus()));
        OfflineSync envelope = new OfflineSync();
        envelope.setId(parent.getId());
        envelope.setType(parent.getType());
        envelope.setStatus(parent.getStatus());
        envelope.setRequestId(parent.getRequestId());
        envelope.setAppVersion(parent.getAppVersion());
        envelope.setDeviceId(parent.getDeviceId());
        envelope.setCreatedBy(parent.getCreatedBy());
        try {
            applyRequestData(data, envelope);
        } catch (Exception e) {
            Logger.logError(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX, Constants.LOG_CHILD_REPLAY_FAILED,
                    String.valueOf(parent.getId()), " - ", buildErrorMessage(e)), e);
        } finally {
            if (claimingEnabled()) {
                processingClaim.stopTracking();
            }
            InternalAssertionContextHolder.clear();
        }
    }

    private void applyRequestData(String data, OfflineSync offlineSync) throws JsonProcessingException {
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
            case Constants.FOLLOW_UPS:
                processFollowUpData(data, offlineSync);
                break;
            case Constants.HOUSEHOLD_MEMBER_LINK, Constants.RX_BUDDY:
                failDeprecatedType(offlineSync);
                break;
            default:
                break;
        }
    }

    /**
     * Fails out an offline_sync row whose type is no longer processed (removed in UHIS-2079),
     * so a row already queued before that deploy lands on FAILED instead of being silently
     * re-saved unchanged and left stuck at InProgress forever.
     *
     * @param offlineSync - offline sync row to fail out
     */
    private void failDeprecatedType(OfflineSync offlineSync) {
        offlineSync.setStatus(Constants.FAILED);
        offlineSync.setErrorMessage("Type " + offlineSync.getType()
                + " is no longer processed (removed in UHIS-2079)");
    }

    /**
     * Process household and household member data.
     *
     * @param data        - household and household member data
     * @param offlineSync - offline sync
     */
    private void processHouseholdData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logDebug("Push household to fhir server");
        HouseholdDTO household = objectMapper.readValue(data, HouseholdDTO.class);
        // Captures/restores rather than unconditionally clearing, since this method calls back
        // into other processXxx methods (updateHouseholdMemberData -> processMultipleAssessments
        // -> ...) that set/restore this same ThreadLocal for their own nested record - clearing it
        // here instead of restoring would wipe out whatever context an *outer* caller (if any) had
        // set for the remainder of its own processing after this call returns.
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(household.getProvenance()) ? household.getProvenance().getSpiceUserId() : null);
        try {
            if (Objects.nonNull(household.getHouseholdMembers())) {
                household.getHouseholdMembers().forEach(this::validateDateOfBirthRequired);
            }
            applyStoredHouseholdIdentity(household, offlineSync);
            String bearerToken = getAccessToken();
            HouseholdDTO householdResponse = requireResponseBody(Objects.isNull(household.getId()) ?
                    spiceServiceApiInterface.createHouseHold(bearerToken, Constants.CLIENT, household).getBody() :
                    spiceServiceApiInterface.updateHouseHold(bearerToken, Constants.CLIENT, household).getBody());
            offlineSync.setFhirId(householdResponse.getId());
            if (!saveProcessingOutcome(offlineSync)) {
                throw new OfflineSyncProcessingClaim.StaleProcessingClaimException(offlineSync.getId());
            }
            if (Objects.nonNull(household.getHouseholdMembers())) {
                rememberMemberFhirIds(household.getHouseholdMembers(), householdResponse, offlineSync);
                updateHouseholdMemberData(household.getHouseholdMembers(), householdResponse, offlineSync);
                updateMemberLink(householdResponse.getHouseholdMembers(), bearerToken);
            }
            household.setHouseholdMembers(null);
            offlineSync.setRequestData(objectMapper.convertValue(household, new TypeReference<>() {
            }));
            offlineSync.setStatus(Constants.SUCCESS);
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    /**
     * Copies a FHIR id already stored for this household, and for any member ledger, onto the request
     * so a retry updates those resources.
     */
    private void applyStoredHouseholdIdentity(HouseholdDTO household, OfflineSync offlineSync) {
        if (Objects.isNull(household.getId()) && Objects.nonNull(offlineSync.getFhirId())) {
            household.setId(offlineSync.getFhirId());
            Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                    "resuming household offlineSyncId=", String.valueOf(offlineSync.getId()),
                    Constants.LOG_TRACE_ID, String.valueOf(offlineSync.getId()),
                    " fhirId=", offlineSync.getFhirId()));
        }
        if (Objects.isNull(household.getHouseholdMembers())) {
            return;
        }
        for (HouseholdMemberDTO member : household.getHouseholdMembers()) {
            if (Objects.nonNull(member.getId())) {
                continue;
            }
            OfflineSync existing = findMemberLedger(member, offlineSync);
            if (Objects.nonNull(existing) && Objects.nonNull(existing.getFhirId())) {
                member.setId(existing.getFhirId());
            }
        }
    }

    private static Long traceIdOf(MessageHeaders headers) {
        return Long.valueOf(String.valueOf(Objects.requireNonNull(headers.get(Constants.FIELD_TRACE_ID),
                Constants.MISSING_TRACE_ID)));
    }

    /**
     * A downstream call that succeeds with an empty body cannot be processed further; fail the row
     * so it follows the normal retry path instead of dereferencing null.
     */
    private static <T> T requireResponseBody(T body) {
        return Objects.requireNonNull(body, Constants.EMPTY_RESPONSE_BODY);
    }

    /**
     * Stores each member FHIR id while the household row is still InProgress, so a crash before
     * member updates can resume those members instead of creating them again.
     */
    private void rememberMemberFhirIds(List<HouseholdMemberDTO> requestMembers, HouseholdDTO householdResponse,
                                       OfflineSync householdOfflineSync) {
        if (Objects.isNull(householdResponse.getHouseholdMembers())) {
            return;
        }
        for (HouseholdMemberDTO member : requestMembers) {
            HouseholdMemberDTO created = householdResponse.getHouseholdMembers().stream()
                    .filter(responseMember -> Objects.equals(member.getReferenceId(), responseMember.getReferenceId()))
                    .findFirst()
                    .orElse(null);
            if (Objects.nonNull(created) && Objects.nonNull(created.getId())) {
                rememberMemberFhirId(member, created, householdOfflineSync);
            }
        }
    }

    private void rememberMemberFhirId(HouseholdMemberDTO member, HouseholdMemberDTO created,
                                      OfflineSync householdOfflineSync) {
        if (Objects.isNull(member.getId())) {
            member.setId(created.getId());
        }
        OfflineSync ledger = resolveHouseholdMemberOfflineSync(member, householdOfflineSync);
        if (Objects.isNull(ledger)) {
            return;
        }
        if (Objects.isNull(ledger.getFhirId())) {
            ledger.setFhirId(created.getId());
        }
        if (Objects.isNull(ledger.getStatus())) {
            ledger.setStatus(Constants.IN_PROGRESS);
        }
        offlineSyncRepository.save(ledger);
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
                Logger.logDebug("[DEDUP] Skipping already-successful member txnId=" + householdMember.getTxnId());
                return;
            }
            HouseholdMemberDTO householdMemberResponse = householdResponse.getHouseholdMembers().stream()
                    .filter(member -> member.getReferenceId().equals(householdMember.getReferenceId())).toList().get(Constants.ZERO);
            offlineSync.setFhirId(householdMemberResponse.getId());
            Map<String, String> neonateReference = new HashMap<>();
            processMemberChildren(householdMember, householdMemberResponse, householdOfflineSync, neonateReference);
            processMemberAssessments(householdMember, householdMemberResponse, householdOfflineSync, offlineSync,
                    neonateReference);
            if (Boolean.FALSE.equals(householdMember.getIsActive())) {
                markMemberDeceased(householdMember, bearerToken);
            }
            offlineSync.setStatus(Constants.SUCCESS);
            offlineSyncRepository.save(offlineSync);
        });
    }

    private void processMemberChildren(HouseholdMemberDTO householdMember, HouseholdMemberDTO householdMemberResponse,
                                       OfflineSync householdOfflineSync, Map<String, String> neonateReference) {
        if (Objects.isNull(householdMember.getChildren()) || householdMember.getChildren().isEmpty()) {
            return;
        }
        householdMember.getChildren().forEach(child -> {
            child.setMotherPatientId(householdMemberResponse.getPatientId());
            child.setHouseholdId(householdMemberResponse.getHouseholdId());
            child.setPatientId(processChild(child, householdOfflineSync, neonateReference).getPatientId());
        });
    }

    private void processMemberAssessments(HouseholdMemberDTO householdMember,
                                          HouseholdMemberDTO householdMemberResponse,
                                          OfflineSync householdOfflineSync, OfflineSync offlineSync,
                                          Map<String, String> neonateReference) {
        if (Objects.isNull(householdMember.getAssessments()) || householdMember.getAssessments().isEmpty()) {
            return;
        }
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

    private void markMemberDeceased(HouseholdMemberDTO householdMember, String bearerToken) {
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

    /**
     * Prefer an existing txnId ledger row for nested household members; skip if already successful.
     */
    private OfflineSync resolveHouseholdMemberOfflineSync(HouseholdMemberDTO householdMember,
                                                          OfflineSync householdOfflineSync) {
        OfflineSync existing = findMemberLedger(householdMember, householdOfflineSync);
        if (Objects.nonNull(existing)) {
            if (Constants.SUCCESS.equals(existing.getStatus())) {
                return null;
            }
            mapHouseholdMemberDataToOfflineSync(householdMember, householdOfflineSync, existing);
            return existing;
        }
        OfflineSync offlineSync = new OfflineSync();
        mapHouseholdMemberDataToOfflineSync(householdMember, householdOfflineSync, offlineSync);
        return offlineSync;
    }

    /**
     * A member ledger is matched by txnId when the client sent one, and otherwise by the household
     * request id plus the member reference id. Members from older clients have no txnId.
     */
    private OfflineSync findMemberLedger(HouseholdMemberDTO householdMember, OfflineSync householdOfflineSync) {
        String txnId = normalizeTxnId(householdMember.getTxnId());
        if (Objects.nonNull(txnId)) {
            return offlineSyncRepository.findByTxnIdAndIsDeletedFalse(txnId);
        }
        if (Objects.nonNull(householdMember.getReferenceId()) && Objects.nonNull(householdOfflineSync.getRequestId())) {
            return offlineSyncRepository.findByRequestIdAndReferenceIdAndType(householdOfflineSync.getRequestId(),
                    householdMember.getReferenceId(), Constants.HOUSEHOLD_MEMBER);
        }
        return null;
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
        // A row already claimed by a manual retry carries the retrying user's id in updatedBy. Leave it,
        // so a household replay does not replace that id with the original syncing user.
        if (offlineSync.getManualRetryCount() == 0) {
            offlineSync.setUpdatedBy(householdOfflineSync.getCreatedBy());
        }
    }

    /**
     * <p>
     * process the pnc-child details from household member.
     * </p>
     * Date of birth is not re-validated here: every caller (processHouseholdData, processMemberData)
     * already runs validateDateOfBirthRequired over the parent member, which recurses into children
     * before this method is ever reached.
     *
     * @param householdMember      - HouseholdMemberDTO
     * @param householdOfflineSync - OfflineSync
     * @return HouseholdMemberDTO
     */
    private HouseholdMemberDTO processChild(HouseholdMemberDTO householdMember, OfflineSync householdOfflineSync, Map<String, String> neonateReference) {
        OfflineSync offlineSync = resolveChildLedger(householdMember, householdOfflineSync);
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(householdMember.getProvenance()) ? householdMember.getProvenance().getSpiceUserId() : null);
        try {
            if (Constants.SUCCESS.equals(offlineSync.getStatus()) && Objects.nonNull(offlineSync.getFhirId())) {
                return childAlreadyCreated(offlineSync, householdMember);
            }
            String bearerToken = getAccessToken();
            HouseholdMemberDTO householdMemberResponse;
            if (Objects.nonNull(offlineSync.getFhirId())) {
                householdMemberResponse = childAlreadyCreated(offlineSync, householdMember);
            } else {
                householdMemberResponse = requireResponseBody(
                        spiceServiceApiInterface.createHouseHoldMember(bearerToken, Constants.CLIENT, householdMember).getBody());
                householdMember.setId(householdMemberResponse.getId());
                householdMember.setPatientId(householdMemberResponse.getPatientId());
                offlineSync.setFhirId(householdMemberResponse.getId());
                offlineSync.setStatus(Constants.IN_PROGRESS);
                offlineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
                }));
                offlineSyncRepository.save(offlineSync);
            }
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
            }
            if (Boolean.FALSE.equals(householdMember.getIsActive())) {
                spiceServiceApiInterface.updatePatientDeceased(bearerToken, Constants.CLIENT, householdMember);
            }
            offlineSync.setRequestData(objectMapper.convertValue(householdMember, new TypeReference<>() {
            }));
            offlineSync.setStatus(Constants.SUCCESS);
            offlineSyncRepository.save(offlineSync);
            return householdMemberResponse;
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    private OfflineSync resolveChildLedger(HouseholdMemberDTO householdMember, OfflineSync householdOfflineSync) {
        OfflineSync existing = findMemberLedger(householdMember, householdOfflineSync);
        if (Objects.nonNull(existing)) {
            if (!Constants.SUCCESS.equals(existing.getStatus()) && Objects.isNull(existing.getFhirId())) {
                mapHouseholdMemberDataToOfflineSync(householdMember, householdOfflineSync, existing);
            }
            return existing;
        }
        OfflineSync created = new OfflineSync();
        mapHouseholdMemberDataToOfflineSync(householdMember, householdOfflineSync, created);
        return created;
    }

    private HouseholdMemberDTO childAlreadyCreated(OfflineSync offlineSync, HouseholdMemberDTO householdMember) {
        HouseholdMemberDTO stored = null;
        if (Objects.nonNull(offlineSync.getRequestData())) {
            stored = objectMapper.convertValue(offlineSync.getRequestData(), HouseholdMemberDTO.class);
        }
        if (Objects.isNull(stored)) {
            stored = new HouseholdMemberDTO();
        }
        if (Objects.isNull(stored.getId())) {
            stored.setId(offlineSync.getFhirId());
        }
        if (Objects.isNull(stored.getPatientId())) {
            stored.setPatientId(householdMember.getPatientId());
        }
        return stored;
    }

    /**
     * Process household member data.
     *
     * @param data        - household member data
     * @param offlineSync - offline sync
     */
    private void processHouseholdMemberData(String data, OfflineSync offlineSync) throws JsonProcessingException {
        Logger.logDebug("Push household member to fhir server");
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
        Logger.logDebug("Push member assessment followup to fhir server");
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
        offlineSyncs.forEach(offlineSync -> processNestedRow(offlineSync, Constants.HOUSEHOLD_MEMBER,
                "Error while processing member request"));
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
        offlineSyncs.forEach(offlineSync -> processNestedRow(offlineSync, Constants.ASSESSMENT,
                "Error while processing assessment request"));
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
        offlineSyncs.forEach(offlineSync -> processNestedRow(offlineSync, Constants.FOLLOW_UP,
                "Error while processing followup request"));
    }

    /**
     * Processes one child row (member / assessment / follow-up) that the consumer resolved from its queued row:
     * a reused ledger, a row it just created, or a ledger it adopted after losing the insert (UHIS-3483).
     * With UHIS-3190 claiming on, the row is first claimed with one atomic statement, so two consumers holding
     * the same child (for example two maps carrying the same txnId) never both send it to spice-service. The
     * consumer that does not get the claim skips the child: the holder finishes it, and if the holder dies its
     * own queued row stays InProgress and is republished by the sweeper after the lease has expired.
     */
    private void processNestedRow(OfflineSync offlineSync, String type, String errorMessage) {
        if (!claimNestedRow(offlineSync)) {
            return;
        }
        try {
            processMemberAssessmentFollowup(objectMapper.writeValueAsString(offlineSync.getRequestData()), type,
                    offlineSync);
            offlineSyncRepository.save(offlineSync);
        } catch (JsonProcessingException e) {
            Logger.logError(errorMessage, e);
        } finally {
            endNestedRowClaim(offlineSync);
        }
    }

    /**
     * @return true when the row may be processed: claiming is off (original behaviour), or the claim was taken
     */
    private boolean claimNestedRow(OfflineSync offlineSync) {
        if (!claimingEnabled() || Objects.isNull(offlineSync.getId())) {
            return true;
        }
        OfflineSyncProcessingClaim.Outcome claim = processingClaim.claimNested(offlineSync.getId());
        if (!claim.acquired()) {
            Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX, Constants.LOG_NESTED_CLAIM_SKIPPED,
                    String.valueOf(offlineSync.getId()), Constants.LOG_TXN_ID, String.valueOf(offlineSync.getTxnId())));
            return false;
        }
        // The claim may have moved a Failed child back to InProgress; keep the entity in step with the row.
        offlineSync.setStatus(Constants.IN_PROGRESS);
        offlineSync.setProcessingStartedAt(claim.ownedAt());
        Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX, Constants.LOG_NESTED_CLAIM_ACQUIRED,
                String.valueOf(offlineSync.getId()), Constants.LOG_TXN_ID, String.valueOf(offlineSync.getTxnId()),
                Constants.LOG_NESTED_CLAIM_PREVIOUS, String.valueOf(claim.previousStartedAt())));
        return true;
    }

    private void endNestedRowClaim(OfflineSync offlineSync) {
        if (!claimingEnabled() || Objects.isNull(offlineSync.getId())) {
            return;
        }
        processingClaim.endNested(offlineSync.getId(), Constants.IN_PROGRESS.equals(offlineSync.getStatus()));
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
                Logger.logDebug("[DEDUP] Skipping already-successful txnId=" + txnId);
            } else {
                List<OfflineSync> refreshed = constructor.construct(
                        List.of(item), requestId, appVersion, deviceId, userId);
                if (!refreshed.isEmpty()) {
                    refreshLedgerRow(existing, refreshed.get(Constants.ZERO), appVersion, deviceId);
                }
                toProcess.add(existing);
            }
        }
        if (!toCreate.isEmpty()) {
            List<OfflineSync> constructed = constructor.construct(toCreate, requestId, appVersion, deviceId, userId);
            List<OfflineSync> saved = saveOfflineSyncsIdempotent(constructed);
            toProcess.addAll(saved);
            toProcess.addAll(adoptConflictingLedgerRows(constructed, saved, appVersion, deviceId));
        }
        return toProcess;
    }

    /**
     * Copies the freshly built request data onto an existing txnId ledger row so the consumer processes it.
     */
    private void refreshLedgerRow(OfflineSync existing, OfflineSync built, String appVersion, String deviceId) {
        existing.setRequestData(built.getRequestData());
        existing.setReferenceId(built.getReferenceId());
        existing.setRequestTime(built.getRequestTime());
        existing.setAppVersion(appVersion);
        existing.setDeviceId(deviceId);
    }

    /**
     * UHIS-3483: when the consumer looks a ledger row up before the ingest transaction that creates it has
     * committed, it finds nothing and builds a new row; the insert then loses the race on the unique txn_id
     * index and {@link #saveOfflineSyncsIdempotent(List)} drops the item as a duplicate. That row is the
     * ledger the client's item was recorded under, and nothing else will ever process it, so it stays
     * InProgress forever and the data never reaches FHIR. Re-read each dropped txnId and, when the row
     * exists and has not succeeded, hand it back for processing exactly as the first lookup would have.
     *
     * @param constructed rows built for the items that were not found on the first lookup
     * @param saved       rows that were actually inserted
     * @return existing, not yet successful ledger rows to process (never contains a row twice)
     */
    private List<OfflineSync> adoptConflictingLedgerRows(List<OfflineSync> constructed, List<OfflineSync> saved,
                                                         String appVersion, String deviceId) {
        Set<String> handledTxnIds = saved.stream()
                .map(OfflineSync::getTxnId)
                .filter(Objects::nonNull)
                .collect(Collectors.toCollection(HashSet::new));
        List<OfflineSync> adopted = new ArrayList<>();
        for (OfflineSync built : constructed) {
            String txnId = normalizeTxnId(built.getTxnId());
            if (Objects.isNull(txnId) || !handledTxnIds.add(txnId)) {
                continue;
            }
            OfflineSync existing = offlineSyncRepository.findByTxnIdAndIsDeletedFalse(txnId);
            if (Objects.isNull(existing)) {
                Logger.logWarn("[DEDUP] txnId=" + txnId + " was dropped on insert but no ledger row was found");
            } else if (Constants.SUCCESS.equals(existing.getStatus())) {
                Logger.logDebug("[DEDUP] Skipping already-successful txnId=" + txnId);
            } else {
                Logger.logInfo("[DEDUP] Adopting ledger row id=" + existing.getId() + Constants.LOG_STATUS
                        + existing.getStatus() + " for txnId=" + txnId);
                refreshLedgerRow(existing, built, appVersion, deviceId);
                adopted.add(existing);
            }
        }
        return adopted;
    }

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

    /**
     * Process member, assessment, followup.
     *
     * @param data        - household member / assessment / followup data
     * @param type        - type of the data
     * @param offlineSync - offline sync
     */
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
        } catch (BadRequestException e) {
            Logger.logWarn(StringUtil.concatString("Validation error while processing request ", type, ": ", e.getMessage()));
            offlineSync.setErrorMessage(e.getMessage());
            offlineSync.setStatus(Constants.FAILED);
            offlineSyncRepository.save(offlineSync);
        } catch (Exception e) {
            String errorMessage = buildErrorMessage(e);
            Logger.logError(StringUtil.concatString("Error while processing request ", type, " - ", errorMessage), e);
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
                } catch (InterruptedException _) {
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
        Logger.logDebug(StringUtil.concatString("Processing Member - ", String.valueOf(offlineSync.getId()),
                " (", String.valueOf(offlineSync.getRetryAttempts()), ")"));
        HouseholdMemberDTO householdMember = objectMapper.readValue(data, HouseholdMemberDTO.class);
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(householdMember.getProvenance()) ? householdMember.getProvenance().getSpiceUserId() : null);
        try {
            validateDateOfBirthRequired(householdMember);
            String bearerToken = getAccessToken();
            HouseholdMemberDTO householdMemberResponse = requireResponseBody(Objects.isNull(householdMember.getId()) ?
                    spiceServiceApiInterface.createHouseHoldMember(bearerToken, Constants.CLIENT, householdMember).getBody() :
                    spiceServiceApiInterface.updateHouseHoldMember(bearerToken, Constants.CLIENT, householdMember).getBody());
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
        Logger.logDebug(StringUtil.concatString("Processing Assessment - ", String.valueOf(offlineSync.getId()),
                " (", String.valueOf(offlineSync.getRetryAttempts()), ")"));
        AssessmentDTO assessment = objectMapper.readValue(data, AssessmentDTO.class);
        alignAssessmentProvenanceWithVisitDate(assessment);
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(Objects.nonNull(assessment.getEncounter()) && Objects.nonNull(assessment.getEncounter().getProvenance())
                ? assessment.getEncounter().getProvenance().getSpiceUserId() : null);
        try {
            String bearerToken = getAccessToken();
            AssessmentDTO assessmentResponse = requireResponseBody(
                    spiceServiceApiInterface.createAssessment(bearerToken, Constants.CLIENT, assessment).getBody());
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
        Logger.logDebug(StringUtil.concatString("Processing followup - ", String.valueOf(offlineSync.getId()),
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
            // Response envelope, not sync work: always the field lane (UHIS-3069).
            producerService.sendMessage(messageBody, Instant.now().toString(),
                    messageAttributes, responseQueueURL, false);
        } catch (JsonProcessingException e) {
            Logger.logError("Failed to push message to response queue", e);
            throw new ServicesException(1004);
        }
    }

    /**
     * {@inheritDoc}
     */
    public void processResponseQueue(String data, MessageHeaders headers) {
        Long traceId = traceIdOf(headers);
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
            Logger.logError("Failed to process response queue entry", e);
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
            Logger.logError(ErrorConstants.EXECUTION_EXCEPTION_MESSAGE, e);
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
    public SyncResponsePayload getMemberAssessmentHistory(RequestDTO request) {
        enrichMemberAssessmentHistoryRequestFromUserContext(request);
        boolean preGenEligible = isAssessmentHistoryPreGenEligible(request);
        OfflineSyncLog offlineSyncLog = logOfflineSync(request, Constants.FETCH_MEMBER_ASSESSMENT_HISTORY_METHOD);
        offlineSyncLog.setLastSyncTime(request.getLastSyncTime());
        if (preGenEligible) {
            Optional<SyncResponsePayload> preGenerated =
                    servePreGeneratedSlice(PreSyncCollection.MEMBER_ASSESSMENT_HISTORY, request, offlineSyncLog);
            if (preGenerated.isPresent()) {
                return preGenerated.get();
            }
        }
        String authToken = resolveDownstreamAuthToken();
        String client = CommonUtil.getClient();
        request.setCurrentSyncTime(new Date());
        try {
            List<AssessmentHistoryItemDTO> items =
                    spiceServiceApiInterface.getMemberAssessmentHistory(authToken, client, request);
            offlineSyncLog.setStatus(Constants.SUCCESS);
            offlineSyncLog.setResponseData(buildAssessmentHistorySummary(items, request.getCurrentSyncTime()));
            offlineSyncLogRepository.save(offlineSyncLog);
            if (preGenEligible) {
                persistPreGeneratedSliceAsync(PreSyncCollection.MEMBER_ASSESSMENT_HISTORY, request, items,
                        request.getCurrentSyncTime());
            }
            return SyncResponsePayload.ofData(items);
        } catch (Exception e) {
            offlineSyncLog.setStatus(Constants.FAILED);
            offlineSyncLog.setErrorMessage(e.getMessage());
            offlineSyncLogRepository.save(offlineSyncLog);
            Logger.logError(ErrorConstants.EXECUTION_EXCEPTION_MESSAGE, e);
            throw new ServicesException(1006, e.getMessage());
        }
    }

    /**
     * A village-scoped first sync is the only member-assessment-history call that can be served
     * from (and is worth storing as) a pre-generated slice: the upstream returns the full history
     * for the scope, so a member-scoped call ({@code memberId} set) wants a different, far smaller
     * result, and an incremental call ({@code lastSyncTime} set) is not a first sync.
     */
    private boolean isAssessmentHistoryPreGenEligible(RequestDTO request) {
        return Objects.isNull(request.getLastSyncTime())
                && (Objects.isNull(request.getMemberId()) || request.getMemberId().isBlank())
                && Objects.nonNull(request.getVillageIds()) && !request.getVillageIds().isEmpty();
    }

    /**
     * Compact offline_sync_log summary for a member-assessment-history response: the item count and
     * the cursor sent, enough to triage "did the client receive data?" without persisting the list.
     */
    private Map<String, Object> buildAssessmentHistorySummary(List<AssessmentHistoryItemDTO> items,
                                                              Date lastSyncTime) {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("assessmentHistory", items == null ? 0 : items.size());
        summary.put("lastSyncTime", lastSyncTime);
        return summary;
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
        long requestStart = System.currentTimeMillis();
        OfflineSyncResponseDTO offlineSyncResponse = new OfflineSyncResponseDTO();
        OfflineSyncLog offlineSyncLog = logOfflineSync(request, Constants.FETCH_METHOD);
        offlineSyncLog.setLastSyncTime(request.getLastSyncTime());
        String logTag = StringUtil.concatString("[FETCH-SYNC] id=", String.valueOf(offlineSyncLog.getId()),
                " userId=", String.valueOf(request.getUserId()), " villages=", String.valueOf(request.getVillageIds().size()));
        Logger.logInfo(StringUtil.concatString(logTag, " started, offline_sync_log written in ",
                String.valueOf(System.currentTimeMillis() - requestStart), "ms"));
        String client = CommonUtil.getClient();
        request.setCurrentSyncTime(new Date());
        String authToken = resolveFetchSyncedDataAuthToken(request);
        try {
            long fanOutStart = System.currentTimeMillis();
            if (isNonCommunityAppSync(request)) {
                populateNonCommunitySyncData(request, authToken, client, logTag, offlineSyncResponse);
            } else {
                populateCommunitySyncData(request, authToken, client, logTag, offlineSyncResponse);
            }
            Logger.logInfo(StringUtil.concatString(logTag, " downstream fan-out completed in ",
                    String.valueOf(System.currentTimeMillis() - fanOutStart), "ms"));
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
            handleFetchSyncedDataFailure(offlineSyncLog, logTag, requestStart, e);
        } finally {
            offlineSyncLogRepository.save(offlineSyncLog);
        }
        return offlineSyncResponse;
    }

    /**
     * Resolves the caller's access token for {@link #fetchSyncedData}, and, when the request is
     * running under a real (non-job) user session, fills in that user's role name and, if absent,
     * user id from the session context.
     */
    private String resolveFetchSyncedDataAuthToken(RequestDTO request) {
        Optional<UserContextDTO> ctxOpt = activeNonJobUserContext();
        String authToken = ctxOpt.isPresent() ? CommonUtil.getAuthToken() : getAccessToken();
        ctxOpt.ifPresent(ctx -> {
            request.setRoleName(ctx.getRoles().get(0).getName());
            if (Objects.isNull(request.getUserId())) {
                request.setUserId(ctx.getId());
            }
        });
        return authToken;
    }

    private static boolean isNonCommunityAppSync(RequestDTO request) {
        return Constants.NON_COMMUNITY.equalsIgnoreCase(request.getAppType())
                && Objects.nonNull(request.getVillageIds()) && !request.getVillageIds().isEmpty();
    }

    /**
     * Fans out and joins the NON_COMMUNITY app type's downstream calls for {@link #fetchSyncedData},
     * populating {@code offlineSyncResponse} with the results.
     */
    private void populateNonCommunitySyncData(RequestDTO request, String authToken, String client,
                                              String logTag, OfflineSyncResponseDTO offlineSyncResponse) {
        PatientRequestDTO patientRequestDTO = new PatientRequestDTO();
        patientRequestDTO.setAppType(Constants.NON_COMMUNITY);
        patientRequestDTO.setVillageIds(request.getVillageIds().stream().map(Long::parseLong).toList());
        patientRequestDTO.setCurrentSyncTime(request.getCurrentSyncTime());
        patientRequestDTO.setLastSyncTime(request.getLastSyncTime());
        CompletableFuture<List<PatientDetailsDTO>> patients = CompletableFuture.supplyAsync(
                withInternalAssertion(() -> spiceServiceApiInterface.listPatientDetails(authToken, client, request)), offlineSyncFetchExecutor);
        CompletableFuture<List<FollowUpDTO>> screeningFollowUps = CompletableFuture.supplyAsync(
                withInternalAssertion(() -> spiceServiceApiInterface.getScreeningFollowUps(authToken, client, patientRequestDTO)),
                offlineSyncFetchExecutor);
        CompletableFuture<List<FollowUpDTO>> assessmentFollowUps = CompletableFuture.supplyAsync(
                withInternalAssertion(() -> spiceServiceApiInterface.getAssessmentFollowUps(authToken, client, patientRequestDTO)),
                offlineSyncFetchExecutor);
        CompletableFuture<List<FollowUpDTO>> lostToFollowUps = CompletableFuture.supplyAsync(
                withInternalAssertion(() -> spiceServiceApiInterface.getLostToFollowUps(authToken, client, patientRequestDTO)),
                offlineSyncFetchExecutor);
        CompletableFuture<List<FollowUpDTO>> medicalReviewFollowUps = CompletableFuture.supplyAsync(
                withInternalAssertion(() -> spiceServiceApiInterface.getMedicalReviewFollowUps(authToken, client, patientRequestDTO)),
                offlineSyncFetchExecutor);
        CompletableFuture<FollowUpCriteria> followUpCriteria = CompletableFuture.supplyAsync(
                withInternalAssertion(() -> getFollowUpCriteriaCached(authToken, client, request)), offlineSyncFetchExecutor);
        CompletableFuture<Void> allOf = CompletableFuture.allOf(patients, screeningFollowUps, assessmentFollowUps,
                lostToFollowUps, medicalReviewFollowUps, followUpCriteria);
        Map<String, CompletableFuture<?>> fanOut = new LinkedHashMap<>();
        fanOut.put("patients", patients);
        fanOut.put("screeningFollowUps", screeningFollowUps);
        fanOut.put("assessmentFollowUps", assessmentFollowUps);
        fanOut.put("lostToFollowUps", lostToFollowUps);
        fanOut.put("medicalReviewFollowUps", medicalReviewFollowUps);
        fanOut.put("followUpCriteria", followUpCriteria);
        awaitFanOut(allOf, logTag, fanOut);
        List<FollowUpDTO> followUps = new ArrayList<>();
        followUps.addAll(screeningFollowUps.join());
        followUps.addAll(assessmentFollowUps.join());
        followUps.addAll(lostToFollowUps.join());
        followUps.addAll(medicalReviewFollowUps.join());
        offlineSyncResponse.setFollowUps(followUps);
        offlineSyncResponse.setFollowUpCriteria(followUpCriteria.join());
        offlineSyncResponse.setPatientDetails(patients.join());
    }

    /**
     * Fans out and joins the community app type's downstream calls for {@link #fetchSyncedData},
     * populating {@code offlineSyncResponse} with the results.
     */
    private void populateCommunitySyncData(RequestDTO request, String authToken, String client,
                                           String logTag, OfflineSyncResponseDTO offlineSyncResponse) {
        boolean skipVillageScopedData = isVillageScopeSkipRole(request.getRoleName());
        boolean skipFollowUps = isProgramOrganizerOrFieldOrganizerRole(request.getRoleName());
        CompletableFuture<List<HouseholdDTO>> households = supplyListAsyncOrEmpty(
                skipVillageScopedData,
                () -> spiceServiceApiInterface.getHouseholdListV2(authToken, client, request),
                offlineSyncFetchExecutor);
        CompletableFuture<List<HouseholdMemberDTO>> members = CompletableFuture.supplyAsync(
                withInternalAssertion(() -> spiceServiceApiInterface.getHouseholdMemberListV2(authToken, client, request)), offlineSyncFetchExecutor);
        CompletableFuture<List<PregnancyInfo>> pregnancyInfos = supplyListAsyncOrEmpty(
                skipVillageScopedData,
                () -> spiceServiceApiInterface.getPregnancyInfoByVillages(authToken, client, request),
                offlineSyncFetchExecutor);
        CompletableFuture<List<FollowUpDTO>> followUps = supplyListAsyncOrEmpty(
                skipFollowUps,
                () -> spiceServiceApiInterface.getFollowUpList(authToken, client, request),
                offlineSyncFetchExecutor);
        CompletableFuture<FollowUpCriteria> followUpCriteria = CompletableFuture.supplyAsync(withInternalAssertion(() -> getFollowUpCriteriaCached(authToken,
                client, request)), offlineSyncFetchExecutor);
        CompletableFuture<List<AncResultDTO>> ancResults = CompletableFuture.completedFuture(null);
        if (Boolean.TRUE.equals(isSmartAnc) && !skipVillageScopedData) {
            ancResults = CompletableFuture.supplyAsync(withInternalAssertion(() -> cqlApiInterface.getAncResultByVillages(authToken,
                    client, request)), offlineSyncFetchExecutor);
        }
        CompletableFuture<Void> allOf = CompletableFuture.allOf(households, members, pregnancyInfos, followUps,
                followUpCriteria, ancResults);
        Map<String, CompletableFuture<?>> fanOut = new LinkedHashMap<>();
        fanOut.put("households", households);
        fanOut.put("members", members);
        fanOut.put("pregnancyInfos", pregnancyInfos);
        fanOut.put("followUps", followUps);
        fanOut.put("followUpCriteria", followUpCriteria);
        fanOut.put("ancResults", ancResults);
        awaitFanOut(allOf, logTag, fanOut);
        offlineSyncResponse.setHouseholds(households.join());
        offlineSyncResponse.setMembers(members.join());
        offlineSyncResponse.setPregnancyInfos(pregnancyInfos.join());
        offlineSyncResponse.setFollowUps(followUps.join());
        offlineSyncResponse.setFollowUpCriteria(followUpCriteria.join());
        if (Boolean.TRUE.equals(isSmartAnc)) {
            offlineSyncResponse.setAncResults(ancResults.join());
        }
    }

    private void handleFetchSyncedDataFailure(OfflineSyncLog offlineSyncLog, String logTag, long requestStart, Exception e) {
        offlineSyncLog.setStatus(Constants.FAILED);
        offlineSyncLog.setErrorMessage(e.getMessage());
        Logger.logError(StringUtil.concatString(logTag, " failed after ",
                String.valueOf(System.currentTimeMillis() - requestStart), "ms"), e);
        if (e instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        throw new ServicesException(1006, e.getMessage());
    }

    /**
     * Serves one slice of a first-time sync straight from its pre-generated file when available.
     * <p>
     * Only first syncs are eligible ({@code lastSyncTime == null}): a stored slice is a snapshot of
     * the whole collection, so serving one to an incremental request would resend everything the
     * client already has and, worse, hand back a cursor that moves backwards.
     * <p>
     * The stored JSON already carries {@code lastSyncTime} set to its generation time, so the bytes
     * stream out untouched and the client's next incremental sync asks for everything that changed
     * since the slice was built - closing the gap between generation and the app being opened.
     * <p>
     * Any problem locating or opening the file is swallowed: live assembly is always correct, just
     * slower, so a cache miss must degrade rather than fail.
     *
     * @return the payload to return, or empty to fall through to live assembly
     */
    private Optional<SyncResponsePayload> servePreGeneratedSlice(PreSyncCollection collection,
                                                                 RequestDTO request,
                                                                 OfflineSyncLog offlineSyncLog) {
        if (!collection.includedInFilePreSync() || !preSyncServeEnabled) {
            return Optional.empty();
        }
        if (Objects.nonNull(request.getLastSyncTime())) {
            return Optional.empty();
        }
        String syncUsername = activeNonJobUserContext().map(UserContextDTO::getUsername).orElse(null);
        if (Objects.isNull(syncUsername) || syncUsername.isBlank()) {
            return Optional.empty();
        }
        try {
            Optional<PreSyncFile> cached =
                    preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(syncUsername, collection.name());
            if (cached.isEmpty() || !Constants.SUCCESS.equals(cached.get().getStatus())
                    || Objects.isNull(cached.get().getGeneratedAt())
                    || Objects.isNull(cached.get().getCloudBucketKey())
                    || !helperService.isFileExistInS3(cached.get().getCloudBucketKey())) {
                return Optional.empty();
            }
            PreSyncFile preSyncFile = cached.get();
            if (isPreGeneratedScopeStale(preSyncFile, request)) {
                // The user's villages changed since the file was generated. A time-based delta can
                // never backfill a newly added village's history, so serving this file would leave a
                // gap - fall back to live assembly (which reflects the current scope) instead. The
                // next scheduled run rebuilds the file for the new scope.
                Logger.logInfo(StringUtil.concatString(
                        "Pre-generated slice scope changed, using live assembly user=", syncUsername,
                        Constants.LOG_COLLECTION, collection.name()));
                return Optional.empty();
            }
            FileDTO file = helperService.getFileFromS3(preSyncFile.getCloudBucketKey());
            offlineSyncLog.setStatus(Constants.SUCCESS);
            offlineSyncLog.setSyncMode(Constants.SYNC_MODE_PRE_GENERATED);
            offlineSyncLog.setLastSyncTime(preSyncFile.getGeneratedAt());
            offlineSyncLogRepository.save(offlineSyncLog);
            Logger.logInfo(StringUtil.concatString("Serving pre-generated sync slice: ", preSyncFile.getCloudBucketKey()));
            return Optional.of(SyncResponsePayload.ofGzippedStream(file.getInputStream()));
        } catch (Exception e) {
            logPreSyncFailure(StringUtil.concatString(
                    "Falling back to live assembly, pre-generated slice unusable user=", syncUsername,
                    Constants.LOG_COLLECTION, collection.name()), e);
            return Optional.empty();
        }
    }

    /**
     * True when the villages the request is scoped to no longer match those the pre-generated file
     * was built for. Village membership drives which patients a file contains, and a time-based delta
     * cannot introduce a newly assigned village's existing records, so a scope change must force live
     * assembly rather than serving the stale-scope file. Guarded to villages only (the data-scope
     * driver) to avoid falling back for benign role/app-type differences; the file's scope hash is
     * absent only for legacy rows, which are left to serve as before.
     */
    private boolean isPreGeneratedScopeStale(PreSyncFile preSyncFile, RequestDTO request) {
        String storedHash = preSyncFile.getVillageIdsHash();
        if (Objects.isNull(storedHash)) {
            return false;
        }
        return !Objects.equals(storedHash, villageIdsHash(request.getVillageIds()));
    }

    /**
     * Stores a live-assembled slice so the next first sync for this user - a reinstall, a new
     * device, or simply a request that arrived before the nightly job first ran - can be served
     * from it instead of paying for assembly again.
     * <p>
     * Deliberately off the request thread and best-effort: the caller has already spent a long time
     * assembling this and is holding a client open, so a slow or failing upload must not add to
     * that or turn a successful sync into an error.
     */
    private void persistPreGeneratedSliceAsync(PreSyncCollection collection, RequestDTO request,
                                               Object payload, Date generatedAt) {
        if (!collection.includedInFilePreSync() || !preSyncServeEnabled
                || Objects.nonNull(request.getLastSyncTime())) {
            return;
        }
        String syncUsername = activeNonJobUserContext().map(UserContextDTO::getUsername).orElse(null);
        if (Objects.isNull(syncUsername) || syncUsername.isBlank()) {
            return;
        }
        PreSyncCandidate candidate = new PreSyncCandidate(request.getUserId(), syncUsername,
                request.getVillageIds(), request.getRoleName(), request.getAppType());
        CompletableFuture.runAsync(() -> {
            try {
                SliceBytes bytes = storePreSyncPayload(collection, candidate, payload, generatedAt, true);
                Logger.logInfo(StringUtil.concatString("Pre-sync slice stored (request-path) user=", syncUsername,
                        Constants.LOG_COLLECTION, collection.name(), " rawBytes=", String.valueOf(bytes.rawBytes()),
                        " gzBytes=", String.valueOf(bytes.gzBytes())));
            } catch (Exception e) {
                logPreSyncFailure(StringUtil.concatString("Could not store pre-generated slice user=",
                        syncUsername, Constants.LOG_COLLECTION, collection.name()), e);
            }
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public PreSyncOutcome refreshPreSyncFile(PreSyncCandidate candidate) {
        long startNanos = System.nanoTime();
        PreSyncCollection[] collections = PreSyncCollection.filePreSyncValues();
        List<PreSyncOutcome> outcomes = assembleSlicesConcurrently(collections, candidate);
        long totalMs = (System.nanoTime() - startNanos) / 1_000_000L;
        Logger.logInfo(StringUtil.concatString("Pre-sync user=", candidate.username(),
                " villages=", String.valueOf(candidate.villageIds() == null ? 0 : candidate.villageIds().size()),
                " totalMs=", String.valueOf(totalMs), " outcomes=", outcomes.toString()));
        return summarize(outcomes);
    }

    /**
     * Assembles a user's slices in parallel, mirroring how the mobile first sync fetches them, so the
     * per-user wall time is the slowest slice rather than the sum of all of them.
     * <p>
     * The client fetches the split (mergeable) collections concurrently and only then fetches
     * member-assessment-history; it never has that snapshot in flight alongside the splits. Running
     * the snapshot group only after the mergeable group mirrors that client ordering and avoids
     * stacking the heaviest FHIR reads on top of each other during a full rebuild.
     * <p>
     * Each {@link #refreshSlice} call is self-contained - it re-establishes the JOB_USER token and the
     * target user's district context on its own worker thread and writes only its own
     * {@code pre_sync_file} row and object - so slices within a group share no mutable state and are
     * safe to run at once. {@link #refreshSlice} never throws (it maps its own failures to
     * {@link PreSyncOutcome#FAILED}); the join guard only covers an unexpected escape.
     */
    private List<PreSyncOutcome> assembleSlicesConcurrently(PreSyncCollection[] collections,
                                                            PreSyncCandidate candidate) {
        List<PreSyncCollection> mergeable = new ArrayList<>();
        List<PreSyncCollection> snapshot = new ArrayList<>();
        for (PreSyncCollection collection : collections) {
            (collection.supportsIncrementalMerge() ? mergeable : snapshot).add(collection);
        }
        Map<PreSyncCollection, PreSyncOutcome> byCollection = new EnumMap<>(PreSyncCollection.class);
        byCollection.putAll(assembleSliceGroup(mergeable, candidate));
        byCollection.putAll(assembleSliceGroup(snapshot, candidate));
        List<PreSyncOutcome> ordered = new ArrayList<>(collections.length);
        for (PreSyncCollection collection : collections) {
            ordered.add(byCollection.get(collection));
        }
        return ordered;
    }

    /**
     * Assembles one group of slices concurrently, bounded by {@code app.pre-sync.slice-concurrency}.
     */
    private Map<PreSyncCollection, PreSyncOutcome> assembleSliceGroup(List<PreSyncCollection> group,
                                                                      PreSyncCandidate candidate) {
        Map<PreSyncCollection, PreSyncOutcome> outcomes = new EnumMap<>(PreSyncCollection.class);
        if (group.isEmpty()) {
            return outcomes;
        }
        int poolSize = Math.clamp(sliceConcurrency, Constants.ONE, group.size());
        try (ExecutorService sliceExecutor = Executors.newFixedThreadPool(poolSize)) {
            Map<PreSyncCollection, CompletableFuture<PreSyncOutcome>> futures =
                    new EnumMap<>(PreSyncCollection.class);
            for (PreSyncCollection collection : group) {
                futures.put(collection, CompletableFuture.supplyAsync(
                        () -> refreshSlice(collection, candidate), sliceExecutor));
            }
            futures.forEach((collection, future) -> outcomes.put(collection, joinSliceOutcome(future)));
        }
        return outcomes;
    }

    private PreSyncOutcome joinSliceOutcome(CompletableFuture<PreSyncOutcome> future) {
        try {
            return future.join();
        } catch (Exception e) {
            logPreSyncFailure("Pre-sync slice task failed unexpectedly", e);
            return PreSyncOutcome.FAILED;
        }
    }

    /**
     * Collapses the per-slice outcomes into one so the nightly run's counters stay per user.
     * Ordered by how much attention each deserves: a single failed slice makes the user's sync
     * partly live, which matters more than the other slices having been refreshed cleanly.
     */
    private PreSyncOutcome summarize(List<PreSyncOutcome> outcomes) {
        for (PreSyncOutcome significant : List.of(PreSyncOutcome.FAILED, PreSyncOutcome.REBUILT,
                PreSyncOutcome.MERGED, PreSyncOutcome.SKIPPED_UNCHANGED, PreSyncOutcome.SKIPPED_NO_OP)) {
            if (outcomes.contains(significant)) {
                return significant;
            }
        }
        return PreSyncOutcome.SKIPPED_FRESH;
    }

    /**
     * Brings one slice of one user's payload up to date. Delegates to {@link #refreshSnapshotSlice}
     * for collections that cannot be merged incrementally.
     */
    private PreSyncOutcome refreshSlice(PreSyncCollection collection, PreSyncCandidate candidate) {
        if (!collection.supportsIncrementalMerge()) {
            return refreshSnapshotSlice(collection, candidate);
        }
        long startNanos = System.nanoTime();
        PreSyncFile existing = preSyncFileRepository
                .findByUsernameAndCollectionAndIsDeletedFalse(candidate.username(), collection.name())
                .orElse(null);
        if (isLazyRefresh()) {
            return refreshMergeableSliceLazily(collection, candidate, existing, startNanos);
        }
        if (isWithinFreshnessWindow(existing)) {
            return logSliceOutcome(collection, candidate, PreSyncOutcome.SKIPPED_FRESH, startNanos, null);
        }
        return refreshMergeableSliceProactively(collection, candidate, existing, startNanos);
    }

    /**
     * Proactive refresh of a mergeable slice: merge a delta onto the stored snapshot when possible,
     * otherwise rebuild in full.
     */
    private PreSyncOutcome refreshMergeableSliceProactively(PreSyncCollection collection,
                                                            PreSyncCandidate candidate,
                                                            PreSyncFile existing, long startNanos) {
        try {
            boolean fullRebuild = requiresFullRebuild(existing, candidate);
            OfflineSyncResponseDTO storedPayload = fullRebuild ? null : readStoredPayload(existing);
            if (!fullRebuild && Objects.isNull(storedPayload)) {
                // The object is gone or unreadable, so there is nothing to merge onto. Rebuilding
                // costs a full pull but is the only way back to a correct slice.
                fullRebuild = true;
            }
            Date currentSyncTime = new Date();
            RequestDTO request = buildPreSyncRequest(candidate, fullRebuild ? null : existing.getGeneratedAt(),
                    currentSyncTime);
            OfflineSyncResponseDTO fetched = assembleWithTransientRetry(collection, candidate,
                    () -> assembleSliceAsTargetUser(collection, request, candidate.userId()));
            if (!fullRebuild && preSyncPayloadMerger.isNoOpDelta(fetched)) {
                touchGeneratedAt(existing, currentSyncTime);
                return logSliceOutcome(collection, candidate, PreSyncOutcome.SKIPPED_NO_OP, startNanos, null);
            }
            OfflineSyncResponseDTO payload = fullRebuild
                    ? fetched
                    : preSyncPayloadMerger.merge(storedPayload, fetched);
            payload.setLastSyncTime(currentSyncTime);
            if (!fullRebuild && isUnchanged(storedPayload, payload, currentSyncTime)) {
                touchGeneratedAt(existing, currentSyncTime);
                return logSliceOutcome(collection, candidate, PreSyncOutcome.SKIPPED_UNCHANGED, startNanos, null);
            }
            SliceBytes bytes = storePreSyncPayload(collection, candidate, payload, payload.getLastSyncTime(),
                    fullRebuild);
            return logSliceOutcome(collection, candidate,
                    fullRebuild ? PreSyncOutcome.REBUILT : PreSyncOutcome.MERGED, startNanos, bytes);
        } catch (Exception e) {
            return failSliceRefresh(collection, candidate, e, startNanos);
        }
    }

    /**
     * Lazy refresh of a mergeable slice: it is only ever fully rebuilt - when it is missing, the
     * user's scope changed, or the rebuild interval elapsed (all captured by
     * {@link #requiresFullRebuild}). Between rebuilds the slice is left untouched and served stale;
     * the client's follow-up delta sync (from the cursor embedded in the served file) closes the gap,
     * so merging deltas into the file every night would be wasted FHIR work for users who are not
     * about to do a first sync. There is deliberately no delta-merge path here.
     */
    private PreSyncOutcome refreshMergeableSliceLazily(PreSyncCollection collection, PreSyncCandidate candidate,
                                                       PreSyncFile existing, long startNanos) {
        if (!requiresFullRebuild(existing, candidate)) {
            return logSliceOutcome(collection, candidate, PreSyncOutcome.SKIPPED_FRESH, startNanos, null);
        }
        try {
            Date currentSyncTime = new Date();
            RequestDTO request = buildPreSyncRequest(candidate, null, currentSyncTime);
            OfflineSyncResponseDTO payload = assembleWithTransientRetry(collection, candidate,
                    () -> assembleSliceAsTargetUser(collection, request, candidate.userId()));
            payload.setLastSyncTime(currentSyncTime);
            SliceBytes bytes = storePreSyncPayload(collection, candidate, payload, payload.getLastSyncTime(), true);
            return logSliceOutcome(collection, candidate, PreSyncOutcome.REBUILT, startNanos, bytes);
        } catch (Exception e) {
            return failSliceRefresh(collection, candidate, e, startNanos);
        }
    }

    private PreSyncOutcome failSliceRefresh(PreSyncCollection collection, PreSyncCandidate candidate,
                                            Exception e, long startNanos) {
        logPreSyncFailure(StringUtil.concatString(Constants.PRE_SYNC_GENERATION_FAILED_USER,
                candidate.username(), Constants.LOG_COLLECTION, collection.name()), e);
        recordPreSyncFailure(collection, candidate, e);
        if (e instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        return logSliceOutcome(collection, candidate, PreSyncOutcome.FAILED, startNanos, null);
    }

    /**
     * Logs the first {@link #PRE_SYNC_FAILURE_TRACE_LIMIT} per-user pre-sync failures of a burst with
     * the full stack trace, then collapses the rest to one WARN line carrying just the exception
     * class and message. Shared by every per-user/per-collection pre-sync failure site (nightly
     * generation and the request-path pre-generated-file fallback) since the same DB/S3 outage drives
     * failures on both paths at once.
     */
    private void logPreSyncFailure(String message, Exception e) {
        long now = System.nanoTime();
        long previous = preSyncFailureBurstLastNanos.getAndSet(now);
        if (previous == 0 || now - previous > PRE_SYNC_FAILURE_BURST_GAP_NANOS) {
            preSyncFailureBurstCount.set(0);
        }
        if (preSyncFailureBurstCount.incrementAndGet() <= PRE_SYNC_FAILURE_TRACE_LIMIT) {
            Logger.logError(message, e);
        } else {
            Logger.logWarn(StringUtil.concatString(message, " ", e.getClass().getSimpleName(), ": ",
                    e.getMessage()));
        }
    }

    /**
     * Whether the scheduled run should use the lazy strategy (the default). Any value other than
     * {@code PROACTIVE} is treated as lazy so a missing or misspelled setting fails safe onto the
     * cheaper behaviour rather than nightly full-user-base FHIR load.
     */
    private boolean isLazyRefresh() {
        return !Constants.PRE_SYNC_REFRESH_STRATEGY_PROACTIVE.equalsIgnoreCase(preSyncRefreshStrategy);
    }

    /**
     * Runs a slice's downstream assembly with bounded retries for <em>transient</em> failures.
     * <p>
     * Assembly is a read-only pull (the payload is only stored after this returns), so re-running it is
     * idempotent and safe to retry. A transient failure - a downstream 5xx or a connection error, most
     * often a fhirserver bounce mid-run - is retried up to {@link #preSyncSliceRetryMaxAttempts} times
     * with exponential backoff; a non-transient failure (e.g. a 4xx) is rethrown immediately so we do
     * not sleep on an error that will never succeed. Rethrowing after the last attempt preserves the
     * caller's existing failure handling (log, {@code recordPreSyncFailure}, {@code FAILED} outcome).
     *
     * @throws InterruptedException if the backoff sleep is interrupted; the callers already translate
     *                              this into a {@code FAILED} outcome and restore the interrupt flag.
     */
    private <T> T assembleWithTransientRetry(PreSyncCollection collection, PreSyncCandidate candidate,
                                             java.util.function.Supplier<T> assembler) throws InterruptedException {
        int maxAttempts = Math.max(1, preSyncSliceRetryMaxAttempts);
        for (int attempt = 1; ; attempt++) {
            try {
                return assembler.get();
            } catch (RuntimeException e) {
                if (attempt >= maxAttempts || !isTransientFailure(e)) {
                    throw e;
                }
                long backoffMs = preSyncSliceRetryBackoffMs * (1L << (attempt - 1));
                Logger.logWarn(StringUtil.concatString(
                        "Pre-sync transient failure, retrying user=", candidate.username(),
                        Constants.LOG_COLLECTION, collection.name(), " attempt=", String.valueOf(attempt),
                        "/", String.valueOf(maxAttempts), " backoffMs=", String.valueOf(backoffMs),
                        Constants.LOG_REASON, e.getMessage()));
                Thread.sleep(backoffMs);
            }
        }
    }

    /**
     * Whether a failure is worth retrying: a downstream server error (HTTP 5xx) or a transport-level
     * connection failure, as opposed to a business/4xx error that would fail identically on retry.
     * Walks the cause chain and also matches Feign's default message (which is prefixed with the
     * upstream status code) so a failure wrapped without its cause is still classified correctly.
     */
    private boolean isTransientFailure(Throwable throwable) {
        for (Throwable cur = throwable; Objects.nonNull(cur); cur = cur.getCause()) {
            if (cur instanceof FeignException feignException) {
                int status = feignException.status();
                if (status == -1 || status >= 500) {
                    return true;
                }
            }
            if (cur instanceof feign.RetryableException
                    || cur instanceof java.net.ConnectException
                    || cur instanceof java.net.SocketTimeoutException
                    || cur instanceof java.net.SocketException) {
                return true;
            }
            if (isTransientMessage(cur.getMessage())) {
                return true;
            }
            if (cur == cur.getCause()) {
                break;
            }
        }
        return false;
    }

    private boolean isTransientMessage(String message) {
        if (Objects.isNull(message)) {
            return false;
        }
        if (message.contains("Connection refused") || message.contains("Connection reset")
                || message.contains("connect timed out") || message.contains("Read timed out")) {
            return true;
        }
        // Feign's default message is "[<status>] during [<method>] to [<url>] ..." - treat any 5xx as transient.
        return message.matches("(?s)^\\[5\\d\\d] during .*");
    }

    /**
     * Emits one detailed telemetry line per slice - outcome, wall time, and (when the slice was
     * written) its uncompressed and gzipped sizes with the compression ratio - so a generation run
     * can be read off the logs slice by slice.
     */
    private PreSyncOutcome logSliceOutcome(PreSyncCollection collection, PreSyncCandidate candidate,
                                           PreSyncOutcome outcome, long startNanos, SliceBytes bytes) {
        long durationMs = (System.nanoTime() - startNanos) / 1_000_000L;
        StringBuilder line = new StringBuilder(StringUtil.concatString(
                "Pre-sync slice user=", candidate.username(), Constants.LOG_COLLECTION, collection.name(),
                " outcome=", outcome.name(), " durationMs=", String.valueOf(durationMs)));
        if (Objects.nonNull(bytes)) {
            line.append(" rawBytes=").append(bytes.rawBytes()).append(" gzBytes=").append(bytes.gzBytes());
            if (bytes.gzBytes() > 0) {
                line.append(" ratio=")
                        .append(String.format(java.util.Locale.ROOT, "%.1f",
                                (double) bytes.rawBytes() / bytes.gzBytes()))
                        .append('x');
            }
        }
        Logger.logInfo(line.toString());
        return outcome;
    }

    /**
     * Rebuilds a snapshot-only slice in full. Used for collections whose upstream call has no delta
     * semantics ({@link PreSyncCollection#supportsIncrementalMerge()} is false), so there is nothing
     * to merge onto the previous run - each refresh re-pulls the whole collection. The freshness
     * window still applies, so an expensive collection is not rebuilt more often than needed.
     */
    private PreSyncOutcome refreshSnapshotSlice(PreSyncCollection collection, PreSyncCandidate candidate) {
        long startNanos = System.nanoTime();
        PreSyncFile existing = preSyncFileRepository
                .findByUsernameAndCollectionAndIsDeletedFalse(candidate.username(), collection.name())
                .orElse(null);
        // A snapshot slice has no delta to merge, so "refresh" always means a full re-pull. Lazy
        // mode re-pulls only when the slice is missing, its scope changed, or the rebuild interval
        // elapsed; proactive mode re-pulls once past the short freshness window.
        boolean shouldRebuild = isLazyRefresh()
                ? requiresFullRebuild(existing, candidate)
                : !isWithinFreshnessWindow(existing);
        if (!shouldRebuild) {
            return logSliceOutcome(collection, candidate, PreSyncOutcome.SKIPPED_FRESH, startNanos, null);
        }
        try {
            Date currentSyncTime = new Date();
            RequestDTO request = buildPreSyncRequest(candidate, null, currentSyncTime);
            Object payload = assembleWithTransientRetry(collection, candidate,
                    () -> assembleSnapshotAsTargetUser(collection, request, candidate.userId()));
            SliceBytes bytes = storePreSyncPayload(collection, candidate, payload, currentSyncTime, true);
            return logSliceOutcome(collection, candidate, PreSyncOutcome.REBUILT, startNanos, bytes);
        } catch (Exception e) {
            return failSliceRefresh(collection, candidate, e, startNanos);
        }
    }

    /**
     * Assembles a snapshot-only slice as the target user. Kept separate from {@link #assembleSlice}
     * because the payload shape differs - a bare list rather than an {@link OfflineSyncResponseDTO} -
     * and there is no delta to compute. Publishing the target user's id through
     * {@link AsyncSpiceUserContextHolder} lets fhir-mapper resolve their district on the job thread,
     * exactly as {@link #assembleSliceAsTargetUser} does for the mergeable slices.
     */
    private Object assembleSnapshotAsTargetUser(PreSyncCollection collection, RequestDTO request, Long userId) {
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(userId);
        try {
            return assembleSnapshot(collection, request, getAccessToken(), Constants.CLIENT);
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    /**
     * Assembles a snapshot-only slice exactly as the matching endpoint would, so cached bytes are
     * indistinguishable from a live response.
     */
    private Object assembleSnapshot(PreSyncCollection collection, RequestDTO request, String authToken, String client) {
        if (collection == PreSyncCollection.MEMBER_ASSESSMENT_HISTORY) {
            return spiceServiceApiInterface.getMemberAssessmentHistory(authToken, client, request);
        }
        throw new IllegalArgumentException(StringUtil.concatString(
                "Not a snapshot collection: ", collection.name()));
    }

    /**
     * Assembles one slice exactly as the matching endpoint would, so cached bytes are
     * indistinguishable from a live response.
     * <p>
     * Deliberately calls the same {@code *V2} downstream methods the split endpoints use - the
     * combined {@code fetch-synced-data} path calls different ones, and generating with those
     * would store a payload the endpoint would never have produced.
     */
    private OfflineSyncResponseDTO assembleSlice(PreSyncCollection collection, RequestDTO request,
                                                 String authToken, String client) {
        OfflineSyncResponseDTO response = new OfflineSyncResponseDTO();
        boolean skipVillageScopedData = isVillageScopeSkipRole(request.getRoleName());
        switch (collection) {
            case HOUSEHOLDS -> response.setHouseholds(skipVillageScopedData
                    ? Collections.emptyList()
                    : spiceServiceApiInterface.getHouseholdListV2(authToken, client, request));
            case MEMBERS -> response.setMembers(
                    spiceServiceApiInterface.getHouseholdMemberListV2(authToken, client, request));
            case PREGNANCY_INFO -> response.setPregnancyInfos(skipVillageScopedData
                    ? Collections.emptyList()
                    : spiceServiceApiInterface.getPregnancyInfoByVillagesV2(authToken, client, request));
            case FOLLOW_UPS -> {
                response.setFollowUps(isProgramOrganizerOrFieldOrganizerRole(request.getRoleName())
                        ? Collections.emptyList()
                        : spiceServiceApiInterface.getFollowUpListV2(authToken, client, request));
                response.setFollowUpCriteria(getFollowUpCriteriaCached(authToken, client, request));
            }
            case MEMBER_ASSESSMENT_HISTORY -> throw new IllegalArgumentException(StringUtil.concatString(
                    "Not a mergeable collection: ", collection.name()));
        }
        return response;
    }

    /**
     * Assembles a slice on behalf of a user who is not the caller.
     * <p>
     * A scheduler thread has no security context to forward, so the downstream calls authenticate
     * as the shared JOB_USER - an identity with no meaningful district of its own. Publishing the
     * target user's id through {@link AsyncSpiceUserContextHolder} is what lets fhir-mapper resolve
     * their district instead; without it the reads fall back to an unpartitioned scope that matches
     * nothing, and the slice is silently stored empty.
     */
    private OfflineSyncResponseDTO assembleSliceAsTargetUser(PreSyncCollection collection, RequestDTO request,
                                                             Long userId) {
        Long previousSpiceUserId = AsyncSpiceUserContextHolder.get();
        AsyncSpiceUserContextHolder.set(userId);
        try {
            return assembleSlice(collection, request, getAccessToken(), Constants.CLIENT);
        } finally {
            AsyncSpiceUserContextHolder.set(previousSpiceUserId);
        }
    }

    private RequestDTO buildPreSyncRequest(PreSyncCandidate candidate, Date lastSyncTime, Date currentSyncTime) {
        RequestDTO request = new RequestDTO();
        request.setUserId(candidate.userId());
        request.setVillageIds(candidate.villageIds());
        request.setRoleName(candidate.roleName());
        request.setAppType(candidate.appType());
        request.setLastSyncTime(lastSyncTime);
        request.setCurrentSyncTime(currentSyncTime);
        return request;
    }

    /**
     * A full rebuild is unavoidable when there is no usable slice yet, when the user's scope has
     * changed, or when the previous rebuild has aged out.
     * <p>
     * The scope check matters because a delta is computed against the *current* scope while the
     * stored slice holds whatever the old scope produced: after a village or role change no
     * sequence of deltas will ever remove the records that no longer belong. The age check exists
     * because records that leave a user's scope are never reported as removed at all, so
     * periodically discarding the slice is the only thing that drops them.
     */
    private boolean requiresFullRebuild(PreSyncFile existing, PreSyncCandidate candidate) {
        if (Objects.isNull(existing) || !Constants.SUCCESS.equals(existing.getStatus())
                || Objects.isNull(existing.getGeneratedAt()) || Objects.isNull(existing.getCloudBucketKey())) {
            return true;
        }
        if (!Objects.equals(existing.getVillageIdsHash(), villageIdsHash(candidate.villageIds()))
                || !Objects.equals(existing.getRoleName(), candidate.roleName())
                || !Objects.equals(existing.getAppType(), candidate.appType())) {
            return true;
        }
        Date lastFullRebuildAt = existing.getLastFullRebuildAt();
        if (Objects.isNull(lastFullRebuildAt)) {
            return true;
        }
        return lastFullRebuildAt.toInstant()
                .isBefore(Instant.now().minus(preSyncFullRebuildIntervalDays, ChronoUnit.DAYS));
    }

    private boolean isWithinFreshnessWindow(PreSyncFile existing) {
        return Objects.nonNull(existing)
                && Constants.SUCCESS.equals(existing.getStatus())
                && Objects.nonNull(existing.getGeneratedAt())
                && existing.getGeneratedAt().toInstant()
                .isAfter(Instant.now().minus(preSyncFreshnessWindowHours, ChronoUnit.HOURS));
    }

    /**
     * Reads back a previously stored slice, or null when it cannot be read - a missing object, a
     * truncated upload, or a payload shape that no longer deserializes after a DTO change. Callers
     * treat null as "rebuild from scratch".
     */
    private OfflineSyncResponseDTO readStoredPayload(PreSyncFile existing) {
        try {
            if (!helperService.isFileExistInS3(existing.getCloudBucketKey())) {
                return null;
            }
            FileDTO file = helperService.getFileFromS3(existing.getCloudBucketKey());
            try (GZIPInputStream gzipInputStream = new GZIPInputStream(file.getInputStream())) {
                return objectMapper.readValue(gzipInputStream, OfflineSyncResponseDTO.class);
            }
        } catch (Exception e) {
            Logger.logError(StringUtil.concatString("Rebuilding slice, stored payload unreadable key=",
                    existing.getCloudBucketKey()), e);
            return null;
        }
    }

    /**
     * True when a night's merge produced exactly the content already stored, so there is nothing to
     * write. Compared in memory against the payload we already read back, which costs far less than
     * serializing, compressing and re-uploading an unchanged object.
     * <p>
     * {@code lastSyncTime} is normalized away before comparing - it is a cursor, not content, and
     * moves on every run by definition. When content is unchanged the stored slice therefore keeps
     * its older embedded cursor, which is safe: a client served that slice simply asks for a wider
     * delta on its follow-up sync than strictly necessary.
     */
    private boolean isUnchanged(OfflineSyncResponseDTO storedPayload, OfflineSyncResponseDTO payload,
                                Date currentSyncTime) {
        if (Objects.isNull(storedPayload)) {
            return false;
        }
        Date storedLastSyncTime = storedPayload.getLastSyncTime();
        try {
            storedPayload.setLastSyncTime(currentSyncTime);
            return storedPayload.equals(payload);
        } finally {
            storedPayload.setLastSyncTime(storedLastSyncTime);
        }
    }

    /**
     * Writes the slice to storage and records the new cache state.
     * Temp bytes are written under a private owner-only directory under {@code user.home}
     * (configurable via {@code app.pre-sync.temp-dir}), never the world-writable system temp - Sonar S5443.
     */
    private SliceBytes storePreSyncPayload(PreSyncCollection collection, PreSyncCandidate candidate,
                                     Object payload, Date generatedAt, boolean fullRebuild) throws IOException {
        String s3Key = preSyncKey(candidate.username(), collection);
        Path tempPath = null;
        try {
            tempPath = Files.createTempFile(privatePreSyncTempDirectory(), Constants.PRE_SYNC_TEMP_FILE_PREFIX,
                    Constants.FILE_EXTENSION_JSON_GZ);
            restrictToOwner(tempPath, false);
            File tempFile = tempPath.toFile();
            long rawBytes = writeGzippedPayload(tempFile, payload);
            long gzBytes = tempFile.length();
            helperService.uploadFileToS3(s3Key, tempFile);
            upsertPreSyncFile(collection, candidate, s3Key, generatedAt, fullRebuild);
            return new SliceBytes(rawBytes, gzBytes);
        } finally {
            if (tempPath != null) {
                Files.deleteIfExists(tempPath);
            }
        }
    }

    /**
     * Resolves (once) the private owner-only directory used for pre-sync temp files.
     */
    private Path privatePreSyncTempDirectory() throws IOException {
        Path cached = privatePreSyncTempDirectoryRef.get();
        if (cached != null && Files.isDirectory(cached)) {
            return cached;
        }
        synchronized (this) {
            Path current = privatePreSyncTempDirectoryRef.get();
            if (current == null || !Files.isDirectory(current)) {
                Path tempDir = Path.of(preSyncTempDirPath);
                Files.createDirectories(tempDir);
                restrictToOwner(tempDir, true);
                privatePreSyncTempDirectoryRef.set(tempDir);
                return tempDir;
            }
            return current;
        }
    }

    private void restrictToOwner(Path path, boolean directory) throws IOException {
        if (path.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            Files.setPosixFilePermissions(path, PosixFilePermissions.fromString(
                    directory ? Constants.POSIX_OWNER_RWX : Constants.POSIX_OWNER_RW));
            return;
        }
        File file = path.toFile();
        if (!file.setReadable(true, true) || !file.setWritable(true, true)
                || !file.setExecutable(directory, true)) {
            throw new IOException(StringUtil.concatString(
                    "Unable to restrict temp path permissions: ", path.toString()));
        }
    }

    /**
     * Serializes the payload straight to a gzipped file, keeping the serialized form off the heap -
     * these payloads have historically reached tens of megabytes, and several users are generated
     * concurrently. Typed as {@link Object} because slices differ in shape (an
     * {@link OfflineSyncResponseDTO} for most, a bare list for member-assessment-history); Jackson
     * serializes either the same way.
     *
     * @return the number of uncompressed JSON bytes written (before gzip), for size telemetry
     */
    private long writeGzippedPayload(File target, Object payload) throws IOException {
        try (FileOutputStream fileOutputStream = new FileOutputStream(target);
             GZIPOutputStream gzipOutputStream = new GZIPOutputStream(fileOutputStream);
             CountingOutputStream countingOutputStream = new CountingOutputStream(gzipOutputStream)) {
            objectMapper.writeValue(countingOutputStream, payload);
            return countingOutputStream.count();
        }
    }

    /**
     * Uncompressed and gzipped byte sizes of a stored slice, for generation telemetry.
     */
    private record SliceBytes(long rawBytes, long gzBytes) {
    }

    /**
     * Counts bytes passing through, so the uncompressed size of a slice can be reported alongside
     * its on-disk gzipped size without buffering the whole payload in memory.
     */
    private static final class CountingOutputStream extends java.io.FilterOutputStream {
        private long count;

        private CountingOutputStream(java.io.OutputStream out) {
            super(out);
        }

        @Override
        public void write(int b) throws IOException {
            out.write(b);
            count++;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            out.write(b, off, len);
            count += len;
        }

        private long count() {
            return count;
        }
    }

    private void upsertPreSyncFile(PreSyncCollection collection, PreSyncCandidate candidate, String s3Key,
                                   Date generatedAt, boolean fullRebuild) {
        // Include soft-deleted rows: the unique index is on (username, collection) regardless of
        // is_deleted, so inserting a fresh row after a soft-delete fails. Revive the existing row.
        PreSyncFile preSyncFile = preSyncFileRepository
                .findByUsernameAndCollection(candidate.username(), collection.name())
                .orElseGet(PreSyncFile::new);
        preSyncFile.setUsername(candidate.username());
        preSyncFile.setCollection(collection.name());
        preSyncFile.setUserId(candidate.userId());
        preSyncFile.setCloudBucketKey(s3Key);
        preSyncFile.setGeneratedAt(generatedAt);
        preSyncFile.setVillageIdsHash(villageIdsHash(candidate.villageIds()));
        preSyncFile.setRoleName(candidate.roleName());
        preSyncFile.setAppType(candidate.appType());
        preSyncFile.setStatus(Constants.SUCCESS);
        preSyncFile.setErrorMessage(null);
        preSyncFile.setDeleted(false);
        preSyncFile.setActive(true);
        if (fullRebuild) {
            preSyncFile.setLastFullRebuildAt(generatedAt);
        }
        preSyncFileRepository.save(preSyncFile);
    }

    /**
     * Advances only the delta cursor, for a night where the delta could not have changed the stored
     * slice. The next run then asks for changes since this moment rather than re-reading a window
     * it has already established is empty.
     */
    private void touchGeneratedAt(PreSyncFile existing, Date generatedAt) {
        existing.setGeneratedAt(generatedAt);
        preSyncFileRepository.save(existing);
    }

    private void recordPreSyncFailure(PreSyncCollection collection, PreSyncCandidate candidate, Exception error) {
        try {
            PreSyncFile preSyncFile = preSyncFileRepository
                    .findByUsernameAndCollectionAndIsDeletedFalse(candidate.username(), collection.name())
                    .orElseGet(PreSyncFile::new);
            preSyncFile.setUsername(candidate.username());
            preSyncFile.setCollection(collection.name());
            preSyncFile.setUserId(candidate.userId());
            // A previously stored slice is left in place and stays servable if it was already
            // SUCCESS - a failed refresh does not invalidate a good slice from a prior run.
            if (Objects.isNull(preSyncFile.getGeneratedAt())) {
                preSyncFile.setStatus(Constants.FAILED);
            }
            preSyncFile.setErrorMessage(error.getMessage());
            preSyncFileRepository.save(preSyncFile);
        } catch (Exception e) {
            Logger.logError(StringUtil.concatString("Could not record pre-sync failure user=",
                    candidate.username(), Constants.LOG_COLLECTION, collection.name()), e);
        }
    }

    /**
     * Builds the storage key for one slice. Usernames are e-mail addresses or phone numbers here
     * and so are normally safe to use verbatim, but anything outside that shape falls back to a
     * hash rather than being embedded in a path - a username containing a slash would otherwise
     * write to a different location entirely. Hashing keeps the mapping collision-free, which
     * sanitizing by character substitution would not.
     */
    private String preSyncKey(String syncUsername, PreSyncCollection collection) {
        String keySegment = Constants.PRE_SYNC_SAFE_KEY_PATTERN.matcher(syncUsername).matches()
                ? syncUsername
                : helperService.getHashString(syncUsername);
        return StringUtil.concatString(preSyncBucketFolder, keySegment, Constants.FORWARD_SLASH,
                collection.fileNameSegment(), Constants.FILE_EXTENSION_JSON_GZ);
    }

    /**
     * Order-independent fingerprint of a village assignment, so a reordered list is not mistaken
     * for a scope change.
     */
    private String villageIdsHash(List<String> villageIds) {
        if (Objects.isNull(villageIds) || villageIds.isEmpty()) {
            return null;
        }
        return helperService.getHashString(villageIds.stream().sorted().collect(Collectors.joining(",")));
    }

    /**
     * Holder for {@link #resolveSyncContext} results, shared by the domain-scoped
     * fetch-synced-* methods (households/members/pregnancy-info/follow-ups).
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
            Logger.logError(ErrorConstants.EXECUTION_EXCEPTION_MESSAGE, error);
        }
        offlineSyncLogRepository.save(offlineSyncLog);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public SyncResponsePayload fetchSyncedHouseholds(RequestDTO request) {
        return serveSlice(PreSyncCollection.HOUSEHOLDS, request, Constants.FETCH_HOUSEHOLDS_METHOD);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public SyncResponsePayload fetchSyncedMembers(RequestDTO request) {
        return serveSlice(PreSyncCollection.MEMBERS, request, Constants.FETCH_MEMBERS_METHOD);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public SyncResponsePayload fetchSyncedPregnancyInfo(RequestDTO request) {
        return serveSlice(PreSyncCollection.PREGNANCY_INFO, request, Constants.FETCH_PREGNANCY_INFO_METHOD);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public SyncResponsePayload fetchSyncedFollowUps(RequestDTO request) {
        return serveSlice(PreSyncCollection.FOLLOW_UPS, request, Constants.FETCH_FOLLOW_UPS_METHOD);
    }

    /**
     * Shared body of the four domain-scoped fetch endpoints: serve the slice from its pre-generated
     * file when one is available, otherwise assemble it live and store the result for next time.
     * <p>
     * All four are structurally identical, differing only in which downstream call they make, so
     * they share this path rather than repeating the cache/log/persist handling four times.
     */
    private SyncResponsePayload serveSlice(PreSyncCollection collection, RequestDTO request, String methodName) {
        SyncContext ctx = resolveSyncContext(request, methodName);
        Optional<SyncResponsePayload> preGenerated =
                servePreGeneratedSlice(collection, request, ctx.offlineSyncLog());
        if (preGenerated.isPresent()) {
            return preGenerated.get();
        }
        OfflineSyncResponseDTO response = new OfflineSyncResponseDTO();
        try {
            response = assembleSlice(collection, request, ctx.authToken(), ctx.client());
            response.setLastSyncTime(request.getCurrentSyncTime());
            completeSyncLog(ctx.offlineSyncLog(), response, null);
            persistPreGeneratedSliceAsync(collection, request, response, response.getLastSyncTime());
        } catch (Exception e) {
            completeSyncLog(ctx.offlineSyncLog(), response, e);
            throw new ServicesException(1006, e.getMessage());
        }
        return SyncResponsePayload.ofData(response);
    }

    /**
     * Waits for the downstream fan-out with a hard upper bound ({@code app.offlineSync.fetchTimeoutSeconds},
     * default 120s), instead of the previous unbounded {@code CompletableFuture.get()}. Without this bound,
     * one slow/stuck downstream call left the Tomcat request thread blocked until Nginx's own ~300s
     * timeout severed the connection - the request thread was unusable for minutes either way, but at
     * least this way the service fails fast and predictably instead of silently riding out Nginx's clock.
     * On timeout/failure the still-outstanding futures are cancelled so they stop being referenced by this
     * request (the underlying Feign call itself is still bounded by the client's own connect/read timeout
     * and will release its pool thread when that elapses).
     */
    private void awaitFanOut(CompletableFuture<Void> allOf, String logTag, Map<String, CompletableFuture<?>> fanOut) {
        try {
            allOf.get(fetchTimeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException _) {
            cancelFutures(fanOut.values());
            Logger.logError(StringUtil.concatString(logTag, " downstream fan-out timed out after ",
                    String.valueOf(fetchTimeoutSeconds), "s; still pending: ", pendingCallNames(fanOut)));
            throw new ServicesException(1006, "Timed out waiting for downstream sync data");
        } catch (InterruptedException e) {
            cancelFutures(fanOut.values());
            Thread.currentThread().interrupt();
            throw new ServicesException(1006, e.getMessage());
        } catch (ExecutionException e) {
            cancelFutures(fanOut.values());
            // ServicesException(code, message) resolves "message" through MessageValidator, which
            // discards this detail in favor of a fixed template for the error code - the real cause
            // (which downstream call, what exception) would otherwise never make it into any log.
            Logger.logError(StringUtil.concatString(logTag, " downstream fan-out failed: ", failedCallSummary(fanOut)), e);
            throw new ServicesException(1006, e.getMessage());
        }
    }

    private void cancelFutures(Collection<CompletableFuture<?>> futures) {
        for (CompletableFuture<?> future : futures) {
            if (Objects.nonNull(future) && !future.isDone()) {
                future.cancel(true);
            }
        }
    }

    private String pendingCallNames(Map<String, CompletableFuture<?>> fanOut) {
        return fanOut.entrySet().stream()
                .filter(entry -> !entry.getValue().isDone())
                .map(Map.Entry::getKey)
                .collect(Collectors.joining(","));
    }

    /** Reports, per named downstream call, which failed and with what underlying exception. */
    private String failedCallSummary(Map<String, CompletableFuture<?>> fanOut) {
        return fanOut.entrySet().stream()
                .filter(entry -> entry.getValue().isCompletedExceptionally())
                .map(entry -> {
                    Throwable cause = rootCause(entry.getValue());
                    return StringUtil.concatString(entry.getKey(), "=", cause.getClass().getSimpleName(),
                            ":", String.valueOf(cause.getMessage()));
                })
                .collect(Collectors.joining(", "));
    }

    private Throwable rootCause(CompletableFuture<?> future) {
        try {
            future.join();
            return new IllegalStateException("expected exceptional completion");
        } catch (RuntimeException ex) {
            return Objects.nonNull(ex.getCause()) ? ex.getCause() : ex;
        }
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
        // Unlike the other fields here, the full list is stored (not just a size) because
        // pregnancy info needs to be available for debugging directly from
        // offline_sync_log, not just the count. Keep this in mind if this method grows
        // more such exceptions - each one reintroduces the row-bloat risk the summary
        // approach above was built to avoid.
        summary.put("pregnancyInfos", response.getPregnancyInfos());
        summary.put("followUps", response.getFollowUps() == null ? 0 : response.getFollowUps().size());
        summary.put("ancResults", response.getAncResults() == null ? 0 : response.getAncResults().size());
        summary.put("patientDetails", response.getPatientDetails() == null ? 0 : response.getPatientDetails().size());
        summary.put("hasFollowUpCriteria", response.getFollowUpCriteria() != null);
        summary.put("lastSyncTime", response.getLastSyncTime());
        return summary;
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
            boolean skipCall, Supplier<List<T>> supplier, Executor executor) {
        if (skipCall) {
            return CompletableFuture.completedFuture(Collections.emptyList());
        }
        return CompletableFuture.supplyAsync(withInternalAssertion(supplier), executor);
    }

    /**
     * Wraps {@code supplier} so the calling thread's {@link InternalAssertionContextHolder} value -
     * captured here, before handing off to the executor - is set on the pool thread that actually runs
     * it. Plain {@code ThreadLocal}s (this one included) do not propagate across the executor boundary
     * on their own, so without this every spice-service Feign call issued from inside a
     * {@code CompletableFuture.supplyAsync(...)} would silently drop {@code X-Internal-Assertion} and
     * fall back to the legacy full-token-validate path, same as {@code authToken}/{@code client} are
     * already captured into locals for the same reason.
     */
    private static <T> Supplier<T> withInternalAssertion(Supplier<T> supplier) {
        String internalAssertion = InternalAssertionContextHolder.get();
        return () -> {
            InternalAssertionContextHolder.set(internalAssertion);
            try {
                return supplier.get();
            } finally {
                InternalAssertionContextHolder.clear();
            }
        };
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

    /**
     * Rejects household member sync when date of birth is missing (e.g. migrated offline payloads).
     */
    private void validateDateOfBirthRequired(HouseholdMemberDTO householdMember) {
        if (Objects.isNull(householdMember) || Objects.isNull(householdMember.getDateOfBirth())) {
            String identifier;
            if (Objects.isNull(householdMember)) {
                identifier = null;
            } else if (StringUtils.isNotBlank(householdMember.getReferenceId())) {
                identifier = householdMember.getReferenceId();
            } else {
                identifier = householdMember.getId();
            }
            throw new BadRequestException(1020, Objects.toString(identifier, UNKNOWN_REQUEST_DETAIL));
        }
        if (Objects.nonNull(householdMember.getChildren())) {
            householdMember.getChildren().forEach(this::validateDateOfBirthRequired);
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
            organizationIds.addAll(userRepository.findOrganizationIdsByUserId(userId));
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
    public Long getStatusCountFiltered(String status, String type, String assessmentType, List<Integer> spiceUserIds,
                                       String deviceId) {
        return offlineSyncRepository.getInProgressCountFiltered(status, type, assessmentType, spiceUserIds, deviceId);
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

    /**
     * {@inheritDoc}
     */
    @Override
    public int invalidatePreSyncFiles(List<String> usernames) {
        if (Objects.isNull(usernames) || usernames.isEmpty()) {
            return 0;
        }
        List<String> distinctUsernames = usernames.stream().filter(Objects::nonNull).distinct().toList();
        if (distinctUsernames.isEmpty()) {
            return 0;
        }
        Long updatedBy = Objects.nonNull(UserContextHolder.getUserDto()) ? UserContextHolder.getUserDto().getId() : null;
        int updated = preSyncFileRepository.softDeleteByUsernames(distinctUsernames, updatedBy);
        Logger.logInfo(StringUtil.concatString("Pre-sync slices invalidated for resync users=",
                String.valueOf(distinctUsernames.size()), " rows=", String.valueOf(updated)));
        return updated;
    }
}
