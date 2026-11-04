package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import feign.FeignException;
import feign.Request;
import feign.Response;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.apiinterface.AuthServiceApiInterface;
import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.Role;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.CqlApiInterface;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.SpiceServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncCandidate;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentHistoryItemDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncCollection;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncOutcome;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncResponsePayload;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
import com.mdtlabs.coreplatform.offlineservice.common.model.PreSyncFile;
import com.mdtlabs.coreplatform.offlineservice.helper.HelperService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncLogRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.PreSyncFileRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.AsyncSpiceUserContextHolder;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.OfflineSyncServiceImpl;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.PreSyncPayloadMerger;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * <p>
 * Covers serving a first-time sync from its pre-generated file and the nightly refresh that keeps
 * that file current.
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class OfflineSyncPreSyncTest {

    private static final String USERNAME = "chw@example.org";

    private static final String COLLECTION = PreSyncCollection.HOUSEHOLDS.name();

    private static final String S3_KEY = "pre-sync/" + USERNAME + "/households.json.gz";

    private static final String MEMBER_ASSESSMENT_HISTORY_KEY =
            "pre-sync/" + USERNAME + "/member-assessment-history.json.gz";

    private static final Long USER_ID = 11L;

    @Mock
    private ProducerService producerService;

    @Mock
    private HelperService helperService;

    @Mock
    private OfflineSyncRepository offlineSyncRepository;

    @Mock
    private OfflineSyncLogRepository offlineSyncLogRepository;

    @Mock
    private SpiceServiceApiInterface spiceServiceApiInterface;

    @Mock
    private CqlApiInterface cqlApiInterface;

    @Mock
    private AuthServiceApiInterface authServiceApiInterface;

    @Mock
    private RedisTemplate<String, String> redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @Mock
    private UserRepository userRepository;

    @Mock
    private ExecutorService offlineSyncFetchExecutor;

    @Mock
    private PreSyncFileRepository preSyncFileRepository;

    @Spy
    private PreSyncPayloadMerger preSyncPayloadMerger = new PreSyncPayloadMerger();

    private final ObjectMapper objectMapper = new ObjectMapper();

    private OfflineSyncServiceImpl offlineSyncService;

    @BeforeEach
    void setUp() {
        offlineSyncService = new OfflineSyncServiceImpl(producerService, objectMapper, helperService,
                offlineSyncRepository, offlineSyncLogRepository, spiceServiceApiInterface, cqlApiInterface,
                authServiceApiInterface, redisTemplate, userRepository, offlineSyncFetchExecutor,
                preSyncFileRepository, preSyncPayloadMerger);
        ReflectionTestUtils.setField(offlineSyncService, "preSyncBucketFolder", "pre-sync/");
        ReflectionTestUtils.setField(offlineSyncService, "preSyncFullRebuildIntervalDays", 7);
        ReflectionTestUtils.setField(offlineSyncService, "preSyncFreshnessWindowHours", 20);
        // These scenarios cover the delta-merge semantics, which belong to the PROACTIVE strategy.
        // The LAZY default (production) has its own focused tests further down.
        ReflectionTestUtils.setField(offlineSyncService, "preSyncRefreshStrategy",
                Constants.PRE_SYNC_REFRESH_STRATEGY_PROACTIVE);
        ReflectionTestUtils.setField(offlineSyncService, "sliceConcurrency", 5);
        // Retry enabled with a negligible backoff so the transient-retry tests do not actually sleep.
        ReflectionTestUtils.setField(offlineSyncService, "preSyncSliceRetryMaxAttempts", 3);
        ReflectionTestUtils.setField(offlineSyncService, "preSyncSliceRetryBackoffMs", 1L);
        ReflectionTestUtils.setField(offlineSyncService, "preSyncServeEnabled", true);
        ReflectionTestUtils.setField(offlineSyncService, "isSmartAnc", Boolean.FALSE);
        ReflectionTestUtils.setField(offlineSyncService, "username", "job-user");
        ReflectionTestUtils.setField(offlineSyncService, "preSyncTempDirPath",
                Path.of("target", "pre-sync-temp-test").toAbsolutePath().toString());
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(anyString())).thenReturn("Bearer job-token");
        when(offlineSyncLogRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        when(preSyncFileRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        when(helperService.getHashString(anyString())).thenAnswer(invocation -> "hash-of-" + invocation.getArgument(0));
    }

    @AfterEach
    void tearDown() {
        UserContextHolder.clear();
    }

    @Test
    void servesFirstSyncFromPreGeneratedFileWithoutAssemblingIt() {
        Date generatedAt = Date.from(Instant.now().minus(6, ChronoUnit.HOURS));
        byte[] storedBytes = gzip("{\"households\":[],\"lastSyncTime\":1757300000000}");
        givenStoredFile(generatedAt);
        when(helperService.isFileExistInS3(S3_KEY)).thenReturn(true);
        when(helperService.getFileFromS3(S3_KEY))
                .thenReturn(new FileDTO(new ByteArrayInputStream(storedBytes), storedBytes.length, S3_KEY));

        SyncResponsePayload payload = whenFetchingFirstSync();

        assertTrue(payload.isAlreadyGzipped());
        assertNull(payload.data());
        assertArrayEqualsStream(storedBytes, payload.gzippedStream());
        verifyNoInteractions(spiceServiceApiInterface);
        verifyNoInteractions(cqlApiInterface);
    }

    @Test
    void assemblesLiveWhenPreSyncServeDisabledEvenIfFileExists() {
        ReflectionTestUtils.setField(offlineSyncService, "preSyncServeEnabled", false);
        Date generatedAt = Date.from(Instant.now().minus(6, ChronoUnit.HOURS));
        givenStoredFile(generatedAt);
        givenDownstreamReturnsData("ep-1");

        SyncResponsePayload payload = whenFetchingFirstSync();

        assertFalse(payload.isAlreadyGzipped());
        assertNotNull(payload.data());
        verify(helperService, never()).isFileExistInS3(anyString());
        verify(helperService, never()).getFileFromS3(anyString());
        verify(spiceServiceApiInterface).getHouseholdListV2(anyString(), any(), any());
    }

    /**
     * Mobile no longer pulls pregnancy-info; file pre-sync must not serve or store that slice even
     * when a legacy row/object still exists.
     */
    @Test
    void pregnancyInfoNeverServesOrPersistsPreGeneratedFile() {
        Date generatedAt = Date.from(Instant.now().minus(6, ChronoUnit.HOURS));
        PreSyncFile legacy = storedFile(generatedAt);
        legacy.setCollection(PreSyncCollection.PREGNANCY_INFO.name());
        legacy.setCloudBucketKey("pre-sync/" + USERNAME + "/pregnancy-info.json.gz");
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(
                USERNAME, PreSyncCollection.PREGNANCY_INFO.name())).thenReturn(Optional.of(legacy));
        when(helperService.isFileExistInS3(legacy.getCloudBucketKey())).thenReturn(true);
        givenDownstreamReturnsData("ep-1");

        SyncResponsePayload payload;
        givenLoggedInUser();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn("mob");
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn("Bearer user-token");
            payload = offlineSyncService.fetchSyncedPregnancyInfo(firstSyncRequest());
        }

        assertFalse(payload.isAlreadyGzipped());
        assertNotNull(payload.data());
        verify(helperService, never()).getFileFromS3(anyString());
        verify(helperService, never()).uploadFileToS3(contains("pregnancy-info"), any(File.class));
        verify(spiceServiceApiInterface).getPregnancyInfoByVillagesV2(anyString(), any(), any());
    }

    /**
     * The client stores whatever {@code lastSyncTime} it is given and sends it back as the cursor
     * for its next sync, so a file served hours after it was built must be logged against its
     * generation time - otherwise the changes in between are never asked for again.
     */
    @Test
    void logsGenerationTimeRatherThanServeTimeOnCacheHit() {
        Date generatedAt = Date.from(Instant.now().minus(6, ChronoUnit.HOURS));
        byte[] storedBytes = gzip("{\"households\":[]}");
        givenStoredFile(generatedAt);
        when(helperService.isFileExistInS3(S3_KEY)).thenReturn(true);
        when(helperService.getFileFromS3(S3_KEY))
                .thenReturn(new FileDTO(new ByteArrayInputStream(storedBytes), storedBytes.length, S3_KEY));

        whenFetchingFirstSync();

        // logOfflineSync persists the row when it opens it, so the finalized state is the last save.
        ArgumentCaptor<OfflineSyncLog> captor = ArgumentCaptor.forClass(OfflineSyncLog.class);
        verify(offlineSyncLogRepository, atLeastOnce()).save(captor.capture());
        OfflineSyncLog finalLog = captor.getAllValues().getLast();
        assertEquals(generatedAt, finalLog.getLastSyncTime());
        assertEquals(Constants.SYNC_MODE_PRE_GENERATED, finalLog.getSyncMode());
    }

    @Test
    void assemblesLiveWhenNoPreGeneratedFileExists() {
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString())).thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");

        SyncResponsePayload payload = whenFetchingFirstSync();

        assertFalse(payload.isAlreadyGzipped());
        assertNotNull(payload.data());
        assertEquals(1, ((OfflineSyncResponseDTO) payload.data()).getHouseholds().size());
    }

    @Test
    void assemblesLiveWhenStoredFileIsMissingFromS3() {
        givenStoredFile(new Date());
        when(helperService.isFileExistInS3(S3_KEY)).thenReturn(false);
        givenDownstreamReturnsData("ep-1");

        SyncResponsePayload payload = whenFetchingFirstSync();

        assertFalse(payload.isAlreadyGzipped());
        verify(spiceServiceApiInterface).getHouseholdListV2(anyString(), any(), any());
    }

    /**
     * A pre-generated file is a whole-payload snapshot, so handing one to an incremental request
     * would resend everything and move the client's cursor backwards.
     */
    @Test
    void neverServesStoredFileToAnIncrementalSync() {
        givenStoredFile(new Date());
        givenDownstreamReturnsData("ep-1");

        RequestDTO request = firstSyncRequest();
        request.setLastSyncTime(Date.from(Instant.now().minus(1, ChronoUnit.HOURS)));

        SyncResponsePayload payload = fetch(request);

        assertFalse(payload.isAlreadyGzipped());
        verify(helperService, never()).getFileFromS3(anyString());
    }

    @Test
    void skipsUserWhoseFileIsStillWithinTheFreshnessWindow() {
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(2, ChronoUnit.HOURS)));
        givenStoredRowForEachCollection(existing);

        assertEquals(PreSyncOutcome.SKIPPED_FRESH, offlineSyncService.refreshPreSyncFile(candidate()));
        verifyNoInteractions(spiceServiceApiInterface);
    }

    /**
     * Guards against reintroducing a "already synced once, skip forever" rule: a day-old file for a
     * user who has synced before must still be refreshed, because they can trigger a first sync
     * again at any time by reinstalling.
     */
    @Test
    void refreshesDayOldFileForUserWhoAlreadySynced() {
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(25, ChronoUnit.HOURS)));
        existing.setLastFullRebuildAt(Date.from(Instant.now().minus(2, ChronoUnit.DAYS)));
        givenStoredRowForEachCollection(existing);
        givenStoredPayloadReadable("{\"households\":[]}");
        givenDownstreamReturnsData("ep-1");

        assertEquals(PreSyncOutcome.MERGED, offlineSyncService.refreshPreSyncFile(candidate()));
        verify(helperService).uploadFileToS3(eq(S3_KEY), any(File.class));
    }

    /**
     * A username that is not safe to embed in a path must not be able to steer where the file is
     * written.
     */
    @Test
    void hashesUnsafeUsernameIntoTheStorageKey() {
        String unsafeUsername = "../../etc/passwd";
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(unsafeUsername), anyString())).thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");

        offlineSyncService.refreshPreSyncFile(new PreSyncCandidate(USER_ID, unsafeUsername, List.of("11"),
                "SHASTIYA_KORMI", Constants.COMMUNITY));

        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        verify(helperService, atLeastOnce()).uploadFileToS3(keyCaptor.capture(), any(File.class));
        assertTrue(keyCaptor.getAllValues().stream()
                .allMatch(key -> key.startsWith("pre-sync/hash-of-" + unsafeUsername + "/")),
                "unsafe username must be hashed out of the path, saw: " + keyCaptor.getAllValues());
    }

    /**
     * The downstream calls fan out onto pool threads, and the target user is carried in a
     * ThreadLocal. If it does not reach those threads the outbound interceptor omits the
     * spice-user-id header and fhir-mapper reads an unpartitioned {@code _ALL} scope, which matches
     * nothing - the job then writes a file of empty collections and reports success, so nothing
     * else in this suite would notice.
     */
    @Test
    void propagatesTargetUserOntoTheThreadsMakingTheDownstreamCalls() {
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString())).thenReturn(Optional.empty());
        List<Long> observedOnWorkerThreads = Collections.synchronizedList(new ArrayList<>());
        when(spiceServiceApiInterface.getHouseholdListV2(anyString(), any(), any())).thenAnswer(invocation -> {
            observedOnWorkerThreads.add(AsyncSpiceUserContextHolder.get());
            return Collections.emptyList();
        });
        when(spiceServiceApiInterface.getHouseholdMemberListV2(anyString(), any(), any())).thenAnswer(invocation -> {
            observedOnWorkerThreads.add(AsyncSpiceUserContextHolder.get());
            return Collections.emptyList();
        });
        when(spiceServiceApiInterface.getPregnancyInfoByVillagesV2(anyString(), any(), any()))
                .thenReturn(Collections.emptyList());
        when(spiceServiceApiInterface.getFollowUpListV2(anyString(), any(), any())).thenReturn(List.<FollowUpDTO>of());

        offlineSyncService.refreshPreSyncFile(candidate());

        assertFalse(observedOnWorkerThreads.isEmpty(), "downstream calls should have run");
        assertTrue(observedOnWorkerThreads.stream().allMatch(USER_ID::equals),
                "every downstream call must see the target user id, saw: " + observedOnWorkerThreads);
    }

    /**
     * The same propagation must stay invisible to request-driven syncs, which forward the caller's
     * own token and must not carry a target-user override.
     */
    @Test
    void doesNotAttachTargetUserOnRequestDrivenSync() {
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString())).thenReturn(Optional.empty());
        List<Long> observedOnWorkerThreads = Collections.synchronizedList(new ArrayList<>());
        when(spiceServiceApiInterface.getHouseholdListV2(anyString(), any(), any())).thenAnswer(invocation -> {
            observedOnWorkerThreads.add(AsyncSpiceUserContextHolder.get());
            return Collections.emptyList();
        });

        whenFetchingFirstSync();

        assertFalse(observedOnWorkerThreads.isEmpty(), "downstream calls should have run");
        assertTrue(observedOnWorkerThreads.stream().allMatch(Objects::isNull),
                "request-driven calls must not carry a target-user override, saw: " + observedOnWorkerThreads);
    }

    @Test
    void rebuildsWhenNoFileExistsYet() {
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString())).thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));

        ArgumentCaptor<PreSyncFile> captor = ArgumentCaptor.forClass(PreSyncFile.class);
        verify(preSyncFileRepository, atLeastOnce()).save(captor.capture());
        assertNotNull(captor.getAllValues().getLast().getLastFullRebuildAt());
        assertEquals(Constants.SUCCESS, captor.getAllValues().getLast().getStatus());
    }

    /**
     * After a village change the stored file holds records from a scope the delta is no longer
     * computed against, and no sequence of deltas will ever remove them.
     */
    @Test
    void rebuildsWhenVillageScopeChanged() {
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(25, ChronoUnit.HOURS)));
        existing.setVillageIdsHash("hash-of-999");
        existing.setLastFullRebuildAt(new Date());
        givenStoredRowForEachCollection(existing);
        givenDownstreamReturnsData("ep-1");

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));
        verify(helperService, never()).getFileFromS3(anyString());
    }

    @Test
    void rebuildsWhenRoleChanged() {
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(25, ChronoUnit.HOURS)));
        existing.setRoleName("ROLE_PROGRAM_ORGANIZER");
        existing.setLastFullRebuildAt(new Date());
        givenStoredRowForEachCollection(existing);
        givenDownstreamReturnsData("ep-1");

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));
    }

    @Test
    void rebuildsWhenTheRebuildIntervalHasElapsed() {
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(25, ChronoUnit.HOURS)));
        existing.setLastFullRebuildAt(Date.from(Instant.now().minus(8, ChronoUnit.DAYS)));
        givenStoredRowForEachCollection(existing);
        givenDownstreamReturnsData("ep-1");

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));
        verify(helperService, never()).getFileFromS3(anyString());
    }

    @Test
    void rebuildsWhenStoredPayloadCannotBeRead() {
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(25, ChronoUnit.HOURS)));
        existing.setLastFullRebuildAt(new Date());
        givenStoredRowForEachCollection(existing);
        when(helperService.isFileExistInS3(anyString())).thenReturn(true);
        byte[] corrupt = "not gzip".getBytes(StandardCharsets.UTF_8);
        when(helperService.getFileFromS3(anyString())).thenAnswer(invocation ->
                new FileDTO(new ByteArrayInputStream(corrupt), corrupt.length, invocation.getArgument(0)));
        givenDownstreamReturnsData("ep-1");

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));
        verify(helperService).uploadFileToS3(eq(S3_KEY), any(File.class));
    }

    @Test
    void skipsFileEntirelyWhenDeltaCannotChangeIt() {
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(25, ChronoUnit.HOURS)));
        existing.setLastFullRebuildAt(new Date());
        givenStoredRowForEachCollection(existing);
        givenStoredPayloadReadable("{\"households\":[]}");
        // Every collection absent: nothing to merge, and follow-ups untouched for this role.
        when(spiceServiceApiInterface.getHouseholdListV2(anyString(), any(), any())).thenReturn(null);
        when(spiceServiceApiInterface.getHouseholdMemberListV2(anyString(), any(), any())).thenReturn(null);
        when(spiceServiceApiInterface.getPregnancyInfoByVillagesV2(anyString(), any(), any())).thenReturn(null);
        when(spiceServiceApiInterface.getFollowUpListV2(anyString(), any(), any())).thenReturn(null);

        assertEquals(PreSyncOutcome.SKIPPED_NO_OP, offlineSyncService.refreshPreSyncFile(candidate()));

        verify(helperService, never()).uploadFileToS3(anyString(), any(File.class));
        ArgumentCaptor<PreSyncFile> captor = ArgumentCaptor.forClass(PreSyncFile.class);
        verify(preSyncFileRepository, atLeastOnce()).save(captor.capture());
        assertTrue(captor.getValue().getGeneratedAt().after(
                Date.from(Instant.now().minus(1, ChronoUnit.MINUTES))), "cursor advanced");
    }

    /**
     * The re-emitted-but-unchanged case, which is most nights for a user with open follow-ups: the
     * delta is not empty, but merging it changes nothing, so the file must not be rewritten.
     */
    @Test
    void skipsUploadWhenMergeProducesUnchangedContent() {
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(25, ChronoUnit.HOURS)));
        existing.setLastFullRebuildAt(new Date());
        givenStoredRowForEachCollection(existing);
        // Stored slices already hold exactly what the delta re-emits.
        givenStoredPayloadReadable("{\"households\":[{\"id\":\"hh-1\"}],"
                + "\"members\":[{\"id\":\"m-1\"}],"
                + "\"pregnancyInfos\":[{\"householdMemberId\":\"m-1\",\"pregnancyEpisodeId\":\"ep-1\"}],"
                + "\"followUps\":[{\"id\":1,\"isCompleted\":false}]}");
        givenDownstreamReturnsData("ep-1");

        assertEquals(PreSyncOutcome.SKIPPED_UNCHANGED, offlineSyncService.refreshPreSyncFile(candidate()));

        verify(helperService, never()).uploadFileToS3(anyString(), any(File.class));
        ArgumentCaptor<PreSyncFile> captor = ArgumentCaptor.forClass(PreSyncFile.class);
        verify(preSyncFileRepository, atLeastOnce()).save(captor.capture());
        assertTrue(captor.getAllValues().getLast().getGeneratedAt()
                .after(Date.from(Instant.now().minus(1, ChronoUnit.MINUTES))), "cursor still advanced");
    }

    @Test
    void recordsFailureAndLeavesPreviousFileInPlace() {
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(25, ChronoUnit.HOURS)));
        existing.setLastFullRebuildAt(new Date());
        givenStoredRowForEachCollection(existing);
        givenStoredPayloadReadable("{\"households\":[]}");
        when(spiceServiceApiInterface.getHouseholdListV2(anyString(), any(), any()))
                .thenThrow(new RuntimeException("spice-service unavailable"));
        when(spiceServiceApiInterface.getHouseholdMemberListV2(anyString(), any(), any()))
                .thenReturn(Collections.emptyList());
        when(spiceServiceApiInterface.getFollowUpListV2(anyString(), any(), any()))
                .thenReturn(Collections.emptyList());
        when(spiceServiceApiInterface.getMemberAssessmentHistory(anyString(), any(), any()))
                .thenReturn(Collections.emptyList());

        assertEquals(PreSyncOutcome.FAILED, offlineSyncService.refreshPreSyncFile(candidate()));

        ArgumentCaptor<PreSyncFile> captor = ArgumentCaptor.forClass(PreSyncFile.class);
        verify(preSyncFileRepository, atLeastOnce()).save(captor.capture());
        assertTrue(captor.getAllValues().stream()
                        .anyMatch(row -> Objects.nonNull(row.getErrorMessage())),
                "the failing slice records why it failed");
        assertTrue(captor.getAllValues().stream()
                        .allMatch(row -> Constants.SUCCESS.equals(row.getStatus())),
                "a good file from a previous run stays servable");
    }

    /**
     * A village-scoped first sync of member-assessment-history is served straight from its
     * snapshot file, exactly like the other slices - the upstream call is never made.
     */
    @Test
    void servesMemberAssessmentHistoryFirstSyncFromFile() {
        Date generatedAt = Date.from(Instant.now().minus(3, ChronoUnit.HOURS));
        byte[] storedBytes = gzip("[{\"householdMemberId\":\"m-1\"}]");
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(
                USERNAME, PreSyncCollection.MEMBER_ASSESSMENT_HISTORY.name()))
                .thenReturn(Optional.of(memberAssessmentHistoryFile(generatedAt)));
        when(helperService.isFileExistInS3(MEMBER_ASSESSMENT_HISTORY_KEY)).thenReturn(true);
        when(helperService.getFileFromS3(MEMBER_ASSESSMENT_HISTORY_KEY))
                .thenReturn(new FileDTO(new ByteArrayInputStream(storedBytes), storedBytes.length,
                        MEMBER_ASSESSMENT_HISTORY_KEY));

        SyncResponsePayload payload = fetchMemberAssessmentHistory(firstSyncRequest());

        assertTrue(payload.isAlreadyGzipped());
        assertArrayEqualsStream(storedBytes, payload.gzippedStream());
        verify(spiceServiceApiInterface, never()).getMemberAssessmentHistory(anyString(), any(), any());
    }

    /**
     * A member-scoped request wants one member's history, not the village snapshot, so it must be
     * assembled live even when a pre-generated village slice exists.
     */
    @Test
    void assemblesMemberAssessmentHistoryLiveForMemberScopedRequest() {
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        item.setHouseholdMemberId("m-1");
        when(spiceServiceApiInterface.getMemberAssessmentHistory(anyString(), any(), any()))
                .thenReturn(List.of(item));

        RequestDTO request = firstSyncRequest();
        request.setMemberId("m-1");
        SyncResponsePayload payload = fetchMemberAssessmentHistory(request);

        assertFalse(payload.isAlreadyGzipped());
        verify(helperService, never()).getFileFromS3(anyString());
    }

    /**
     * The nightly refresh rebuilds the member-assessment-history snapshot in full - there is no
     * delta to merge - and stores it under its own key.
     */
    @Test
    void rebuildsMemberAssessmentHistorySnapshotOnRefresh() {
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString()))
                .thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        item.setHouseholdMemberId("m-1");
        when(spiceServiceApiInterface.getMemberAssessmentHistory(anyString(), any(), any()))
                .thenReturn(List.of(item));

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));
        verify(helperService).uploadFileToS3(eq(MEMBER_ASSESSMENT_HISTORY_KEY), any(File.class));
    }

    // --- LAZY strategy (production default) ---------------------------------------------------
    // No proactive delta-merge: a file is served stale and only ever fully rebuilt when it is
    // missing, its owner's scope changed, or the rebuild interval elapsed. The client's follow-up
    // delta sync closes the freshness gap, so the run does no FHIR work for an up-to-date user.

    // ---- UHIS-3301: remote resync slice invalidation ------------------------------------------

    @Test
    void invalidatePreSyncFilesIsNoOpForNullOrEmptyList() {
        assertEquals(0, offlineSyncService.invalidatePreSyncFiles(null));
        assertEquals(0, offlineSyncService.invalidatePreSyncFiles(List.of()));

        verifyNoInteractions(preSyncFileRepository);
    }

    @Test
    void invalidatePreSyncFilesSoftDeletesOnlyTheGivenUsersAsCaller() {
        givenLoggedInUser();
        List<String> usernames = List.of(USERNAME, "other@example.org", USERNAME);
        when(preSyncFileRepository.softDeleteByUsernames(any(), any())).thenReturn(4);

        assertEquals(4, offlineSyncService.invalidatePreSyncFiles(usernames));

        verify(preSyncFileRepository).softDeleteByUsernames(List.of(USERNAME, "other@example.org"), USER_ID);
    }

    /**
     * A soft-deleted slice is invisible to the IsDeletedFalse lookup, so a first sync is assembled
     * live and the store revives the existing (deleted) row rather than inserting a duplicate that
     * would break the (username, collection) unique index.
     */
    @Test
    void firstSyncAfterInvalidationIsAssembledLiveAndRevivesTheDeletedRow() {
        PreSyncFile deleted = storedFile(Date.from(Instant.now().minus(6, ChronoUnit.HOURS)));
        deleted.setId(77L);
        deleted.setDeleted(true);
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString()))
                .thenReturn(Optional.empty());
        when(preSyncFileRepository.findByUsernameAndCollection(USERNAME, COLLECTION)).thenReturn(Optional.of(deleted));
        givenDownstreamReturnsData("ep-1");

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));

        ArgumentCaptor<PreSyncFile> captor = ArgumentCaptor.forClass(PreSyncFile.class);
        verify(preSyncFileRepository, atLeastOnce()).save(captor.capture());
        PreSyncFile revived = captor.getAllValues().stream()
                .filter(file -> COLLECTION.equals(file.getCollection())).reduce((first, last) -> last).orElseThrow();
        assertEquals(77L, revived.getId());
        assertFalse(revived.isDeleted());
        assertEquals(Constants.SUCCESS, revived.getStatus());
        assertNotNull(revived.getLastFullRebuildAt());
    }

    @Test
    void deletedSliceIsNotServedToAFirstSync() {
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString()))
                .thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");

        SyncResponsePayload payload = whenFetchingFirstSync();

        assertFalse(payload.isAlreadyGzipped());
        verify(helperService, never()).getFileFromS3(anyString());
    }

    @Test
    void fetchLogRecordsResyncTokenAndScopeInRequestData() {
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString()))
                .thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");
        RequestDTO request = firstSyncRequest();
        request.setResyncToken("1f0c8a2e-0000-4000-8000-000000000001");
        request.setResyncScope("MEMBERS");

        fetch(request);

        ArgumentCaptor<OfflineSyncLog> captor = ArgumentCaptor.forClass(OfflineSyncLog.class);
        verify(offlineSyncLogRepository, atLeastOnce()).save(captor.capture());
        java.util.Map<String, Object> requestData = captor.getAllValues().getFirst().getRequestData();
        assertEquals("1f0c8a2e-0000-4000-8000-000000000001", requestData.get("resyncToken"));
        assertEquals("MEMBERS", requestData.get("resyncScope"));
    }

    private void givenLazyStrategy() {
        ReflectionTestUtils.setField(offlineSyncService, "preSyncRefreshStrategy", "LAZY");
    }

    @Test
    void lazyRebuildsWhenNoFileExists() {
        givenLazyStrategy();
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString()))
                .thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        item.setHouseholdMemberId("m-1");
        when(spiceServiceApiInterface.getMemberAssessmentHistory(anyString(), any(), any()))
                .thenReturn(List.of(item));

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));
        verify(helperService, atLeastOnce()).uploadFileToS3(anyString(), any(File.class));
    }

    /**
     * The core of the lazy model: an up-to-date file is left untouched without reading it back or
     * calling any downstream to compute a delta - that saved FHIR work is the whole point.
     */
    @Test
    void lazySkipsFreshFileWithoutMergingOrReadingIt() {
        givenLazyStrategy();
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(10, ChronoUnit.DAYS)));
        existing.setLastFullRebuildAt(Date.from(Instant.now().minus(3, ChronoUnit.DAYS)));
        givenStoredRowForEachCollection(existing);

        assertEquals(PreSyncOutcome.SKIPPED_FRESH, offlineSyncService.refreshPreSyncFile(candidate()));
        verify(helperService, never()).getFileFromS3(anyString());
        verify(helperService, never()).uploadFileToS3(anyString(), any(File.class));
        verifyNoInteractions(spiceServiceApiInterface);
    }

    @Test
    void lazyRebuildsWhenVillageScopeChanged() {
        givenLazyStrategy();
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(2, ChronoUnit.HOURS)));
        existing.setVillageIdsHash("hash-of-999");
        existing.setLastFullRebuildAt(new Date());
        givenStoredRowForEachCollection(existing);
        givenDownstreamReturnsData("ep-1");
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        item.setHouseholdMemberId("m-1");
        when(spiceServiceApiInterface.getMemberAssessmentHistory(anyString(), any(), any()))
                .thenReturn(List.of(item));

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));
        // A full rebuild re-pulls from scratch; it never reads the old (wrong-scope) file to merge.
        verify(helperService, never()).getFileFromS3(anyString());
    }

    @Test
    void lazyRebuildsWhenRebuildIntervalElapsed() {
        givenLazyStrategy();
        PreSyncFile existing = storedFile(Date.from(Instant.now().minus(2, ChronoUnit.HOURS)));
        existing.setLastFullRebuildAt(Date.from(Instant.now().minus(8, ChronoUnit.DAYS)));
        givenStoredRowForEachCollection(existing);
        givenDownstreamReturnsData("ep-1");
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        item.setHouseholdMemberId("m-1");
        when(spiceServiceApiInterface.getMemberAssessmentHistory(anyString(), any(), any()))
                .thenReturn(List.of(item));

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));
    }

    /**
     * Villages can change between scheduled runs, and a time-based delta can never introduce a newly
     * assigned village's history, so a first sync whose scope no longer matches the stored file must
     * be assembled live rather than served the stale-scope file.
     */
    @Test
    void fallsBackToLiveAssemblyWhenPreGeneratedScopeChanged() {
        PreSyncFile stale = storedFile(new Date());
        stale.setVillageIdsHash("hash-of-999");
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(USERNAME, COLLECTION))
                .thenReturn(Optional.of(stale));
        when(helperService.isFileExistInS3(S3_KEY)).thenReturn(true);
        givenDownstreamReturnsData("ep-1");

        SyncResponsePayload payload = whenFetchingFirstSync();

        assertFalse(payload.isAlreadyGzipped());
        assertNotNull(payload.data());
        verify(helperService, never()).getFileFromS3(anyString());
    }

    // --- transient-failure retry (e.g. a fhirserver bounce mid-run) ---------------------------
    // A slice's downstream assembly is retried on a transient 5xx/connection failure before being
    // marked FAILED, so a brief downstream blip does not leave a user's file stale until the next
    // run. A non-transient (4xx) failure would fail identically on retry, so it fails fast.

    @Test
    void retriesTransientDownstreamFailureThenSucceeds() {
        givenLazyStrategy();
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString()))
                .thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");
        givenMemberAssessmentHistoryReturnsData();
        HouseholdDTO household = new HouseholdDTO();
        household.setId("hh-1");
        // First two attempts hit a 5xx (fhirserver bouncing); the third succeeds.
        when(spiceServiceApiInterface.getHouseholdListV2(anyString(), any(), any()))
                .thenThrow(transientServerError())
                .thenThrow(transientServerError())
                .thenReturn(List.of(household));

        assertEquals(PreSyncOutcome.REBUILT, offlineSyncService.refreshPreSyncFile(candidate()));
        verify(spiceServiceApiInterface, times(3)).getHouseholdListV2(anyString(), any(), any());
    }

    @Test
    void failsAfterExhaustingTransientRetries() {
        givenLazyStrategy();
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString()))
                .thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");
        givenMemberAssessmentHistoryReturnsData();
        when(spiceServiceApiInterface.getHouseholdListV2(anyString(), any(), any()))
                .thenThrow(transientServerError());

        assertEquals(PreSyncOutcome.FAILED, offlineSyncService.refreshPreSyncFile(candidate()));
        // maxAttempts=3: the slice is attempted three times before giving up.
        verify(spiceServiceApiInterface, times(3)).getHouseholdListV2(anyString(), any(), any());
    }

    @Test
    void doesNotRetryNonTransientDownstreamFailure() {
        givenLazyStrategy();
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(USERNAME), anyString()))
                .thenReturn(Optional.empty());
        givenDownstreamReturnsData("ep-1");
        givenMemberAssessmentHistoryReturnsData();
        // A 4xx is permanent - retrying would fail identically, so it must fail fast (one attempt).
        when(spiceServiceApiInterface.getHouseholdListV2(anyString(), any(), any()))
                .thenThrow(clientError());

        assertEquals(PreSyncOutcome.FAILED, offlineSyncService.refreshPreSyncFile(candidate()));
        verify(spiceServiceApiInterface, times(1)).getHouseholdListV2(anyString(), any(), any());
    }

    private void givenMemberAssessmentHistoryReturnsData() {
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        item.setHouseholdMemberId("m-1");
        when(spiceServiceApiInterface.getMemberAssessmentHistory(anyString(), any(), any()))
                .thenReturn(List.of(item));
    }

    // FeignException.status() is final and cannot be mocked, so build a real one carrying the status.
    private static FeignException transientServerError() {
        return feignException(500);
    }

    private static FeignException clientError() {
        return feignException(400);
    }

    private static FeignException feignException(int status) {
        Request request = Request.create(Request.HttpMethod.POST, "http://fhirmapper",
                Collections.emptyMap(), new byte[0], StandardCharsets.UTF_8, null);
        Response response = Response.builder()
                .status(status)
                .reason("error")
                .request(request)
                .headers(Collections.emptyMap())
                .build();
        return FeignException.errorStatus("PreSyncTest#assemble", response);
    }

    private SyncResponsePayload fetchMemberAssessmentHistory(RequestDTO request) {
        givenLoggedInUser();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn("mob");
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn("Bearer user-token");
            return offlineSyncService.getMemberAssessmentHistory(request);
        }
    }

    private PreSyncFile memberAssessmentHistoryFile(Date generatedAt) {
        PreSyncFile file = new PreSyncFile();
        file.setUsername(USERNAME);
        file.setCollection(PreSyncCollection.MEMBER_ASSESSMENT_HISTORY.name());
        file.setUserId(USER_ID);
        file.setCloudBucketKey(MEMBER_ASSESSMENT_HISTORY_KEY);
        file.setGeneratedAt(generatedAt);
        file.setVillageIdsHash("hash-of-11");
        file.setRoleName("SHASTIYA_KORMI");
        file.setAppType(Constants.COMMUNITY);
        file.setStatus(Constants.SUCCESS);
        return file;
    }

    private SyncResponsePayload whenFetchingFirstSync() {
        return fetch(firstSyncRequest());
    }

    private SyncResponsePayload fetch(RequestDTO request) {
        givenLoggedInUser();
        try (MockedStatic<CommonUtil> mockedCommonUtil = mockStatic(CommonUtil.class)) {
            mockedCommonUtil.when(CommonUtil::getClient).thenReturn("mob");
            mockedCommonUtil.when(CommonUtil::getAuthToken).thenReturn("Bearer user-token");
            return offlineSyncService.fetchSyncedHouseholds(request);
        }
    }

    private RequestDTO firstSyncRequest() {
        RequestDTO request = new RequestDTO();
        request.setVillageIds(List.of("11"));
        request.setUserId(USER_ID);
        request.setAppType(Constants.COMMUNITY);
        return request;
    }

    private PreSyncCandidate candidate() {
        return new PreSyncCandidate(USER_ID, USERNAME, List.of("11"), "SHASTIYA_KORMI", Constants.COMMUNITY);
    }

    private void givenLoggedInUser() {
        Role role = new Role();
        role.setName("SHASTIYA_KORMI");
        UserContextDTO userContext = new UserContextDTO();
        userContext.setId(USER_ID);
        userContext.setUsername(USERNAME);
        userContext.setIsJobUser(Boolean.FALSE);
        userContext.setRoles(List.of(role));
        UserContextHolder.setUserDto(userContext);
    }

    /**
     * Stubs the per-slice lookup so every collection gets its own copy of {@code template}.
     * Sharing one instance would let the first slice's cursor update change what the next slice
     * sees - each slice is independent state.
     */
    private void givenStoredRowForEachCollection(PreSyncFile template) {
        when(preSyncFileRepository.findByUsernameAndCollectionAndIsDeletedFalse(eq(template.getUsername()), anyString()))
                .thenAnswer(invocation -> Optional.of(copyForCollection(template, invocation.getArgument(1))));
    }

    private PreSyncFile copyForCollection(PreSyncFile template, String collection) {
        PreSyncFile copy = new PreSyncFile();
        copy.setUsername(template.getUsername());
        copy.setCollection(collection);
        copy.setUserId(template.getUserId());
        copy.setCloudBucketKey(template.getCloudBucketKey());
        copy.setGeneratedAt(template.getGeneratedAt());
        copy.setLastFullRebuildAt(template.getLastFullRebuildAt());
        copy.setVillageIdsHash(template.getVillageIdsHash());
        copy.setRoleName(template.getRoleName());
        copy.setAppType(template.getAppType());
        copy.setStatus(template.getStatus());
        copy.setErrorMessage(template.getErrorMessage());
        // member-assessment-history is a snapshot-only slice that always rebuilds when stale, which
        // would dominate the aggregate outcome the merge-focused scenarios here assert on. Keep it
        // fresh so it is skipped in those scenarios; its own rebuild/serve behavior has dedicated
        // tests below.
        if (PreSyncCollection.MEMBER_ASSESSMENT_HISTORY.name().equals(collection)) {
            copy.setGeneratedAt(new Date());
            copy.setStatus(Constants.SUCCESS);
        }
        return copy;
    }

    private void givenStoredFile(Date generatedAt) {
        givenStoredRowForEachCollection(storedFile(generatedAt));
    }

    private PreSyncFile storedFile(Date generatedAt) {
        PreSyncFile preSyncFile = new PreSyncFile();
        preSyncFile.setUsername(USERNAME);
        preSyncFile.setCollection(COLLECTION);
        preSyncFile.setUserId(USER_ID);
        preSyncFile.setCloudBucketKey(S3_KEY);
        preSyncFile.setGeneratedAt(generatedAt);
        preSyncFile.setVillageIdsHash("hash-of-11");
        preSyncFile.setRoleName("SHASTIYA_KORMI");
        preSyncFile.setAppType(Constants.COMMUNITY);
        preSyncFile.setStatus(Constants.SUCCESS);
        return preSyncFile;
    }

    private void givenStoredPayloadReadable(String json) {
        when(helperService.isFileExistInS3(anyString())).thenReturn(true);
        when(helperService.getFileFromS3(anyString())).thenAnswer(invocation -> {
            byte[] storedBytes = gzip(json);
            return new FileDTO(new ByteArrayInputStream(storedBytes), storedBytes.length,
                    invocation.getArgument(0));
        });
    }

    /**
     * Every slice returns something, so each of the four refreshes has real content to store -
     * a slice whose delta came back empty would be skipped rather than written.
     */
    private void givenDownstreamReturnsData(String episodeId) {
        HouseholdDTO household = new HouseholdDTO();
        household.setId("hh-1");
        HouseholdMemberDTO member = new HouseholdMemberDTO();
        member.setId("m-1");
        FollowUpDTO followUp = new FollowUpDTO();
        followUp.setId(1L);
        followUp.setIsCompleted(Boolean.FALSE);
        when(spiceServiceApiInterface.getHouseholdListV2(anyString(), any(), any())).thenReturn(List.of(household));
        when(spiceServiceApiInterface.getHouseholdMemberListV2(anyString(), any(), any())).thenReturn(List.of(member));
        when(spiceServiceApiInterface.getFollowUpListV2(anyString(), any(), any())).thenReturn(List.of(followUp));
        when(spiceServiceApiInterface.getMemberAssessmentHistory(anyString(), any(), any()))
                .thenReturn(Collections.emptyList());
        // Live pregnancy endpoint stub only — not part of file pre-sync generation.
        when(spiceServiceApiInterface.getPregnancyInfoByVillagesV2(anyString(), any(), any()))
                .thenReturn(List.of(pregnancyInfo(episodeId)));
    }

    private PregnancyInfo pregnancyInfo(String episodeId) {
        PregnancyInfo pregnancyInfo = new PregnancyInfo();
        pregnancyInfo.setHouseholdMemberId("m-1");
        pregnancyInfo.setPregnancyEpisodeId(episodeId);
        return pregnancyInfo;
    }

    private byte[] gzip(String content) {
        try {
            ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            try (GZIPOutputStream gzipOutputStream = new GZIPOutputStream(outputStream)) {
                gzipOutputStream.write(content.getBytes(StandardCharsets.UTF_8));
            }
            return outputStream.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private void assertArrayEqualsStream(byte[] expected, InputStream actual) {
        try {
            assertEquals(new String(expected, StandardCharsets.ISO_8859_1),
                    new String(actual.readAllBytes(), StandardCharsets.ISO_8859_1));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

}
