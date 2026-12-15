package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.doThrow;

import java.util.Date;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Pageable;
import org.springframework.test.util.ReflectionTestUtils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryRequest;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryResult;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.ParentRowProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.UserSummaryProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.FailedSyncProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncOutboxService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.FailedSyncServiceImpl;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;
import com.mdtlabs.coreplatform.offlineservice.reliability.RabbitMqReliabilityProperties;
import org.junit.jupiter.api.AfterEach;
import org.slf4j.MDC;
import com.mdtlabs.coreplatform.commonservice.common.logger.MdcFilter;

@ExtendWith(MockitoExtension.class)
class FailedSyncServiceImplTest {

    @Mock
    private OfflineSyncRepository repository;

    @Mock
    private UserRepository userRepository;

    @Mock
    private ProducerService producerService;

    private FailedSyncServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new FailedSyncServiceImpl(repository, userRepository, producerService, new ObjectMapper());
        ReflectionTestUtils.setField(service, "requestQueueURL", "queue");
        ReflectionTestUtils.setField(service, "stuckMinutes", 60);
        // UHIS-3190 on; the feature-off tests below switch it off.
        service.setReliability(reliability(true));
    }

    private static RabbitMqReliabilityProperties reliability(boolean enabled) {
        RabbitMqReliabilityProperties properties = new RabbitMqReliabilityProperties();
        properties.setEnabled(enabled);
        return properties;
    }

    private OfflineSync row(Long id, String type, String error) {
        OfflineSync row = new OfflineSync();
        row.setId(id);
        row.setType(type);
        row.setStatus(Constants.FAILED);
        row.setErrorMessage(error);
        row.setRequestId("req-1");
        row.setTxnId("txn-0");
        row.setRequestData(Map.of(Constants.TXN_ID, "txn-0",
                Constants.ENCOUNTER, Map.of(Constants.MEMBER_ID, "m-1")));
        return row;
    }

    private FailedSyncProjection projection(Long id, String type, String error) {
        FailedSyncProjection p = org.mockito.Mockito.mock(FailedSyncProjection.class);
        org.mockito.Mockito.lenient().when(p.getId()).thenReturn(id);
        org.mockito.Mockito.lenient().when(p.getType()).thenReturn(type);
        org.mockito.Mockito.lenient().when(p.getStatus()).thenReturn(Constants.FAILED);
        org.mockito.Mockito.lenient().when(p.getRequestId()).thenReturn("req-1");
        org.mockito.Mockito.lenient().when(p.getErrorMessage()).thenReturn(error);
        org.mockito.Mockito.lenient().when(p.getCreatedBy()).thenReturn(75L);
        org.mockito.Mockito.lenient().when(p.getRetryAttempts()).thenReturn(3);
        org.mockito.Mockito.lenient().when(p.getManualRetryCount()).thenReturn(0);
        return p;
    }

    private static final String MIGRATION_DEVICE = "b1e0c790-b228-4b38-b2ea-7316f69d11c3";
    private static final String FIELD_DEVICE = "9f31c4aa-1111-4d2b-9c77-0bb4f2d2a501";

    /**
     * UHIS-3069: a replay runs as whichever admin clicked retry on the Failed Sync screen, so the
     * queue is decided from the row's own deviceId rather than from the caller.
     */
    @Test
    void migrationRowIsReplayedOnTheMigrationQueue() {
        when(producerService.isMigrationDevice(MIGRATION_DEVICE)).thenReturn(true);

        assertTrue(retryAndCaptureLane(MIGRATION_DEVICE));
    }

    @Test
    void fieldRowIsReplayedOnTheFieldQueue() {
        when(producerService.isMigrationDevice(FIELD_DEVICE)).thenReturn(false);

        assertFalse(retryAndCaptureLane(FIELD_DEVICE));
    }

    /** A row with no deviceId at all stays on the field queue, which is the pre-UHIS-3069 behaviour. */
    @Test
    void rowWithoutDeviceIdIsReplayedOnTheFieldQueue() {
        assertFalse(retryAndCaptureLane(null));
    }

    /** Replays row 1 carrying {@code deviceId} and returns the lane the producer was asked for. */
    private boolean retryAndCaptureLane(String deviceId) {
        OfflineSync row = row(1L, Constants.HOUSEHOLD, "Connection refused");
        row.setDeviceId(deviceId);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row);
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS),
                any(Date.class), nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        ArgumentCaptor<Boolean> migration = ArgumentCaptor.forClass(Boolean.class);
        verify(producerService).sendMessage(anyString(), anyString(), any(), eq("queue"), migration.capture());
        return migration.getValue();
    }

    @Test
    void householdIsQueuedWithItsOwnIdAsTraceId() {
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row(1L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        ArgumentCaptor<Map<String, Object>> attrs = ArgumentCaptor.forClass(Map.class);
        verify(producerService).sendMessage(anyString(), anyString(), attrs.capture(), eq("queue"), anyBoolean());
        assertEquals("1", attrs.getValue().get(Constants.FIELD_TRACE_ID));
        // A Household is replayed under its own id; it is not a child replay.
        assertNull(attrs.getValue().get(Constants.FIELD_CHILD_REPLAY));
    }

    /**
     * The id written to updated_by is the person who clicked retry. The job that later marks the row Success
     * keeps that id, which is what the recovered listing joins back to a username.
     */
    @Test
    void retryRecordsTheCallerAsUpdatedBy() {
        UserContextDTO user = new UserContextDTO();
        user.setId(88L);
        user.setUsername("admin.user");
        UserContextHolder.setUserDto(user);
        try {
            when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row(1L, Constants.HOUSEHOLD, "Connection refused"));
            when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                    eq(88L))).thenReturn(1);

            List<FailedSyncRetryResult> results = service.retry(
                    new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

            assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
            verify(repository).claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                    eq(88L));
        } finally {
            UserContextHolder.clear();
        }
    }

    @Test
    void assessmentIsReplayedThroughItsParent() {
        ParentRowProjection parent = org.mockito.Mockito.mock(ParentRowProjection.class);
        when(parent.getRequestId()).thenReturn("req-1");
        when(parent.getId()).thenReturn(99L);
        when(repository.findByIdAndIsDeletedFalse(2L)).thenReturn(row(2L, Constants.ASSESSMENT, "Read timed out"));
        when(repository.findParentsByRequestId(eq(Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP), anyList()))
                .thenReturn(List.of(parent));
        when(repository.claimForRetry(eq(2L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class))).thenReturn(1);

        service.retry(new FailedSyncRetryRequest(List.of(2L), false, false, false, null, null, null));

        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, Object>> attrs = ArgumentCaptor.forClass(Map.class);
        verify(producerService).sendMessage(body.capture(), anyString(), attrs.capture(), eq("queue"), anyBoolean());
        assertEquals("99", attrs.getValue().get(Constants.FIELD_TRACE_ID));
        // Marked, so the consumer processes the child although its parent already finished (I-1).
        assertEquals("true", attrs.getValue().get(Constants.FIELD_CHILD_REPLAY));
        assertTrue(body.getValue().contains("householdMemberId") && body.getValue().contains("m-1"));
    }

    private OfflineSync memberRow(Long id, String error) {
        OfflineSync row = row(id, Constants.HOUSEHOLD_MEMBER, error);
        row.setRequestData(Map.of(Constants.TXN_ID, "txn-1", "name", "Amara"));
        return row;
    }

    private ParentRowProjection parent(Long id) {
        ParentRowProjection parent = org.mockito.Mockito.mock(ParentRowProjection.class);
        when(parent.getRequestId()).thenReturn("req-1");
        when(parent.getId()).thenReturn(id);
        return parent;
    }

    @Test
    void householdMemberIsReplayedThroughItsHouseholdMemberMapParent() {
        OfflineSync parentRow = row(99L, Constants.HOUSEHOLD_MEMBER_MAP, null);
        parentRow.setRequestData(Map.of("householdId", "hh-7"));
        when(repository.findByIdAndIsDeletedFalse(50L)).thenReturn(memberRow(50L, "Read timed out"));
        when(repository.findByIdAndIsDeletedFalse(99L)).thenReturn(parentRow);
        List<ParentRowProjection> parents = List.of(parent(99L));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(parents);
        when(repository.claimForRetry(eq(50L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class)))
                .thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(50L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, Object>> attrs = ArgumentCaptor.forClass(Map.class);
        verify(producerService).sendMessage(body.capture(), anyString(), attrs.capture(), eq("queue"), anyBoolean());
        // Queued under the parent's id, because the consumer has no case for HouseholdMember.
        assertEquals("99", attrs.getValue().get(Constants.FIELD_TRACE_ID));
        // Marked, so the consumer processes the child although its parent already finished (I-1).
        assertEquals("true", attrs.getValue().get(Constants.FIELD_CHILD_REPLAY));
        // The parent envelope is preserved and carries only this one member. The payload is a JSON string
        // nested inside the ConsumerData envelope, so its own quotes come through escaped.
        assertTrue(body.getValue().contains("\\\"householdId\\\":\\\"hh-7\\\""));
        assertTrue(body.getValue().contains("householdMembers") && body.getValue().contains("Amara"));
    }

    @Test
    void householdMemberWithoutParentIsSkipped() {
        when(repository.findByIdAndIsDeletedFalse(51L)).thenReturn(memberRow(51L, "Read timed out"));
        when(repository.findParentsByRequestId(anyString(), anyList())).thenReturn(List.of());

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(51L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(0).outcome());
        verify(repository, never()).claimForRetry(any(), anyString(), anyString(), any(), any());
    }

    @Test
    void householdMemberWithoutTxnIdGetsOneAssignedThenIsReplayed() {
        OfflineSync noTxn = row(52L, Constants.HOUSEHOLD_MEMBER, "Read timed out");
        noTxn.setTxnId(null);
        noTxn.setRequestData(Map.of("name", "Amara"));
        OfflineSync parentRow = row(99L, Constants.HOUSEHOLD_MEMBER_MAP, null);
        parentRow.setRequestData(Map.of("householdId", "hh-7"));
        when(repository.findByIdAndIsDeletedFalse(52L)).thenReturn(noTxn);
        when(repository.findByIdAndIsDeletedFalse(99L)).thenReturn(parentRow);
        List<ParentRowProjection> parents = List.of(parent(99L));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(parents);
        when(repository.claimForRetry(eq(52L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class)))
                .thenReturn(1);
        when(repository.assignTxnId(eq(52L), anyString(), eq(Constants.IN_PROGRESS))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(52L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        ArgumentCaptor<String> txn = ArgumentCaptor.forClass(String.class);
        verify(repository).assignTxnId(eq(52L), txn.capture(), eq(Constants.IN_PROGRESS));
        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        verify(producerService).sendMessage(body.capture(), anyString(), any(), eq("queue"), anyBoolean());
        // The same txnId that was stamped on the row is carried in the replayed member.
        assertTrue(body.getValue().contains(txn.getValue()));
    }

    @Test
    void assessmentWithoutTxnIdGetsOneAssignedThenIsReplayedThroughItsParent() {
        OfflineSync assessment = row(60L, Constants.ASSESSMENT, "Read timed out");
        assessment.setTxnId(null);
        assessment.setRequestData(Map.of(Constants.ENCOUNTER, Map.of(Constants.MEMBER_ID, "m-1")));
        when(repository.findByIdAndIsDeletedFalse(60L)).thenReturn(assessment);
        List<ParentRowProjection> parents = List.of(parent(98L));
        when(repository.findParentsByRequestId(eq(Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP), anyList()))
                .thenReturn(parents);
        when(repository.claimForRetry(eq(60L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class)))
                .thenReturn(1);
        when(repository.assignTxnId(eq(60L), anyString(), eq(Constants.IN_PROGRESS))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(60L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        ArgumentCaptor<String> txn = ArgumentCaptor.forClass(String.class);
        verify(repository).assignTxnId(eq(60L), txn.capture(), eq(Constants.IN_PROGRESS));
        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, Object>> attrs = ArgumentCaptor.forClass(Map.class);
        verify(producerService).sendMessage(body.capture(), anyString(), attrs.capture(), eq("queue"), anyBoolean());
        assertEquals("98", attrs.getValue().get(Constants.FIELD_TRACE_ID));
        assertTrue(body.getValue().contains(txn.getValue()));
    }

    @Test
    void householdWithoutTxnIdIsReplayedWithoutAssigningOne() {
        OfflineSync household = row(61L, Constants.HOUSEHOLD, "Connection refused");
        household.setTxnId(null);
        household.setRequestData(Map.of("name", "x"));
        when(repository.findByIdAndIsDeletedFalse(61L)).thenReturn(household);
        when(repository.claimForRetry(eq(61L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class)))
                .thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(61L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        verify(repository, never()).assignTxnId(any(), anyString(), anyString());
    }

    @Test
    void rowWithNullColumnButARequestDataTxnIdGetsItsOwn() {
        OfflineSync rejected = row(70L, Constants.HOUSEHOLD_MEMBER, "Read timed out");
        rejected.setTxnId(null);
        rejected.setRequestData(Map.of(Constants.TXN_ID, "borrowed-txn", "name", "Amara"));
        OfflineSync parentRow = row(99L, Constants.HOUSEHOLD_MEMBER_MAP, null);
        parentRow.setRequestData(Map.of("householdId", "hh-7"));
        when(repository.findByIdAndIsDeletedFalse(70L)).thenReturn(rejected);
        when(repository.findByIdAndIsDeletedFalse(99L)).thenReturn(parentRow);
        List<ParentRowProjection> parents = List.of(parent(99L));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(parents);
        when(repository.claimForRetry(eq(70L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class)))
                .thenReturn(1);
        when(repository.assignTxnId(eq(70L), anyString(), eq(Constants.IN_PROGRESS))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(70L), true, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        ArgumentCaptor<String> txn = ArgumentCaptor.forClass(String.class);
        verify(repository).assignTxnId(eq(70L), txn.capture(), eq(Constants.IN_PROGRESS));
        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        verify(producerService).sendMessage(body.capture(), anyString(), any(), eq("queue"), anyBoolean());
        // The borrowed txnId must not be replayed: it would overwrite the accepted item's row.
        assertTrue(!body.getValue().contains("borrowed-txn"));
        assertTrue(body.getValue().contains(txn.getValue()));
    }

    @Test
    void exceptionWhileStampingReleasesTheClaim() {
        OfflineSync noTxn = row(71L, Constants.HOUSEHOLD_MEMBER, "Read timed out");
        noTxn.setTxnId(null);
        noTxn.setRequestData(Map.of("name", "Amara"));
        OfflineSync parentRow = row(99L, Constants.HOUSEHOLD_MEMBER_MAP, null);
        parentRow.setRequestData(Map.of("householdId", "hh-7"));
        when(repository.findByIdAndIsDeletedFalse(71L)).thenReturn(noTxn);
        when(repository.findByIdAndIsDeletedFalse(99L)).thenReturn(parentRow);
        List<ParentRowProjection> parents = List.of(parent(99L));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(parents);
        when(repository.claimForRetry(eq(71L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class)))
                .thenReturn(1);
        when(repository.assignTxnId(eq(71L), anyString(), eq(Constants.IN_PROGRESS)))
                .thenThrow(new IllegalStateException("db down"));

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(71L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.ERROR, results.get(0).outcome());
        verify(repository).releaseClaim(eq(71L), eq(Constants.IN_PROGRESS), eq(Constants.FAILED), any(Date.class));
        verify(producerService, never()).sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());
    }

    @Test
    void stuckInProgressRowWithoutTxnIdIsSkippedAndNotClaimed() {
        OfflineSync stuck = row(72L, Constants.HOUSEHOLD_MEMBER, null);
        stuck.setStatus(Constants.IN_PROGRESS);
        stuck.setUpdatedAt(new Date(System.currentTimeMillis() - 2 * 3600 * 1000L));
        stuck.setTxnId(null);
        stuck.setRequestData(Map.of("name", "Amara"));
        when(repository.findByIdAndIsDeletedFalse(72L)).thenReturn(stuck);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(72L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(0).outcome());
        verify(repository, never()).claimForRetry(any(), anyString(), anyString(), any(), any());
        verify(repository, never()).assignTxnId(any(), anyString(), anyString());
    }

    @Test
    void memberWithoutTxnIdButWithParentIsListedAsRetryable() {
        FailedSyncProjection member = projection(73L, Constants.HOUSEHOLD_MEMBER, "Connection refused");
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(List.of(member));
        List<ParentRowProjection> parents = List.of(parent(99L));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(parents);

        List<FailedSyncDTO> list = service.listFailed(90, null, null, null, 200).getData();

        assertEquals(99L, list.get(0).parentId());
        assertEquals(true, list.get(0).retryable());
    }

    @Test
    void failureToAssignTxnIdReleasesTheClaimAndSendsNothing() {
        OfflineSync noTxn = row(53L, Constants.HOUSEHOLD_MEMBER, "Read timed out");
        noTxn.setTxnId(null);
        noTxn.setRequestData(Map.of("name", "Amara"));
        OfflineSync parentRow = row(99L, Constants.HOUSEHOLD_MEMBER_MAP, null);
        parentRow.setRequestData(Map.of("householdId", "hh-7"));
        when(repository.findByIdAndIsDeletedFalse(53L)).thenReturn(noTxn);
        when(repository.findByIdAndIsDeletedFalse(99L)).thenReturn(parentRow);
        List<ParentRowProjection> parents = List.of(parent(99L));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(parents);
        when(repository.claimForRetry(eq(53L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class)))
                .thenReturn(1);
        when(repository.assignTxnId(eq(53L), anyString(), eq(Constants.IN_PROGRESS))).thenReturn(0);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(53L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.ERROR, results.get(0).outcome());
        verify(repository).releaseClaim(eq(53L), eq(Constants.IN_PROGRESS), eq(Constants.FAILED), any(Date.class));
        verify(producerService, never()).sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());
    }

    @Test
    void householdMemberRowsAreListed() {
        FailedSyncProjection member = projection(53L, Constants.HOUSEHOLD_MEMBER, "Connection refused");
        when(member.getTxnId()).thenReturn("txn-1");
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(List.of(member));
        List<ParentRowProjection> parents = List.of(parent(99L));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(parents);

        FailedSyncDTO dto = service.listFailed(90, null, null, null, 200).getData().get(0);

        assertEquals(Constants.HOUSEHOLD_MEMBER, dto.type());
        assertEquals(99L, dto.parentId());
        assertTrue(dto.retryable());
    }

    @Test
    void householdMemberWithoutParentOrTxnIdIsListedButNotRetryable() {
        FailedSyncProjection orphan = projection(54L, Constants.HOUSEHOLD_MEMBER, "Connection refused");
        when(orphan.getTxnId()).thenReturn("txn-1");
        FailedSyncProjection noTxn = projection(55L, Constants.HOUSEHOLD_MEMBER, "Connection refused");
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(List.of(orphan, noTxn));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(List.of());

        List<FailedSyncDTO> list = service.listFailed(90, null, null, null, 200).getData();

        assertEquals(2, list.size());
        assertEquals(null, list.get(0).parentId());
        assertEquals(false, list.get(0).retryable());
        assertEquals(false, list.get(1).retryable());
    }

    @Test
    void assessmentAndMemberInOneRequestGetTheirOwnParents() {
        FailedSyncProjection assessment = projection(60L, Constants.ASSESSMENT, "Connection refused");
        FailedSyncProjection member = projection(61L, Constants.HOUSEHOLD_MEMBER, "Connection refused");
        when(member.getTxnId()).thenReturn("txn-1");
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(List.of(assessment, member));
        List<ParentRowProjection> assessmentParents = List.of(parent(90L));
        List<ParentRowProjection> memberParents = List.of(parent(91L));
        when(repository.findParentsByRequestId(eq(Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP), anyList()))
                .thenReturn(assessmentParents);
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList()))
                .thenReturn(memberParents);

        List<FailedSyncDTO> list = service.listFailed(90, null, null, null, 200).getData();

        // Same request_id, two different parent rows - the mapping must be per row, not per request.
        assertEquals(90L, list.get(0).parentId());
        assertEquals(91L, list.get(1).parentId());
    }

    @Test
    void typeFilterStillNarrowsToOneType() {
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(List.of());

        service.listFailed(90, Constants.HOUSEHOLD_MEMBER, null, null, 200);

        ArgumentCaptor<List<String>> types = ArgumentCaptor.forClass(List.class);
        verify(repository).findFailedSummaries(anyString(), anyString(), any(Date.class), any(Date.class),
                types.capture(), any(Pageable.class));
        assertEquals(List.of(Constants.HOUSEHOLD_MEMBER), types.getValue());
    }

    @Test
    void assessmentWithoutParentIsSkipped() {
        when(repository.findByIdAndIsDeletedFalse(2L)).thenReturn(row(2L, Constants.ASSESSMENT, "Read timed out"));
        when(repository.findParentsByRequestId(anyString(), anyList())).thenReturn(List.of());

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(2L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(0).outcome());
        verify(repository, never()).claimForRetry(any(), anyString(), anyString(), any(), any());
    }

    @Test
    void rowThatIsNotFailedOrHasFhirIdIsSkipped() {
        OfflineSync done = row(3L, Constants.HOUSEHOLD, null);
        done.setStatus(Constants.IN_PROGRESS);
        OfflineSync withFhir = row(4L, Constants.HOUSEHOLD, null);
        withFhir.setFhirId("abc");
        when(repository.findByIdAndIsDeletedFalse(3L)).thenReturn(done);
        when(repository.findByIdAndIsDeletedFalse(4L)).thenReturn(withFhir);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(3L, 4L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(0).outcome());
        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(1).outcome());
        verify(producerService, never()).sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());
    }

    @Test
    void deterministicNeedsForce() {
        when(repository.findByIdAndIsDeletedFalse(5L)).thenReturn(row(5L, Constants.HOUSEHOLD, "HAPI-0389 bad"));

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(5L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(0).outcome());
    }

    @Test
    void duplicateIsSkippedEvenWithForceAndNeverClaimed() {
        when(repository.findByIdAndIsDeletedFalse(8L)).thenReturn(row(8L, Constants.HOUSEHOLD,
                "Duplicate txnId txn-1 within request; already used by Household referenceId=65"));
        when(repository.findByIdAndIsDeletedFalse(9L)).thenReturn(row(9L, Constants.HOUSEHOLD_MEMBER,
                "Household rejected: Duplicate txnId txn-1 within request; already used by Household referenceId=65"));

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(8L, 9L), true, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(0).outcome());
        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(1).outcome());
        verify(repository, never()).claimForRetry(any(), anyString(), anyString(), any(Date.class), nullable(Long.class));
        verify(producerService, never()).sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());
    }

    @Test
    void lostClaimIsSkippedAndNothingPublished() {
        when(repository.findByIdAndIsDeletedFalse(6L)).thenReturn(row(6L, Constants.HOUSEHOLD, null));
        when(repository.claimForRetry(eq(6L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class))).thenReturn(0);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(6L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(0).outcome());
        verify(producerService, never()).sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());
    }

    @Test
    void publishFailureReleasesTheClaim() {
        when(repository.findByIdAndIsDeletedFalse(7L)).thenReturn(row(7L, Constants.HOUSEHOLD, null));
        when(repository.claimForRetry(eq(7L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class))).thenReturn(1);
        doThrow(new IllegalStateException("broker down")).when(producerService)
                .sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(7L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.ERROR, results.get(0).outcome());
        verify(repository).releaseClaim(eq(7L), eq(Constants.IN_PROGRESS), eq(Constants.FAILED), any(Date.class));
    }

    @Test
    void autoModePicksOnlyTransientUnlessFlagsSet() {
        List<FailedSyncProjection> rows = List.of(projection(10L, Constants.HOUSEHOLD, "Connection refused"),
                projection(11L, Constants.HOUSEHOLD, ""),
                projection(12L, Constants.HOUSEHOLD, "HAPI-1 x"),
                projection(13L, Constants.HOUSEHOLD, "weird"));
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), any(Date.class), anyList(), any(Pageable.class)))
                .thenReturn(rows);
        when(repository.findByIdAndIsDeletedFalse(10L)).thenReturn(row(10L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(10L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(null);

        assertEquals(1, results.size());
        assertEquals(10L, results.get(0).id());
    }

    @Test
    void bulkRetryWithoutIdsScansOnlyTheGivenUserWhenSpiceUserIdIsSet() {
        List<FailedSyncProjection> rows = List.of(projection(10L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.findFailedSummariesByUser(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), eq(99L), any(Pageable.class))).thenReturn(rows);
        when(repository.findByIdAndIsDeletedFalse(10L)).thenReturn(row(10L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(10L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(null, false, false, false, null, null, 99L));

        assertEquals(1, results.size());
        assertEquals(10L, results.get(0).id());
        verify(repository, never()).findFailedSummaries(any(), any(), any(), any(), anyList(), any());
    }

    @Test
    void explicitIdsRetryEvenWhenSpiceUserIdIsSet() {
        when(repository.findByIdAndIsDeletedFalse(10L)).thenReturn(row(10L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(10L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(10L), false, false, false, null, null, 99L));

        assertEquals(1, results.size());
        assertEquals(10L, results.get(0).id());
        verify(repository, never()).findFailedSummaries(any(), any(), any(), any(), anyList(), any());
        verify(repository, never()).findFailedSummariesByUser(any(), any(), any(), any(), anyList(), any(), any());
    }

    @Test
    void autoModeNeverPicksDuplicatesWhateverTheFlags() {
        List<FailedSyncProjection> rows = List.of(
                projection(14L, Constants.HOUSEHOLD, "Duplicate txnId t within request; already used by x"),
                projection(15L, Constants.HOUSEHOLD_MEMBER, "Household rejected: Duplicate txnId t within request"));
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), any(Date.class), anyList(), any(Pageable.class)))
                .thenReturn(rows);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(null, true, true, true, null, null, null));

        assertTrue(results.isEmpty());
        verify(repository, never()).findByIdAndIsDeletedFalse(any());
    }

    @Test
    void listMarksOnlyTransientReplayableRowsRetryable() {
        List<FailedSyncProjection> rows = List.of(projection(20L, Constants.HOUSEHOLD, "Connection refused"),
                projection(21L, Constants.HOUSEHOLD, "HAPI-9 x"),
                projection(22L, Constants.HOUSEHOLD, "Duplicate txnId t within request; already used by x"));
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), any(Date.class), anyList(), any(Pageable.class)))
                .thenReturn(rows);

        List<FailedSyncDTO> list = service.listFailed(null, null, null, null, null).getData();

        assertTrue(list.get(0).retryable());
        assertEquals(false, list.get(1).retryable());
        assertEquals("DETERMINISTIC", list.get(1).category());
        assertEquals(false, list.get(2).retryable());
        assertEquals("DUPLICATE", list.get(2).category());
    }

    @Test
    void listCarriesUsernameAndRolesOfTheSyncingUser() {
        List<FailedSyncProjection> rows = List.of(projection(30L, Constants.HOUSEHOLD, "Connection refused"));
        UserSummaryProjection user = org.mockito.Mockito.mock(UserSummaryProjection.class);
        when(user.getUserId()).thenReturn(75L);
        when(user.getUsername()).thenReturn("sk.user");
        when(user.getRoles()).thenReturn("ROLE_SK,ROLE_PO");
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), any(Date.class), anyList(), any(Pageable.class)))
                .thenReturn(rows);
        when(userRepository.findUserSummaries(anyCollection())).thenReturn(List.of(user));

        FailedSyncDTO dto = service.listFailed(null, null, null, null, null).getData().get(0);

        assertEquals(75L, dto.createdBy());
        assertEquals("sk.user", dto.createdByUsername());
        assertEquals(List.of("ROLE_SK", "ROLE_PO"), dto.createdByRoles());
    }

    /**
     * The listing has to carry both counters side by side: retryAttempts says how much automatic budget the
     * current cycle has used, manualRetryCount says how many times somebody has already retried this row by
     * hand - which is what tells an admin a further click is unlikely to help.
     */
    @Test
    void listCarriesManualRetryCountAlongsideRetryAttempts() {
        FailedSyncProjection retriedTwice = projection(32L, Constants.HOUSEHOLD, "Connection refused");
        org.mockito.Mockito.when(retriedTwice.getManualRetryCount()).thenReturn(2);
        FailedSyncProjection neverRetried = projection(33L, Constants.HOUSEHOLD, "Connection refused");
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), any(Date.class), anyList(), any(Pageable.class)))
                .thenReturn(List.of(retriedTwice, neverRetried));

        List<FailedSyncDTO> list = service.listFailed(null, null, null, null, null).getData();

        assertEquals(2, list.get(0).manualRetryCount());
        assertEquals(3, list.get(0).retryAttempts());
        assertEquals(0, list.get(1).manualRetryCount());
    }

    @Test
    void listHandlesUnknownUser() {
        List<FailedSyncProjection> rows = List.of(projection(31L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), any(Date.class), anyList(), any(Pageable.class)))
                .thenReturn(rows);
        when(userRepository.findUserSummaries(anyCollection())).thenReturn(List.of());

        FailedSyncDTO dto = service.listFailed(null, null, null, null, null).getData().get(0);

        assertEquals(null, dto.createdByUsername());
        assertTrue(dto.createdByRoles().isEmpty());
    }

    @Test
    void stuckInProgressRowIsListedAsStuckAndNotAutoRetryable() {
        FailedSyncProjection stuck = projection(40L, Constants.HOUSEHOLD, null);
        when(stuck.getStatus()).thenReturn(Constants.IN_PROGRESS);
        List<FailedSyncProjection> rows = List.of(stuck);
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(rows);

        FailedSyncDTO dto = service.listFailed(null, null, null, null, null).getData().get(0);

        assertEquals("STUCK", dto.category());
        assertEquals(Constants.IN_PROGRESS, dto.status());
        assertEquals(false, dto.retryable());
    }

    @Test
    void stuckInProgressRowIsRetriedAndFreshOneIsNot() {
        OfflineSync stuck = row(41L, Constants.HOUSEHOLD, null);
        stuck.setStatus(Constants.IN_PROGRESS);
        stuck.setUpdatedAt(new Date(System.currentTimeMillis() - 2 * 3600 * 1000L));
        OfflineSync fresh = row(42L, Constants.HOUSEHOLD, null);
        fresh.setStatus(Constants.IN_PROGRESS);
        fresh.setUpdatedAt(new Date());
        when(repository.findByIdAndIsDeletedFalse(41L)).thenReturn(stuck);
        when(repository.findByIdAndIsDeletedFalse(42L)).thenReturn(fresh);
        when(repository.claimForRetry(eq(41L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class)))
                .thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(41L, 42L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        assertEquals(FailedSyncRetryResult.SKIPPED, results.get(1).outcome());
    }

    @Test
    void unfilteredListAsksTheDatabaseForThePageAndTheExactTotal() {
        List<FailedSyncProjection> rows = List.of(projection(50L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.countFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList())).thenReturn(1840L);
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(rows);

        ResponseListDTO<FailedSyncDTO> result = service.listFailed(null, null, null, 100, 50);

        assertEquals(1840L, result.getTotalCount());
        assertEquals(1, result.getData().size());
        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(repository).findFailedSummaries(anyString(), anyString(), any(Date.class), any(Date.class), anyList(),
                pageable.capture());
        assertEquals(100L, pageable.getValue().getOffset());
        assertEquals(50, pageable.getValue().getPageSize());
    }

    @Test
    void countAndPageAreTakenOverTheSameWindow() {
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(List.of());

        service.listFailed(null, null, null, null, null);

        ArgumentCaptor<Date> countStuck = ArgumentCaptor.forClass(Date.class);
        ArgumentCaptor<Date> countSince = ArgumentCaptor.forClass(Date.class);
        ArgumentCaptor<Date> pageStuck = ArgumentCaptor.forClass(Date.class);
        ArgumentCaptor<Date> pageSince = ArgumentCaptor.forClass(Date.class);
        verify(repository).countFailedSummaries(anyString(), anyString(), countStuck.capture(), countSince.capture(),
                anyList());
        verify(repository).findFailedSummaries(anyString(), anyString(), pageStuck.capture(), pageSince.capture(),
                anyList(), any(Pageable.class));
        assertEquals(countStuck.getValue(), pageStuck.getValue());
        assertEquals(countSince.getValue(), pageSince.getValue());
    }

    @Test
    void categoryFilteredPageIsFullAndItsTotalCountsOnlyThatCategory() {
        List<FailedSyncProjection> rows = List.of(projection(60L, Constants.HOUSEHOLD, "Connection refused"),
                projection(61L, Constants.HOUSEHOLD, "HAPI-9 x"),
                projection(62L, Constants.HOUSEHOLD, "Read timed out"),
                projection(63L, Constants.HOUSEHOLD, "HAPI-3 x"),
                projection(64L, Constants.HOUSEHOLD, "Connection reset"));
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(rows);

        ResponseListDTO<FailedSyncDTO> first = service.listFailed(null, null, "TRANSIENT", 0, 2);

        assertEquals(3L, first.getTotalCount());
        assertEquals(List.of(60L, 62L), first.getData().stream().map(FailedSyncDTO::id).toList());

        ResponseListDTO<FailedSyncDTO> second = service.listFailed(null, null, "TRANSIENT", 2, 2);

        assertEquals(3L, second.getTotalCount());
        assertEquals(List.of(64L), second.getData().stream().map(FailedSyncDTO::id).toList());
    }

    @Test
    void skipBeyondTheEndIsEmptyButStillReportsTheTotal() {
        List<FailedSyncProjection> rows = List.of(projection(70L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(rows);

        ResponseListDTO<FailedSyncDTO> result = service.listFailed(null, null, "TRANSIENT", 500, 50);

        assertTrue(result.getData().isEmpty());
        assertEquals(1L, result.getTotalCount());
    }

    @Test
    void unsupportedTypeReturnsAnEmptyPageWithoutTouchingTheDatabase() {
        ResponseListDTO<FailedSyncDTO> result = service.listFailed(null, "Nonsense", null, 0, 50);

        assertTrue(result.getData().isEmpty());
        assertEquals(0L, result.getTotalCount());
        verify(repository, never()).findFailedSummaries(anyString(), anyString(), any(Date.class), any(Date.class),
                anyList(), any(Pageable.class));
        verify(repository, never()).countFailedSummaries(anyString(), anyString(), any(Date.class), any(Date.class),
                anyList());
    }

    @Test
    void stuckRowsAreReachableByCategory() {
        FailedSyncProjection stuck = projection(80L, Constants.HOUSEHOLD, "Connection refused");
        FailedSyncProjection failed = projection(81L, Constants.HOUSEHOLD, "Connection refused");
        when(stuck.getStatus()).thenReturn(Constants.IN_PROGRESS);
        List<FailedSyncProjection> rows = List.of(stuck, failed);
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(rows);

        ResponseListDTO<FailedSyncDTO> result = service.listFailed(null, null, "stuck", 0, 50);

        assertEquals(1L, result.getTotalCount());
        assertEquals(80L, result.getData().get(0).id());
    }

    @Test
    void limitIsCappedAndSkipIsNeverNegative() {
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(List.of());

        service.listFailed(null, null, null, -5, 5_000);

        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(repository).findFailedSummaries(anyString(), anyString(), any(Date.class), any(Date.class), anyList(),
                pageable.capture());
        assertEquals(0L, pageable.getValue().getOffset());
        assertEquals(500, pageable.getValue().getPageSize());
    }

    @Test
    void defaultCallStartsAtTheFirstRow() {
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(List.of());

        service.listFailed(null, null, null, null, null);

        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(repository).findFailedSummaries(anyString(), anyString(), any(Date.class), any(Date.class), anyList(),
                pageable.capture());
        assertEquals(0L, pageable.getValue().getOffset());
        assertEquals(100, pageable.getValue().getPageSize());
    }

    @Test
    void skipAndLimitAgreeAcrossTheSqlAndCategoryPaths() {
        List<FailedSyncProjection> rows = List.of(projection(90L, Constants.HOUSEHOLD, "Connection refused"),
                projection(91L, Constants.HOUSEHOLD, "Read timed out"),
                projection(92L, Constants.HOUSEHOLD, "Connection reset"));
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(rows);

        ResponseListDTO<FailedSyncDTO> filtered = service.listFailed(null, null, "TRANSIENT", 2, 2);
        service.listFailed(null, null, null, 2, 2);

        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(repository, org.mockito.Mockito.atLeastOnce()).findFailedSummaries(anyString(), anyString(),
                any(Date.class), any(Date.class), anyList(), pageable.capture());
        // The SQL path offsets by 2, and the category path's in-memory slice starts at the same row.
        assertEquals(2L, pageable.getValue().getOffset());
        assertEquals(List.of(92L), filtered.getData().stream().map(FailedSyncDTO::id).toList());
    }
    /**
     * A row that reached Success only after somebody retried it by hand: the shape the recovered listing
     * selects on.
     */
    private FailedSyncProjection recovered(Long id, String type, String error, int manualRetryCount) {
        FailedSyncProjection p = projection(id, type, error);
        org.mockito.Mockito.lenient().when(p.getStatus()).thenReturn(Constants.SUCCESS);
        org.mockito.Mockito.lenient().when(p.getManualRetryCount()).thenReturn(manualRetryCount);
        return p;
    }

    @Test
    void recoveredListAsksOnlyForSucceededRowsAndCarriesTheManualCount() {
        List<FailedSyncProjection> rows = List.of(recovered(100L, Constants.HOUSEHOLD, "Read timed out", 2));
        when(repository.findRecoveredSummaries(eq(Constants.SUCCESS), any(Date.class), anyList(),
                any(Pageable.class))).thenReturn(rows);
        when(repository.countRecoveredSummaries(eq(Constants.SUCCESS), any(Date.class), anyList())).thenReturn(7L);

        ResponseListDTO<FailedSyncDTO> result = service.listRecovered(null, null, null, null, null);

        FailedSyncDTO dto = result.getData().get(0);
        assertEquals(7L, result.getTotalCount());
        assertEquals(Constants.SUCCESS, dto.status());
        assertEquals(2, dto.manualRetryCount());
        assertEquals("Read timed out", dto.errorMessage());
        // Nothing on this listing can be retried: the row is done, and replaying it would duplicate it.
        assertEquals(false, dto.retryable());
        verify(repository, never()).findFailedSummaries(anyString(), anyString(), any(Date.class), any(Date.class),
                anyList(), any(Pageable.class));
    }

    /**
     * The recovered query joins updated_by to user.id. The username on the row is that join, so the listing
     * can name who retried it even when that person is not the one who originally synced it.
     */
    @Test
    void recoveredListCarriesTheUsernameOfTheUserWhoRetriedIt() {
        FailedSyncProjection row = recovered(100L, Constants.HOUSEHOLD, "Read timed out", 2);
        when(row.getUpdatedBy()).thenReturn(88L);
        when(row.getUpdatedByUsername()).thenReturn("admin.user");
        when(repository.findRecoveredSummaries(eq(Constants.SUCCESS), any(Date.class), anyList(),
                any(Pageable.class))).thenReturn(List.of(row));
        when(repository.countRecoveredSummaries(eq(Constants.SUCCESS), any(Date.class), anyList())).thenReturn(1L);

        FailedSyncDTO dto = service.listRecovered(null, null, null, null, null).getData().get(0);

        assertEquals(88L, dto.updatedBy());
        assertEquals("admin.user", dto.updatedByUsername());
    }

    /**
     * The failed listing selects and reports updated_by too: a row that was retried by hand and failed again
     * still shows who ran that retry.
     */
    @Test
    void failedListCarriesUpdatedBy() {
        FailedSyncProjection row = projection(30L, Constants.HOUSEHOLD, "Connection refused");
        when(row.getUpdatedBy()).thenReturn(88L);
        when(row.getUpdatedByUsername()).thenReturn("admin.user");
        when(repository.findFailedSummaries(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), any(Pageable.class))).thenReturn(List.of(row));

        FailedSyncDTO dto = service.listFailed(null, null, null, null, null).getData().get(0);

        assertEquals(88L, dto.updatedBy());
        assertEquals("admin.user", dto.updatedByUsername());
    }

    /**
     * A succeeded child row keeps its parent and a TRANSIENT error, which on the Failed listing would read
     * as retryable. Success has to win, or the UI would offer a retry that creates a duplicate.
     */
    @Test
    void recoveredChildRowWithATransientErrorIsStillNotRetryable() {
        FailedSyncProjection member = recovered(101L, Constants.HOUSEHOLD_MEMBER, "Connection refused", 1);
        when(repository.findRecoveredSummaries(eq(Constants.SUCCESS), any(Date.class), anyList(),
                any(Pageable.class))).thenReturn(List.of(member));
        List<ParentRowProjection> parents = List.of(parent(99L));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(parents);

        FailedSyncDTO dto = service.listRecovered(null, null, null, null, null).getData().get(0);

        assertEquals(99L, dto.parentId());
        assertEquals("TRANSIENT", dto.category());
        assertEquals(false, dto.retryable());
    }

    @Test
    void recoveredCategoryIsClassifiedFromTheStoredErrorAndFiltersAndCountsOnIt() {
        List<FailedSyncProjection> rows = List.of(recovered(110L, Constants.HOUSEHOLD, "Connection refused", 1),
                recovered(111L, Constants.HOUSEHOLD, "HAPI-9 x", 1),
                recovered(112L, Constants.HOUSEHOLD, "Read timed out", 3),
                recovered(113L, Constants.HOUSEHOLD, null, 1));
        when(repository.findRecoveredSummaries(eq(Constants.SUCCESS), any(Date.class), anyList(),
                any(Pageable.class))).thenReturn(rows);

        ResponseListDTO<FailedSyncDTO> transients = service.listRecovered(null, null, "TRANSIENT", 0, 1);

        assertEquals(2L, transients.getTotalCount());
        assertEquals(List.of(110L), transients.getData().stream().map(FailedSyncDTO::id).toList());
        assertEquals(List.of(112L),
                service.listRecovered(null, null, "TRANSIENT", 1, 1).getData().stream()
                        .map(FailedSyncDTO::id).toList());
        // A retried stuck row carries no error, so it reads as BLANK rather than STUCK: STUCK only ever
        // describes an InProgress row.
        assertEquals(List.of(113L),
                service.listRecovered(null, null, "BLANK", 0, 50).getData().stream().map(FailedSyncDTO::id).toList());
        assertTrue(service.listRecovered(null, null, "STUCK", 0, 50).getData().isEmpty());
        // The count query is never used on the category path - its total would describe a different set.
        verify(repository, never()).countRecoveredSummaries(anyString(), any(Date.class), anyList());
    }

    @Test
    void recoveredListNarrowsByTypeAndSkipsTheDatabaseForAnUnsupportedOne() {
        when(repository.findRecoveredSummaries(eq(Constants.SUCCESS), any(Date.class), anyList(),
                any(Pageable.class))).thenReturn(List.of());

        service.listRecovered(90, Constants.ASSESSMENT, null, null, 200);

        ArgumentCaptor<List<String>> types = ArgumentCaptor.forClass(List.class);
        verify(repository).findRecoveredSummaries(anyString(), any(Date.class), types.capture(), any(Pageable.class));
        assertEquals(List.of(Constants.ASSESSMENT), types.getValue());

        ResponseListDTO<FailedSyncDTO> none = service.listRecovered(null, "Nonsense", null, 0, 50);

        assertTrue(none.getData().isEmpty());
        assertEquals(0L, none.getTotalCount());
        // Still just the one call from above: the unsupported type never reached the database.
        verify(repository, org.mockito.Mockito.times(1)).findRecoveredSummaries(anyString(), any(Date.class),
                anyList(), any(Pageable.class));
    }

    @Test
    void recoveredListPagesAndClampsLikeTheFailedListing() {
        when(repository.findRecoveredSummaries(eq(Constants.SUCCESS), any(Date.class), anyList(),
                any(Pageable.class))).thenReturn(List.of());

        service.listRecovered(null, null, null, 100, 50);
        service.listRecovered(null, null, null, -5, 5_000);

        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(repository, org.mockito.Mockito.times(2)).findRecoveredSummaries(anyString(), any(Date.class),
                anyList(), pageable.capture());
        assertEquals(100L, pageable.getAllValues().get(0).getOffset());
        assertEquals(50, pageable.getAllValues().get(0).getPageSize());
        assertEquals(0L, pageable.getAllValues().get(1).getOffset());
        assertEquals(500, pageable.getAllValues().get(1).getPageSize());
    }

    /**
     * Both queries have to read one look-back window, or the total would not describe the page it is
     * reported with.
     */
    @Test
    void recoveredCountAndPageAreTakenOverTheSameWindow() {
        when(repository.findRecoveredSummaries(eq(Constants.SUCCESS), any(Date.class), anyList(),
                any(Pageable.class))).thenReturn(List.of());

        service.listRecovered(30, null, null, null, null);

        ArgumentCaptor<Date> countSince = ArgumentCaptor.forClass(Date.class);
        ArgumentCaptor<Date> pageSince = ArgumentCaptor.forClass(Date.class);
        verify(repository).countRecoveredSummaries(anyString(), countSince.capture(), anyList());
        verify(repository).findRecoveredSummaries(anyString(), pageSince.capture(), anyList(), any(Pageable.class));
        assertEquals(countSince.getValue(), pageSince.getValue());
    }

    /**
     * UHIS-3190 + UHIS-3069: with the outbox present a replay is not published here, so the row's own
     * deviceId must reach the outbox for it to pick the migration or field binding.
     */
    @Test
    void outboxReplayPassesTheRowsOwnDeviceIdSoAMigrationRowReturnsToTheMigrationQueue() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), eq(MIGRATION_DEVICE))).thenReturn(true);
        OfflineSync row = row(1L, Constants.HOUSEHOLD, "Connection refused");
        row.setDeviceId(MIGRATION_DEVICE);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row);
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        verify(outbox).enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), eq(MIGRATION_DEVICE));
        verify(producerService, never()).sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());
    }

    @Test
    void outboxReplayOfAFieldRowCarriesTheFieldDeviceId() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), eq(FIELD_DEVICE))).thenReturn(true);
        OfflineSync row = row(1L, Constants.HOUSEHOLD, "Connection refused");
        row.setDeviceId(FIELD_DEVICE);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row);
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        service.retry(new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        verify(outbox).enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), eq(FIELD_DEVICE));
    }

    @Test
    void retryUsesTheOutboxWhenItIsPresent() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any())).thenReturn(true);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row(1L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        verify(producerService, never()).sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());
        verify(outbox).enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any());
    }

    /**
     * UHIS-3483: siblings retried back to back share a parent, so the outbox can refuse the second one while the
     * first is still pending. A refusal used to be reported as QUEUED and the child was never sent.
     */
    @Test
    void replayIsOfferedAgainWhenAnEarlierPendingEntryForTheSameParentBlocksIt() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any()))
                .thenReturn(false, false, true);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row(1L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        verify(outbox, org.mockito.Mockito.times(3)).enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any());
        verify(repository, never()).releaseClaim(anyLong(), anyString(), anyString(), any(Date.class));
    }

    @Test
    void replayStillBlockedAfterTheBoundedWaitIsAnErrorNotAFalseQueuedAndGivesTheClaimBack() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any())).thenReturn(false);
        OfflineSync row = row(1L, Constants.HOUSEHOLD, "Connection refused");
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row);
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.ERROR, results.get(0).outcome());
        verify(outbox, org.mockito.Mockito.times(8)).enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any());
        verify(repository).releaseClaim(eq(1L), eq(Constants.IN_PROGRESS), eq(row.getStatus()), any(Date.class));
        verify(producerService, never()).sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());
    }

    @Test
    void replayWaitsBetweenOffersWhenAWaitIsConfigured() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        ReflectionTestUtils.setField(service, "enqueueWaitMillis", 1L);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any())).thenReturn(false, true);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row(1L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        verify(outbox, org.mockito.Mockito.times(2)).enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any());
    }

    @Test
    void anInterruptDuringTheWaitStopsOfferingAndKeepsTheInterruptFlag() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        ReflectionTestUtils.setField(service, "enqueueWaitMillis", 60_000L);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any())).thenAnswer(invocation -> {
            Thread.currentThread().interrupt();
            return false;
        });
        OfflineSync row = row(1L, Constants.HOUSEHOLD, "Connection refused");
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row);
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        try {
            List<FailedSyncRetryResult> results = service.retry(
                    new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

            assertEquals(FailedSyncRetryResult.ERROR, results.get(0).outcome());
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(results.get(0).detail().contains("interrupted"));
            verify(outbox).enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any());
            verify(repository).releaseClaim(eq(1L), eq(Constants.IN_PROGRESS), eq(row.getStatus()), any(Date.class));
        } finally {
            Thread.interrupted();
        }
    }

    /**
     * A bulk retry must not wait out the bounded wait once per sibling: after the first row of a parent stays
     * blocked, the other rows of that parent fail at once and give their claim back.
     */
    @Test
    void siblingsOfAParentThatStayedBlockedFailAtOnceWithoutWaiting() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(outbox.enqueueExisting(eq(99L), anyString(), eq("99"), anyString(), any())).thenReturn(false);
        OfflineSync parentRow = row(99L, Constants.HOUSEHOLD_MEMBER_MAP, null);
        parentRow.setRequestData(Map.of("householdId", "hh-7"));
        when(repository.findByIdAndIsDeletedFalse(99L)).thenReturn(parentRow);
        OfflineSync first = memberRow(50L, "Read timed out");
        OfflineSync second = memberRow(51L, "Read timed out");
        OfflineSync third = memberRow(52L, "Read timed out");
        when(repository.findByIdAndIsDeletedFalse(50L)).thenReturn(first);
        when(repository.findByIdAndIsDeletedFalse(51L)).thenReturn(second);
        when(repository.findByIdAndIsDeletedFalse(52L)).thenReturn(third);
        List<ParentRowProjection> parents = List.of(parent(99L));
        when(repository.findParentsByRequestId(eq(Constants.HOUSEHOLD_MEMBER_MAP), anyList())).thenReturn(parents);
        when(repository.claimForRetry(anyLong(), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(50L, 51L, 52L), false, false, false, null, null, null));

        assertEquals(3, results.size());
        results.forEach(result -> assertEquals(FailedSyncRetryResult.ERROR, result.outcome()));
        assertTrue(results.get(0).detail().contains("original create message"));
        assertEquals(results.get(0).detail(), results.get(1).detail());
        // Only the first sibling pays for the 8 offers; the others never reach the outbox.
        verify(outbox, org.mockito.Mockito.times(8)).enqueueExisting(eq(99L), anyString(), eq("99"), anyString(), any());
        verify(repository).releaseClaim(eq(50L), eq(Constants.IN_PROGRESS), eq(Constants.FAILED), any(Date.class));
        verify(repository).releaseClaim(eq(51L), eq(Constants.IN_PROGRESS), eq(Constants.FAILED), any(Date.class));
        verify(repository).releaseClaim(eq(52L), eq(Constants.IN_PROGRESS), eq(Constants.FAILED), any(Date.class));
        verify(producerService, never()).sendMessage(anyString(), anyString(), any(), anyString(), anyBoolean());
    }

    @Test
    void aBlockedParentDoesNotStopSiblingsOfAnotherParentFromBeingQueued() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), anyString(), any())).thenReturn(false);
        when(outbox.enqueueExisting(eq(2L), anyString(), eq("2"), anyString(), any())).thenReturn(true);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row(1L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.findByIdAndIsDeletedFalse(2L)).thenReturn(row(2L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(anyLong(), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L, 2L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.ERROR, results.get(0).outcome());
        assertEquals(FailedSyncRetryResult.QUEUED, results.get(1).outcome());
    }

    /**
     * The claim stamps updated_at with now. A stuck InProgress row is only claimable while updated_at is older
     * than the stuck window, so giving the claim back must put the original timestamp back, or the row is
     * hidden from the next retry for a whole window.
     */
    @Test
    void releasingTheClaimOfAStuckRowPutsItsOriginalUpdatedAtBack() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any())).thenReturn(false);
        Date stuckSince = new Date(System.currentTimeMillis() - 3L * 60 * 60 * 1000);
        OfflineSync stuck = row(1L, Constants.HOUSEHOLD, null);
        stuck.setStatus(Constants.IN_PROGRESS);
        stuck.setUpdatedAt(stuckSince);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(stuck);
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.ERROR, results.get(0).outcome());
        verify(repository).releaseClaim(1L, Constants.IN_PROGRESS, Constants.IN_PROGRESS, stuckSince);
    }

    @Test
    void anAcceptedEnqueueIsNotRepeated() {
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(outbox.enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any())).thenReturn(true);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row(1L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        service.retry(new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        verify(outbox).enqueueExisting(eq(1L), anyString(), eq("1"), eq("txn-0"), any());
    }

    /** UHIS-3190 off: even with the outbox bean around, a replay is published directly on the row's lane. */
    @Test
    void featureOffReplayPublishesDirectlyOnTheMigrationLaneAndNeverTouchesTheOutbox() {
        service.setReliability(reliability(false));
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        when(producerService.isMigrationDevice(MIGRATION_DEVICE)).thenReturn(true);
        OfflineSync row = row(1L, Constants.HOUSEHOLD, "Connection refused");
        row.setDeviceId(MIGRATION_DEVICE);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row);
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        List<FailedSyncRetryResult> results = service.retry(
                new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        assertEquals(FailedSyncRetryResult.QUEUED, results.get(0).outcome());
        org.mockito.Mockito.verifyNoInteractions(outbox);
        verify(producerService).sendMessage(anyString(), anyString(), any(), eq("queue"), eq(true));
    }

    @Test
    void featureOffReplayOfAFieldRowPublishesDirectlyOnTheFieldLane() {
        service.setReliability(reliability(false));
        OfflineSyncOutboxService outbox = org.mockito.Mockito.mock(OfflineSyncOutboxService.class);
        ReflectionTestUtils.setField(service, "offlineSyncOutboxService", outbox);
        OfflineSync row = row(1L, Constants.HOUSEHOLD, "Connection refused");
        row.setDeviceId(FIELD_DEVICE);
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row);
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                nullable(Long.class))).thenReturn(1);

        service.retry(new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        org.mockito.Mockito.verifyNoInteractions(outbox);
        verify(producerService).sendMessage(anyString(), anyString(), any(), eq("queue"), eq(false));
    }

    @Test
    void failedListForOneUserReadsOnlyThatUsersRows() {
        List<FailedSyncProjection> rows = List.of(projection(5L, Constants.HOUSEHOLD, "Read timed out"));
        when(repository.findFailedSummariesByUser(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), eq(75L), any(Pageable.class))).thenReturn(rows);
        when(repository.countFailedSummariesByUser(eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class),
                any(Date.class), anyList(), eq(75L))).thenReturn(1L);

        ResponseListDTO<FailedSyncDTO> result = service.listFailed(null, null, null, null, null, 75L);

        assertEquals(1L, result.getTotalCount());
        assertEquals(5L, result.getData().get(0).id());
        verify(repository, org.mockito.Mockito.never()).findFailedSummaries(any(), any(), any(), any(), anyList(),
                any(Pageable.class));
    }

    @Test
    void recoveredListForOneUserReadsOnlyThatUsersRows() {
        List<FailedSyncProjection> rows = List.of(recovered(9L, Constants.HOUSEHOLD, "Read timed out", 1));
        when(repository.findRecoveredSummariesByUser(eq(Constants.SUCCESS), any(Date.class), anyList(), eq(75L),
                any(Pageable.class))).thenReturn(rows);
        when(repository.countRecoveredSummariesByUser(eq(Constants.SUCCESS), any(Date.class), anyList(), eq(75L)))
                .thenReturn(1L);

        ResponseListDTO<FailedSyncDTO> result = service.listRecovered(null, null, null, null, null, 75L);

        assertEquals(1L, result.getTotalCount());
        assertEquals(9L, result.getData().get(0).id());
        verify(repository, org.mockito.Mockito.never()).findRecoveredSummaries(any(), any(), anyList(),
                any(Pageable.class));
    }

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    /** UHIS-3151: a retry clicked in a request carries that request's ids; the String row-id traceID is unchanged. */
    @Test
    void householdRetryCarriesTheCallersRequestContextAndKeepsTheRowIdAsTraceId() {
        MDC.put(MdcFilter.TRACE_ID, "req-retry");
        MDC.put(MdcFilter.USER_ID, "42");
        MDC.put(MdcFilter.TENANT_ID, "7");
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row(1L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class))).thenReturn(1);

        service.retry(new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        ArgumentCaptor<Map<String, Object>> attrs = ArgumentCaptor.forClass(Map.class);
        verify(producerService).sendMessage(anyString(), anyString(), attrs.capture(), eq("queue"), anyBoolean());
        assertEquals("1", attrs.getValue().get(Constants.FIELD_TRACE_ID));
        assertEquals("req-retry", attrs.getValue().get(MdcFilter.HEADER_REQUEST_ID));
        assertEquals("42", attrs.getValue().get(MdcFilter.HEADER_USER_ID));
        assertEquals("7", attrs.getValue().get(MdcFilter.HEADER_TENANT_ID));
    }

    @Test
    void householdRetryWithoutARequestContextAddsNoCorrelationHeaders() {
        when(repository.findByIdAndIsDeletedFalse(1L)).thenReturn(row(1L, Constants.HOUSEHOLD, "Connection refused"));
        when(repository.claimForRetry(eq(1L), eq(Constants.FAILED), eq(Constants.IN_PROGRESS), any(Date.class), nullable(Long.class))).thenReturn(1);

        service.retry(new FailedSyncRetryRequest(List.of(1L), false, false, false, null, null, null));

        ArgumentCaptor<Map<String, Object>> attrs = ArgumentCaptor.forClass(Map.class);
        verify(producerService).sendMessage(anyString(), anyString(), attrs.capture(), eq("queue"), anyBoolean());
        assertEquals("1", attrs.getValue().get(Constants.FIELD_TRACE_ID));
        assertNull(attrs.getValue().get(MdcFilter.HEADER_REQUEST_ID));
        assertNull(attrs.getValue().get(MdcFilter.HEADER_USER_ID));
        assertNull(attrs.getValue().get(MdcFilter.HEADER_TENANT_ID));
    }
}
