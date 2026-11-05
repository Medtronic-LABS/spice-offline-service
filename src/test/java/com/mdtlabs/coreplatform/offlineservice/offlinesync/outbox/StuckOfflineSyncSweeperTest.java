package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Date;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Pageable;
import org.springframework.test.util.ReflectionTestUtils;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

@ExtendWith(MockitoExtension.class)
class StuckOfflineSyncSweeperTest {

    @Mock
    private OfflineSyncRepository offlineSyncRepository;

    @Mock
    private OfflineSyncOutboxRepository outboxRepository;

    @Mock
    private OfflineSyncOutboxService outboxService;

    @Mock
    private OfflineSyncQueueMessageFactory messageFactory;

    @Mock
    private OfflineSyncPublishMetrics metrics;

    @Mock
    private ProducerService producerService;

    private StuckOfflineSyncSweeper sweeper;

    @BeforeEach
    void setUp() {
        sweeper = new StuckOfflineSyncSweeper(offlineSyncRepository, outboxRepository, outboxService, messageFactory,
                metrics, producerService);
        lenient().when(producerService.migrationDeviceIdList()).thenReturn(List.of());
        ReflectionTestUtils.setField(sweeper, "stuckMinutes", 10);
        ReflectionTestUtils.setField(sweeper, "migrationStuckMinutes", 60);
        ReflectionTestUtils.setField(sweeper, "batchSize", 50);
        ReflectionTestUtils.setField(sweeper, "maxRecoveries", 5);
    }

    @Test
    void oldInProgressQueueableRowIsRequeuedWithoutInsertingAnotherOfflineSync() throws Exception {
        OfflineSync row = stuck(11L, Constants.HOUSEHOLD, null);
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(), anyList(), any(Pageable.class)))
                .thenReturn(List.of(row));
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());
        when(outboxRepository.countByOfflineSyncId(11L)).thenReturn(1L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(11L, Constants.OUTBOX_PENDING)).thenReturn(false);
        when(messageFactory.toMessageBody(any(), anyString())).thenReturn("body");
        when(outboxService.enqueueExisting(eq(11L), eq("body"), eq("11"), isNull(), any())).thenReturn(true);

        sweeper.sweep();

        verify(outboxService).enqueueExisting(eq(11L), eq("body"), eq("11"), isNull(), any());
        verify(outboxService, never()).failExhaustedRecovery(any());
        verify(offlineSyncRepository, never()).save(any());
        verify(offlineSyncRepository, never()).saveAll(any());
        verify(metrics).sweeperRecovered(Constants.LANE_FIELD);
    }

    @Test
    void recentlyActiveCompletedAndFailedRowsAreNotRequeued() {
        Date cutoff = new Date(System.currentTimeMillis() - 60_000L);
        OfflineSync recent = stuck(1L, Constants.HOUSEHOLD, "txn");
        recent.setUpdatedAt(new Date());
        OfflineSync active = stuck(2L, Constants.HOUSEHOLD, "txn");
        active.setUpdatedAt(new Date(0L));
        active.setProcessingStartedAt(new Date());
        OfflineSync done = stuck(3L, Constants.HOUSEHOLD, "txn");
        done.setStatus(Constants.SUCCESS);
        OfflineSync failed = stuck(4L, Constants.HOUSEHOLD, "txn");
        failed.setStatus(Constants.FAILED);

        assertFalse(StuckOfflineSyncSweeper.eligible(recent, cutoff, false, 1, 5));
        assertFalse(StuckOfflineSyncSweeper.eligible(active, cutoff, false, 1, 5));
        assertFalse(StuckOfflineSyncSweeper.eligible(done, cutoff, false, 1, 5));
        assertFalse(StuckOfflineSyncSweeper.eligible(failed, cutoff, false, 1, 5));
        assertFalse(StuckOfflineSyncSweeper.eligible(stuck(5L, Constants.HOUSEHOLD, "txn-legacy"), cutoff, false, 0, 5));
    }

    @Test
    void recoveryStopsAtTheConfiguredCap() {
        Date cutoff = new Date();
        OfflineSync row = stuck(8L, Constants.HOUSEHOLD_MEMBER_MAP, "txn-dup");
        row.setUpdatedAt(new Date(0L));

        assertFalse(StuckOfflineSyncSweeper.eligible(row, cutoff, false, 5, 5));
        assertFalse(StuckOfflineSyncSweeper.eligible(row, cutoff, true, 0, 5));
        assertTrue(StuckOfflineSyncSweeper.recoveryExhausted(row, cutoff, false, 5, 5));
        assertFalse(StuckOfflineSyncSweeper.recoveryExhausted(row, cutoff, false, 4, 5));
        assertFalse(StuckOfflineSyncSweeper.recoveryExhausted(row, cutoff, true, 5, 5));
        row.setProcessingStartedAt(new Date());
        assertFalse(StuckOfflineSyncSweeper.recoveryExhausted(row, cutoff, false, 5, 5));
    }

    @Test
    void nullTxnIdAndDuplicateTxnIdDoNotRequireANewOfflineSyncRow() {
        Date cutoff = new Date();
        OfflineSync missingTxn = stuck(9L, Constants.FOLLOW_UPS, null);
        missingTxn.setUpdatedAt(new Date(0L));
        OfflineSync duplicateTxn = stuck(10L, Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP, "txn-already-used");
        duplicateTxn.setUpdatedAt(new Date(0L));

        assertTrue(StuckOfflineSyncSweeper.eligible(missingTxn, cutoff, false, 1, 5));
        assertTrue(StuckOfflineSyncSweeper.eligible(duplicateTxn, cutoff, false, 1, 5));
        assertFalse(StuckOfflineSyncSweeper.eligible(missingTxn, cutoff, false, 0, 5));
        assertFalse(StuckOfflineSyncSweeper.eligible(stuck(12L, Constants.HOUSEHOLD_MEMBER, "txn"), cutoff, false, 1, 5));
    }

    @Test
    void inProgressHouseholdWithAFhirIdIsStillRecoverable() {
        Date cutoff = new Date();
        OfflineSync row = stuck(15L, Constants.HOUSEHOLD, "txn-partial");
        row.setUpdatedAt(new Date(0L));
        row.setFhirId("household-fhir");

        assertTrue(StuckOfflineSyncSweeper.eligible(row, cutoff, false, 1, 5));
        assertFalse(StuckOfflineSyncSweeper.eligible(row, cutoff, false, 0, 5));
    }

    @Test
    void sweepSkipsARowThatAlreadyHasAPendingOutbox() {
        OfflineSync row = stuck(13L, Constants.HOUSEHOLD, "txn");
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(), anyList(), any(Pageable.class)))
                .thenReturn(List.of(row));
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of(99L));
        when(outboxRepository.countByOfflineSyncId(13L)).thenReturn(1L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(13L, Constants.OUTBOX_PENDING)).thenReturn(true);

        sweeper.sweep();

        verify(outboxService, never()).enqueueExisting(any(), any(), any(), any(), any());
        verify(metrics, never()).sweeperRecovered(any());
    }

    @Test
    void recoveryFailureIsCounted() throws Exception {
        OfflineSync row = stuck(14L, Constants.HOUSEHOLD, "txn");
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(), anyList(), any(Pageable.class)))
                .thenReturn(List.of(row));
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());
        when(outboxRepository.countByOfflineSyncId(14L)).thenReturn(1L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(14L, Constants.OUTBOX_PENDING)).thenReturn(false);
        when(messageFactory.toMessageBody(any(), anyString())).thenThrow(new IllegalStateException("down"));

        sweeper.sweep();

        verify(metrics).sweeperFailure(Constants.LANE_FIELD);
        verify(offlineSyncRepository, never()).save(any());
    }

    @Test
    void exhaustedRecoveryIsFailedAndNotRequeued() {
        OfflineSync row = stuck(21L, Constants.HOUSEHOLD, "txn-cap");
        when(offlineSyncRepository.findExhaustedQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(), anyList(), any(Pageable.class)))
                .thenReturn(List.of(row));
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(), anyList(), any(Pageable.class)))
                .thenReturn(List.of());
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());
        when(offlineSyncRepository.findById(21L)).thenReturn(Optional.of(row));
        when(outboxRepository.countByOfflineSyncId(21L)).thenReturn(5L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(21L, Constants.OUTBOX_PENDING)).thenReturn(false);

        sweeper.sweep();

        verify(outboxService).failExhaustedRecovery(21L);
        verify(outboxService, never()).enqueueExisting(any(), any(), any(), any(), any());
    }

    @Test
    void recoveryStillAvailableIsRequeued() throws Exception {
        OfflineSync row = stuck(22L, Constants.HOUSEHOLD, "txn-open");
        when(offlineSyncRepository.findExhaustedQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(), anyList(), any(Pageable.class)))
                .thenReturn(List.of());
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(), anyList(), any(Pageable.class)))
                .thenReturn(List.of(row));
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());
        when(outboxRepository.countByOfflineSyncId(22L)).thenReturn(4L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(22L, Constants.OUTBOX_PENDING)).thenReturn(false);
        when(messageFactory.toMessageBody(any(), anyString())).thenReturn("body");
        when(outboxService.enqueueExisting(22L, "body", "22", "txn-open", null)).thenReturn(true);

        sweeper.sweep();

        verify(outboxService).enqueueExisting(22L, "body", "22", "txn-open", null);
        verify(outboxService, never()).failExhaustedRecovery(any());
    }

    @Test
    void legacyInProgressWithoutAnOutboxIsNotRequeued() {
        OfflineSync row = stuck(30L, Constants.HOUSEHOLD, "txn-before-outbox");
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(), anyList(), any(Pageable.class)))
                .thenReturn(List.of(row));
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());
        when(outboxRepository.countByOfflineSyncId(30L)).thenReturn(0L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(30L, Constants.OUTBOX_PENDING)).thenReturn(false);

        sweeper.sweep();

        verify(outboxService, never()).enqueueExisting(any(), any(), any(), any(), any());
        verify(outboxService, never()).failExhaustedRecovery(any());
        verify(metrics, never()).sweeperRecovered(any());
        verify(offlineSyncRepository, never()).save(any());
    }

    @Test
    void shedLockNamesTheSweeper() throws Exception {
        SchedulerLock lock = StuckOfflineSyncSweeper.class.getMethod("sweep").getAnnotation(SchedulerLock.class);
        assertEquals("TaskScheduler_offlineSyncSweeper", lock.name());
    }

    // UHIS-3190 + UHIS-3069 - field and migration rows are reconciled in independent passes.

    private static final String MIGRATION_DEVICE = "migration-runner";

    private void stubNoRowsFor(boolean migrationLane) {
        when(offlineSyncRepository.findExhaustedQueueable(any(), any(), anyInt(), eq(migrationLane), anyBoolean(),
                anyList(), any(Pageable.class))).thenReturn(List.of());
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), eq(migrationLane), anyBoolean(),
                anyList(), any(Pageable.class))).thenReturn(List.of());
    }

    @Test
    void staleFieldAndMigrationRowsAreRequeuedThroughTheirOwnDeviceId() throws Exception {
        when(producerService.migrationDeviceIdList()).thenReturn(List.of(MIGRATION_DEVICE));
        OfflineSync fieldRow = stuck(41L, Constants.HOUSEHOLD, "txn-field");
        fieldRow.setDeviceId("field-device");
        OfflineSync migrationRow = stuck(42L, Constants.HOUSEHOLD_MEMBER_MAP, null);
        migrationRow.setDeviceId(MIGRATION_DEVICE);
        when(offlineSyncRepository.findExhaustedQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(),
                anyList(), any(Pageable.class))).thenReturn(List.of());
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), eq(false), eq(true),
                eq(List.of(MIGRATION_DEVICE)), any(Pageable.class))).thenReturn(List.of(fieldRow));
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), eq(true), eq(true),
                eq(List.of(MIGRATION_DEVICE)), any(Pageable.class))).thenReturn(List.of(migrationRow));
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());
        when(outboxRepository.countByOfflineSyncId(anyLong())).thenReturn(1L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(anyLong(), eq(Constants.OUTBOX_PENDING)))
                .thenReturn(false);
        when(messageFactory.toMessageBody(any(), anyString())).thenReturn("body");
        when(outboxService.enqueueExisting(anyLong(), anyString(), anyString(), any(), any())).thenReturn(true);

        sweeper.sweep();

        verify(outboxService).enqueueExisting(41L, "body", "41", "txn-field", "field-device");
        verify(outboxService).enqueueExisting(42L, "body", "42", null, MIGRATION_DEVICE);
        verify(metrics).sweeperRecovered(Constants.LANE_FIELD);
        verify(metrics).sweeperRecovered(Constants.LANE_MIGRATION);
        verify(offlineSyncRepository, never()).save(any());
    }

    @Test
    void migrationRowsWaitLongerThanFieldRowsBeforeTheyAreSwept() {
        when(producerService.migrationDeviceIdList()).thenReturn(List.of(MIGRATION_DEVICE));
        stubNoRowsFor(false);
        stubNoRowsFor(true);
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());

        sweeper.sweep();

        org.mockito.ArgumentCaptor<Date> fieldCutoff = org.mockito.ArgumentCaptor.forClass(Date.class);
        org.mockito.ArgumentCaptor<Date> migrationCutoff = org.mockito.ArgumentCaptor.forClass(Date.class);
        verify(offlineSyncRepository).findStuckQueueable(any(), fieldCutoff.capture(), anyInt(), eq(false),
                anyBoolean(), anyList(), any(Pageable.class));
        verify(offlineSyncRepository).findStuckQueueable(any(), migrationCutoff.capture(), anyInt(), eq(true),
                anyBoolean(), anyList(), any(Pageable.class));
        long gapMinutes = (fieldCutoff.getValue().getTime() - migrationCutoff.getValue().getTime()) / 60_000L;
        // Each pass computes its own cutoff, so the 50 minute difference can read one minute short.
        assertTrue(gapMinutes >= 49L && gapMinutes <= 50L, "cutoff gap was " + gapMinutes);
    }

    @Test
    void noMigrationPassRunsWhenNoMigrationDeviceIsConfigured() {
        stubNoRowsFor(false);
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());

        sweeper.sweep();

        verify(offlineSyncRepository, never()).findStuckQueueable(any(), any(), anyInt(), eq(true), anyBoolean(),
                anyList(), any(Pageable.class));
        verify(offlineSyncRepository, never()).findExhaustedQueueable(any(), any(), anyInt(), eq(true),
                anyBoolean(), anyList(), any(Pageable.class));
    }

    @Test
    void aFailingFieldPassDoesNotSkipTheMigrationPass() throws Exception {
        when(producerService.migrationDeviceIdList()).thenReturn(List.of(MIGRATION_DEVICE));
        OfflineSync migrationRow = stuck(51L, Constants.HOUSEHOLD, "txn-m");
        migrationRow.setDeviceId(MIGRATION_DEVICE);
        when(offlineSyncRepository.findExhaustedQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(),
                anyList(), any(Pageable.class))).thenReturn(List.of());
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), eq(false), anyBoolean(), anyList(),
                any(Pageable.class))).thenThrow(new IllegalStateException("database unavailable"));
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), eq(true), anyBoolean(), anyList(),
                any(Pageable.class))).thenReturn(List.of(migrationRow));
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());
        when(outboxRepository.countByOfflineSyncId(51L)).thenReturn(2L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(51L, Constants.OUTBOX_PENDING)).thenReturn(false);
        when(messageFactory.toMessageBody(any(), anyString())).thenReturn("body");
        when(outboxService.enqueueExisting(51L, "body", "51", "txn-m", MIGRATION_DEVICE)).thenReturn(true);

        sweeper.sweep();

        verify(metrics).sweeperFailure(Constants.LANE_FIELD);
        verify(outboxService).enqueueExisting(51L, "body", "51", "txn-m", MIGRATION_DEVICE);
        verify(metrics).sweeperRecovered(Constants.LANE_MIGRATION);
    }

    @Test
    void anExhaustedMigrationRowIsFailedNotRequeued() {
        when(producerService.migrationDeviceIdList()).thenReturn(List.of(MIGRATION_DEVICE));
        OfflineSync row = stuck(61L, Constants.HOUSEHOLD, "txn-x");
        row.setDeviceId(MIGRATION_DEVICE);
        when(offlineSyncRepository.findExhaustedQueueable(any(), any(), anyInt(), eq(false), anyBoolean(),
                anyList(), any(Pageable.class))).thenReturn(List.of());
        when(offlineSyncRepository.findExhaustedQueueable(any(), any(), anyInt(), eq(true), anyBoolean(),
                anyList(), any(Pageable.class))).thenReturn(List.of(row));
        when(offlineSyncRepository.findStuckQueueable(any(), any(), anyInt(), anyBoolean(), anyBoolean(),
                anyList(), any(Pageable.class))).thenReturn(List.of());
        when(offlineSyncRepository.findStuckNonQueueableIds(any(), any(), any(Pageable.class)))
                .thenReturn(List.of());
        when(offlineSyncRepository.findById(61L)).thenReturn(Optional.of(row));
        when(outboxRepository.countByOfflineSyncId(61L)).thenReturn(5L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(61L, Constants.OUTBOX_PENDING)).thenReturn(false);

        sweeper.sweep();

        verify(outboxService).failExhaustedRecovery(61L);
        verify(outboxService, never()).enqueueExisting(any(), any(), any(), any(), any());
    }

    private static OfflineSync stuck(Long id, String type, String txnId) {
        OfflineSync row = new OfflineSync();
        row.setId(id);
        row.setType(type);
        row.setTxnId(txnId);
        row.setStatus(Constants.IN_PROGRESS);
        row.setUpdatedAt(new Date(0L));
        return row;
    }
}
