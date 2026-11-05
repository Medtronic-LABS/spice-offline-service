package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

/**
 * Re-queues offline sync rows that the outbox already owns and that then stayed InProgress. A row
 * with no {@code offline_sync_outbox} entry was saved before that mechanism and is left as it is:
 * this job does not create the first outbox entry, reset the row, or republish it. A later entry is
 * inserted for the existing row. It does not insert another offline_sync row, so it cannot collide
 * with the txn_id unique index (UHIS-2697, UHIS-3095) and it does not republish ledger-only types
 * the consumer ignores. An InProgress household that already has a FHIR id is still recovered when
 * it has an outbox entry, so a crash after household creation can finish member updates on the same
 * household. A row whose outbox count has reached {@code app.outbox.sweeper.max-recoveries} is
 * marked Failed, with the last outbox error copied onto {@code offline_sync}, and is not published
 * again. A row whose processing lease is still inside {@code app.outbox.sweeper.stuck-minutes} is
 * left alone; that threshold is longer than the consumer lease, so a republished message can take
 * an expired claim.
 * <p>
 * Field and migration rows are swept in two independent passes (UHIS-3069). A row's lane is its own
 * {@code device_id}, the same rule that chose its outbox destination, so a recovered row goes back
 * through the producer binding it was first published on. The migration pass uses
 * {@code app.outbox.sweeper.migration-stuck-minutes}, which is longer: a migration batch can sit
 * behind a deliberately small migration consumer for far longer than a field upload ever waits, and
 * re-queueing it adds messages to the very queue that is backlogged. Each pass selects its own page,
 * so a long migration backlog cannot crowd stuck field rows out of the batch, and a failure in one
 * pass does not skip the other.
 * <p>
 * Pending, failed, and InProgress-over-15-minutes gauges are published by
 * {@link OfflineSyncPublishMetrics}. The same checks as SQL are in
 * {@code V2026_10_30_000__ADD_OFFLINE_SYNC_OUTBOX.sql}.
 */
@Component
@ConditionalOnRabbitMqReliability
public class StuckOfflineSyncSweeper {

    static final List<String> QUEUEABLE_TYPES = List.of(
            Constants.HOUSEHOLD,
            Constants.HOUSEHOLD_MEMBER_MAP,
            Constants.MEMBER_ASSESSMENT_FOLLOW_UP_MAP,
            Constants.FOLLOW_UPS);

    private final OfflineSyncRepository offlineSyncRepository;
    private final OfflineSyncOutboxRepository outboxRepository;
    private final OfflineSyncOutboxService outboxService;
    private final OfflineSyncQueueMessageFactory messageFactory;
    private final OfflineSyncPublishMetrics metrics;
    private final ProducerService producerService;

    @Value("${app.outbox.sweeper.stuck-minutes:10}")
    private int stuckMinutes = 10;

    @Value("${app.outbox.sweeper.migration-stuck-minutes:60}")
    private int migrationStuckMinutes = 60;

    @Value("${app.outbox.sweeper.batch-size:50}")
    private int batchSize = 50;

    @Value("${app.outbox.sweeper.max-recoveries:5}")
    private int maxRecoveries = 5;

    public StuckOfflineSyncSweeper(OfflineSyncRepository offlineSyncRepository,
                                   OfflineSyncOutboxRepository outboxRepository,
                                   OfflineSyncOutboxService outboxService,
                                   OfflineSyncQueueMessageFactory messageFactory,
                                   OfflineSyncPublishMetrics metrics,
                                   ProducerService producerService) {
        this.offlineSyncRepository = offlineSyncRepository;
        this.outboxRepository = outboxRepository;
        this.outboxService = outboxService;
        this.messageFactory = messageFactory;
        this.metrics = metrics;
        this.producerService = producerService;
    }

    @Scheduled(fixedDelayString = "${app.outbox.sweeper.delay-ms:60000}")
    @SchedulerLock(name = "TaskScheduler_offlineSyncSweeper",
            lockAtLeastFor = "${app.outbox.sweeper.lock-at-least:PT5S}",
            lockAtMostFor = "${app.outbox.sweeper.lock-at-most:PT5M}")
    public void sweep() {
        sweepLane(false, stuckMinutes);
        if (!producerService.migrationDeviceIdList().isEmpty()) {
            sweepLane(true, migrationStuckMinutes);
        }
        Date cutoff = cutoffFor(stuckMinutes);
        List<Number> other = offlineSyncRepository.findStuckNonQueueableIds(QUEUEABLE_TYPES, cutoff,
                PageRequest.of(0, batchSize));
        if (!other.isEmpty()) {
            Logger.logWarn(StringUtil.concatString(Constants.LOG_SWEEPER_PREFIX,
                    "not republishing non-queueable InProgress ids=", String.valueOf(other)));
        }
    }

    /**
     * One lane's recovery. Isolated so a database error here is counted and logged without skipping
     * the other lane.
     */
    private void sweepLane(boolean migration, int laneStuckMinutes) {
        String lane = migration ? Constants.LANE_MIGRATION : Constants.LANE_FIELD;
        try {
            Date cutoff = cutoffFor(laneStuckMinutes);
            List<String> migrationDeviceIds = producerService.migrationDeviceIdList();
            boolean hasMigrationDevices = !migrationDeviceIds.isEmpty();
            // IN () is not valid SQL, and the flag above already makes the clause false when the list is empty.
            List<String> laneDeviceIds = hasMigrationDevices ? migrationDeviceIds
                    : List.of(Constants.NO_MIGRATION_DEVICE_PLACEHOLDER);
            List<OfflineSync> exhausted = offlineSyncRepository.findExhaustedQueueable(QUEUEABLE_TYPES, cutoff,
                    maxRecoveries, migration, hasMigrationDevices, laneDeviceIds, PageRequest.of(0, batchSize));
            for (OfflineSync row : exhausted) {
                failExhausted(row, cutoff, lane);
            }
            List<OfflineSync> stuck = offlineSyncRepository.findStuckQueueable(QUEUEABLE_TYPES, cutoff,
                    maxRecoveries, migration, hasMigrationDevices, laneDeviceIds, PageRequest.of(0, batchSize));
            for (OfflineSync row : stuck) {
                recover(row, cutoff, lane);
            }
        } catch (RuntimeException ex) {
            metrics.sweeperFailure(lane);
            Logger.logWarn(StringUtil.concatString(Constants.LOG_SWEEPER_PREFIX, "sweep failed lane=", lane,
                    Constants.LOG_REASON, String.valueOf(ex.getMessage())));
        }
    }

    private static Date cutoffFor(int minutes) {
        return Date.from(Instant.now().minus(minutes, ChronoUnit.MINUTES));
    }

    private void failExhausted(OfflineSync row, Date cutoff, String lane) {
        OfflineSync current = offlineSyncRepository.findById(row.getId()).orElse(null);
        long existing = outboxRepository.countByOfflineSyncId(row.getId());
        boolean pending = outboxRepository.existsByOfflineSyncIdAndPublishStatus(row.getId(), Constants.OUTBOX_PENDING);
        if (!recoveryExhausted(current, cutoff, pending, existing, maxRecoveries)) {
            return;
        }
        try {
            outboxService.failExhaustedRecovery(current.getId());
        } catch (RuntimeException ex) {
            metrics.sweeperFailure(lane);
            Logger.logWarn(StringUtil.concatString(Constants.LOG_SWEEPER_PREFIX,
                    "could not record recovery exhaustion lane=", lane,
                    Constants.LOG_OFFLINE_SYNC_ID, String.valueOf(row.getId()),
                    Constants.LOG_REASON, String.valueOf(ex.getMessage())));
        }
    }

    private void recover(OfflineSync row, Date cutoff, String lane) {
        long existing = outboxRepository.countByOfflineSyncId(row.getId());
        boolean pending = outboxRepository.existsByOfflineSyncIdAndPublishStatus(row.getId(), Constants.OUTBOX_PENDING);
        if (!eligible(row, cutoff, pending, existing, maxRecoveries)) {
            Logger.logWarn(StringUtil.concatString(Constants.LOG_SWEEPER_PREFIX,
                    "skipped lane=", lane, Constants.LOG_OFFLINE_SYNC_ID, String.valueOf(row.getId()),
                    " type=", String.valueOf(row.getType()),
                    Constants.LOG_TXN_ID, String.valueOf(row.getTxnId()),
                    " status=", String.valueOf(row.getStatus())));
            return;
        }
        try {
            String body = messageFactory.toMessageBody(row, Instant.now().toString());
            // The row's own deviceId picks the lane, so a stale migration row is re-published through the
            // migration producer and a field row through the field producer (UHIS-3069).
            boolean queued = outboxService.enqueueExisting(row.getId(), body, String.valueOf(row.getId()),
                    row.getTxnId(), row.getDeviceId());
            if (queued) {
                metrics.sweeperRecovered(lane);
                Logger.logInfo(StringUtil.concatString(Constants.LOG_SWEEPER_PREFIX,
                        "re-queued lane=", lane, Constants.LOG_OFFLINE_SYNC_ID, String.valueOf(row.getId()),
                        " type=", String.valueOf(row.getType()),
                        Constants.LOG_TXN_ID, String.valueOf(row.getTxnId())));
            }
        } catch (JsonProcessingException | RuntimeException ex) {
            metrics.sweeperFailure(lane);
            Logger.logWarn(StringUtil.concatString(Constants.LOG_SWEEPER_PREFIX,
                    "recovery failed lane=", lane, Constants.LOG_OFFLINE_SYNC_ID, String.valueOf(row.getId()),
                    Constants.LOG_TXN_ID, String.valueOf(row.getTxnId()),
                    Constants.LOG_REASON, String.valueOf(ex.getMessage())));
        }
    }

    /**
     * A null txnId is still eligible. A count of zero is not: that row never went through the outbox.
     * Eligibility never inserts a new offline_sync row.
     */
    static boolean eligible(OfflineSync row, Date cutoff, boolean pendingOutbox, long outboxCount, int maxRecoveries) {
        if (row == null || row.getId() == null || row.isDeleted()) {
            return false;
        }
        if (!Constants.IN_PROGRESS.equals(row.getStatus()) || !QUEUEABLE_TYPES.contains(row.getType())) {
            return false;
        }
        if (row.getUpdatedAt() != null && !row.getUpdatedAt().before(cutoff)) {
            return false;
        }
        if (row.getProcessingStartedAt() != null && !row.getProcessingStartedAt().before(cutoff)) {
            return false;
        }
        return !pendingOutbox && outboxCount > 0 && outboxCount < maxRecoveries;
    }

    /**
     * Idle, queueable, and InProgress, with no pending publish, and no recovery attempts left.
     * A live lease or a newer write stays eligible for a later sweep rather than being failed.
     */
    static boolean recoveryExhausted(OfflineSync row, Date cutoff, boolean pendingOutbox, long outboxCount,
                                    int maxRecoveries) {
        if (row == null || row.getId() == null || row.isDeleted()) {
            return false;
        }
        if (!Constants.IN_PROGRESS.equals(row.getStatus()) || !QUEUEABLE_TYPES.contains(row.getType())) {
            return false;
        }
        if (row.getUpdatedAt() != null && !row.getUpdatedAt().before(cutoff)) {
            return false;
        }
        if (row.getProcessingStartedAt() != null && !row.getProcessingStartedAt().before(cutoff)) {
            return false;
        }
        return !pendingOutbox && outboxCount >= maxRecoveries;
    }
}
