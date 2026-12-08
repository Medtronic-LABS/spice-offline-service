package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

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
import com.mdtlabs.coreplatform.offlineservice.reliability.OfflineSyncPublishMode;

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

/**
 * Re-queues offline sync rows that the outbox already owns and that then stayed InProgress. A row
 * with no {@code offline_sync_outbox} entry was saved before that mechanism and is left as it is:
 * this job does not create the first outbox entry, reset the row, or republish it - except in
 * {@link OfflineSyncPublishMode#DIRECT_WITH_OUTBOX_FALLBACK}. There a confirmed direct publish writes
 * no outbox entry, so a row whose publish was lost (the pod died between commit and publish) has none
 * either. Such a row is recovered while it is no more than
 * {@code app.outbox.sweeper.no-outbox-max-age-minutes} past the lane's stuck threshold (created at or
 * after {@code now - (stuck-minutes + no-outbox-max-age-minutes)}), so a pre-UHIS-3190 row that has sat
 * InProgress for days is still left alone. A row whose direct publish was confirmed
 * ({@link DirectPublishConfirmations}) and that no consumer has claimed yet is skipped: its message is
 * waiting in the queue, not lost. A confirmed row that a consumer claimed and then left InProgress is
 * recovered. Its first recovery becomes its first outbox entry, and the
 * usual recovery cap applies from there. A later entry is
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
    private final DirectPublishConfirmations confirmations;

    @Value("${app.outbox.sweeper.stuck-minutes:10}")
    private int stuckMinutes = 10;

    @Value("${app.outbox.sweeper.migration-stuck-minutes:60}")
    private int migrationStuckMinutes = 60;

    @Value("${app.outbox.sweeper.batch-size:50}")
    private int batchSize = 50;

    @Value("${app.outbox.sweeper.max-recoveries:5}")
    private int maxRecoveries = 5;

    /**
     * How long past the lane's stuck threshold a row with no outbox entry stays recoverable, in the
     * direct-publish mode. Measured from the threshold rather than from now, so the migration lane, whose
     * threshold is itself 60 minutes, still gets a window.
     */
    @Value("${app.outbox.sweeper.no-outbox-max-age-minutes:60}")
    private int noOutboxMaxAgeMinutes = 60;

    /**
     * Direct-publish feature flag, {@code app.outbox.direct-publish.enabled}. Off, rows without an outbox
     * entry are never recovered, as before. This bean exists only with the UHIS-3190 flag on.
     */
    @Value(OfflineSyncPublishMode.DIRECT_PUBLISH_ENABLED_PROPERTY)
    private boolean directPublishEnabled;

    public StuckOfflineSyncSweeper(OfflineSyncRepository offlineSyncRepository,
                                   OfflineSyncOutboxRepository outboxRepository,
                                   OfflineSyncOutboxService outboxService,
                                   OfflineSyncQueueMessageFactory messageFactory,
                                   OfflineSyncPublishMetrics metrics,
                                   ProducerService producerService,
                                   DirectPublishConfirmations confirmations) {
        this.offlineSyncRepository = offlineSyncRepository;
        this.outboxRepository = outboxRepository;
        this.outboxService = outboxService;
        this.messageFactory = messageFactory;
        this.metrics = metrics;
        this.producerService = producerService;
        this.confirmations = confirmations;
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
            boolean includeNoOutbox = directPublishMode();
            Date noOutboxCreatedAfter = cutoffFor(laneStuckMinutes + Math.max(noOutboxMaxAgeMinutes, 0));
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
            Date noOutboxWindow = includeNoOutbox ? noOutboxCreatedAfter : null;
            for (OfflineSync row : stuck) {
                recover(row, cutoff, lane, noOutboxWindow);
            }
            if (includeNoOutbox && maxRecoveries > 0) {
                List<OfflineSync> lost = offlineSyncRepository.findStuckQueueableWithoutOutbox(QUEUEABLE_TYPES,
                        cutoff, noOutboxCreatedAfter, migration, hasMigrationDevices, laneDeviceIds,
                        PageRequest.of(0, batchSize));
                for (OfflineSync row : withoutConfirmedWaitingRows(lost, lane)) {
                    recover(row, cutoff, lane, noOutboxWindow);
                }
            }
        } catch (RuntimeException ex) {
            metrics.sweeperFailure(lane);
            Logger.logWarn(StringUtil.concatString(Constants.LOG_SWEEPER_PREFIX, "sweep failed lane=", lane,
                    Constants.LOG_REASON, String.valueOf(ex.getMessage())));
        }
    }

    /**
     * Drops the rows whose direct publish was confirmed and that no consumer has claimed: their message is
     * still in the queue. A row a consumer has claimed ({@code processing_started_at} set, and past the
     * stuck threshold, or the query would not have returned it) was received and then left InProgress, so it
     * is kept. When Redis cannot be read, the unclaimed rows wait for the next run instead of risking a
     * second publish; they stay inside the window for {@code no-outbox-max-age-minutes}.
     */
    private List<OfflineSync> withoutConfirmedWaitingRows(List<OfflineSync> rows, String lane) {
        List<Long> unclaimed = rows.stream().filter(row -> Objects.isNull(row.getProcessingStartedAt()))
                .map(OfflineSync::getId).toList();
        if (unclaimed.isEmpty()) {
            return rows;
        }
        Set<Long> skip;
        try {
            skip = confirmations.confirmedAmong(unclaimed);
        } catch (RuntimeException ex) {
            metrics.sweeperFailure(lane);
            Logger.logWarn(StringUtil.concatString(Constants.LOG_SWEEPER_PREFIX,
                    Constants.LOG_SWEEPER_CONFIRMATIONS_UNAVAILABLE, lane,
                    Constants.LOG_REASON, String.valueOf(ex.getMessage())));
            skip = new HashSet<>(unclaimed);
        }
        if (skip.isEmpty()) {
            return rows;
        }
        Set<Long> skipped = skip;
        return rows.stream().filter(row -> !skipped.contains(row.getId())).toList();
    }

    private boolean directPublishMode() {
        return OfflineSyncPublishMode.resolve(true, directPublishEnabled)
                == OfflineSyncPublishMode.DIRECT_WITH_OUTBOX_FALLBACK;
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

    private void recover(OfflineSync row, Date cutoff, String lane, Date noOutboxCreatedAfter) {
        long existing = outboxRepository.countByOfflineSyncId(row.getId());
        boolean pending = outboxRepository.existsByOfflineSyncIdAndPublishStatus(row.getId(), Constants.OUTBOX_PENDING);
        if (!eligible(row, cutoff, pending, existing, maxRecoveries, noOutboxCreatedAfter)) {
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
        return eligible(row, cutoff, pendingOutbox, outboxCount, maxRecoveries, null);
    }

    /**
     * The same rule as {@code OfflineSyncRepository#findStuckQueueable} and, for a count of zero,
     * {@code findStuckQueueableWithoutOutbox}. A count of zero is eligible only
     * when {@code noOutboxCreatedAfter} is given (the direct-publish mode) and the row was created at or
     * after it; a row without a creation time is not.
     *
     * @param noOutboxCreatedAfter - the oldest creation time a row with no outbox entry may have, or null
     *                             when such rows are never recovered
     */
    static boolean eligible(OfflineSync row, Date cutoff, boolean pendingOutbox, long outboxCount, int maxRecoveries,
                            Date noOutboxCreatedAfter) {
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
        if (pendingOutbox || outboxCount >= maxRecoveries) {
            return false;
        }
        return outboxCount > 0 || createdAtOrAfter(row, noOutboxCreatedAfter);
    }

    private static boolean createdAtOrAfter(OfflineSync row, Date earliest) {
        return earliest != null && row.getCreatedAt() != null && !row.getCreatedAt().before(earliest);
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
