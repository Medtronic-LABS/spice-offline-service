package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.time.Instant;
import java.util.Date;
import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.commonservice.common.exception.ServicesException;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

/**
 * Saves an offline sync row and its outbox entry in one transaction, and updates publish state
 * in short transactions that are not held open across the broker call.
 */
@Service
@ConditionalOnRabbitMqReliability
public class OfflineSyncOutboxService {

    private static final int ERROR_MAX = 1000;

    private final OfflineSyncRepository offlineSyncRepository;
    private final OfflineSyncOutboxRepository outboxRepository;
    private final OfflineSyncQueueMessageFactory messageFactory;
    private final ApplicationEventPublisher eventPublisher;
    private final OfflineSyncOutboxInserter outboxInserter;
    private final ProducerService producerService;

    @Value("${app.outbox.initial-backoff-ms:1000}")
    private long initialBackoffMs = 1000;

    @Value("${app.outbox.max-backoff-ms:60000}")
    private long maxBackoffMs = 60000;

    public OfflineSyncOutboxService(OfflineSyncRepository offlineSyncRepository,
                                    OfflineSyncOutboxRepository outboxRepository,
                                    OfflineSyncQueueMessageFactory messageFactory,
                                    ApplicationEventPublisher eventPublisher,
                                    OfflineSyncOutboxInserter outboxInserter,
                                    ProducerService producerService) {
        this.offlineSyncRepository = offlineSyncRepository;
        this.outboxRepository = outboxRepository;
        this.messageFactory = messageFactory;
        this.eventPublisher = eventPublisher;
        this.outboxInserter = outboxInserter;
        this.producerService = producerService;
    }

    /**
     * Persists the rows and one pending outbox entry each. Rolls back both when either write fails.
     */
    @Transactional
    public List<OfflineSync> saveAllAndEnqueue(List<OfflineSync> rows) {
        List<OfflineSync> saved = offlineSyncRepository.saveAll(rows);
        enqueueSaved(saved, Instant.now().toString());
        return saved;
    }

    /**
     * Per-row fallback used after a unique txn_id collision on the batch insert.
     */
    @Transactional
    public OfflineSync saveOneAndEnqueue(OfflineSync row) {
        OfflineSync saved = offlineSyncRepository.saveAndFlush(row);
        enqueueSaved(List.of(saved), Instant.now().toString());
        return saved;
    }

    /**
     * Enqueues an existing row for an admin retry or the sweeper. The row is due immediately.
     * Returns false when a pending entry already exists, including the unique-index race between
     * two instances.
     *
     * @param deviceId - the row's {@code offline_sync.device_id}. It picks the producer binding that
     *                 is stored on the outbox row, so a replay or a recovery goes back to the lane the
     *                 row was admitted on (UHIS-3069). Never read from the current user: this runs on
     *                 an admin request or the sweeper thread.
     */
    public boolean enqueueExisting(Long offlineSyncId, String messageBody, String traceId, String txnId,
                                   String deviceId) {
        return insertPending(newPending(offlineSyncId, messageBody, traceId, txnId, deviceId, new Date(), null));
    }

    /**
     * Enqueues a consumer retry. The publisher claims it only after {@link #retryDelayMillis(int)}
     * for this attempt, so the three processing retries are spaced instead of published on the next tick.
     * The retry is addressed to the binding that {@code deviceId} resolves to, so a migration retry
     * returns to the migration queue and a field retry to the field queue.
     */
    public boolean enqueueConsumerRetry(Long offlineSyncId, String messageBody, String traceId, String txnId,
                                        String deviceId, int retryAttempts) {
        Date now = new Date();
        Date due = new Date(now.getTime() + retryDelayMillis(retryAttempts));
        return insertPending(newPending(offlineSyncId, messageBody, traceId, txnId, deviceId, now, due));
    }

    /**
     * Stores a message whose direct publish failed (or was skipped while the broker circuit is open),
     * so the existing outbox publisher re-sends it. The direct attempt counts as attempt 1, so the row
     * is due after {@link #retryDelayMillis(int)} for attempt 1 and later failures continue the same
     * backoff and nack cap. Returns false when a pending entry for the row already exists.
     *
     * @param deviceId - the row's {@code offline_sync.device_id}; picks the producer binding, as for
     *                 {@link #enqueueExisting}
     * @param error    - why the direct publish did not succeed, stored as {@code last_error}
     */
    public boolean enqueueFallback(Long offlineSyncId, String messageBody, String traceId, String txnId,
                                   String deviceId, String error) {
        Date now = new Date();
        Date due = new Date(now.getTime() + retryDelayMillis(Constants.ONE));
        OfflineSyncOutbox outbox = newPending(offlineSyncId, messageBody, traceId, txnId, deviceId, now, due);
        outbox.setAttemptCount(Constants.ONE);
        outbox.setLastError(truncate(error));
        return insertPending(outbox);
    }

    /**
     * A direct publish failed with a non-retryable error. No outbox row is written. The offline sync
     * row is marked Failed with that error only while it is still InProgress; a row the consumer has
     * already finished is left as it is.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void failWithoutRetry(Long offlineSyncId, String error) {
        String stored = truncate(error);
        failBusinessRecord(offlineSyncId, null, hasText(stored) ? stored : Constants.DIRECT_PUBLISH_PERMANENT_FAILURE);
    }

    private boolean insertPending(OfflineSyncOutbox outbox) {
        try {
            return outboxInserter.insertIfAbsent(outbox);
        } catch (DataIntegrityViolationException _) {
            Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                    "pending outbox already exists offlineSyncId=", String.valueOf(outbox.getOfflineSyncId())));
            return false;
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markPublished(Long id) {
        OfflineSyncOutbox row = outboxRepository.findById(id).orElse(null);
        if (row == null || !Constants.OUTBOX_PENDING.equals(row.getPublishStatus())) {
            return;
        }
        Date now = new Date();
        row.setPublishStatus(Constants.OUTBOX_PUBLISHED);
        row.setPublishedAt(now);
        row.setUpdatedAt(now);
        row.setLastError(null);
        // The row stays so the sweeper can count recoveries. The payload does not: request_data is the copy.
        row.setMessageBody(null);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void scheduleRetry(Long id, String error) {
        OfflineSyncOutbox row = outboxRepository.findById(id).orElse(null);
        if (row == null || !Constants.OUTBOX_PENDING.equals(row.getPublishStatus())) {
            return;
        }
        int attempt = row.getAttemptCount() + 1;
        Date now = new Date();
        row.setAttemptCount(attempt);
        row.setNextRetryAt(new Date(now.getTime() + retryDelayMillis(attempt)));
        row.setLastError(meaningfulError(row.getLastError(), error));
        row.setUpdatedAt(now);
    }

    /**
     * Stops publishing this outbox row and, when the parent is still InProgress, records the same
     * failure on {@code offline_sync}. Both writes share this transaction. A parent that is already
     * Success or Failed is left as it is. A second call finds the outbox is no longer pending and
     * does not replace the first error.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markFailed(Long id, String error) {
        OfflineSyncOutbox row = outboxRepository.findById(id).orElse(null);
        if (row == null || !Constants.OUTBOX_PENDING.equals(row.getPublishStatus())) {
            return;
        }
        Date now = new Date();
        String stored = meaningfulError(row.getLastError(), error);
        row.setAttemptCount(row.getAttemptCount() + 1);
        row.setPublishStatus(Constants.OUTBOX_FAILED);
        row.setLastError(stored);
        row.setUpdatedAt(now);
        row.setNextRetryAt(null);
        row.setMessageBody(null);
        failBusinessRecord(row.getOfflineSyncId(), row.getId(), stored);
    }

    /**
     * The sweeper has used its recovery cap for this offline sync row. Marks the latest outbox entry
     * failed when it is not already, and records that on the parent when the parent is still InProgress.
     * A pending publish is left to the publisher.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void failExhaustedRecovery(Long offlineSyncId) {
        if (outboxRepository.existsByOfflineSyncIdAndPublishStatus(offlineSyncId, Constants.OUTBOX_PENDING)) {
            return;
        }
        OfflineSyncOutbox latest = outboxRepository.findFirstByOfflineSyncIdOrderByIdDesc(offlineSyncId).orElse(null);
        String recorded = latestRecoveryError(offlineSyncId, latest);
        recordOutboxFailure(latest, recorded);
        Long outboxId = latest == null ? null : latest.getId();
        failBusinessRecord(offlineSyncId, outboxId, recorded);
        Logger.logWarn(StringUtil.concatString(Constants.LOG_SWEEPER_PREFIX,
                "recovery exhausted offlineSyncId=", String.valueOf(offlineSyncId),
                Constants.LOG_OUTBOX_ID, String.valueOf(outboxId),
                Constants.LOG_REASON, String.valueOf(recorded)));
    }

    /**
     * Delay after attempt 1 is the initial backoff, then doubles until {@code maxBackoffMs}.
     * Used for a failed publish and for a consumer processing retry.
     */
    public long retryDelayMillis(int attemptCount) {
        int exponent = Math.clamp(attemptCount - 1L, 0, 20);
        long delay = initialBackoffMs << exponent;
        if (delay < initialBackoffMs) {
            return maxBackoffMs;
        }
        return Math.min(delay, maxBackoffMs);
    }

    private void enqueueSaved(List<OfflineSync> saved, String groupId) {
        Date now = new Date();
        for (OfflineSync row : saved) {
            if (row.getId() == null) {
                throw new IllegalStateException("offline sync id missing after save");
            }
            try {
                String body = messageFactory.toMessageBody(row, groupId);
                outboxRepository.save(newPending(row.getId(), body, String.valueOf(row.getId()), row.getTxnId(),
                        row.getDeviceId(), now, null));
            } catch (JsonProcessingException ex) {
                Logger.logError(Constants.LOG_OUTBOX_PREFIX + "could not build message for " + row.getId(), ex);
                throw new ServicesException(1004);
            }
        }
        if (!saved.isEmpty()) {
            eventPublisher.publishEvent(new OfflineSyncOutboxPendingEvent());
        }
    }

    private OfflineSyncOutbox newPending(Long offlineSyncId, String messageBody, String traceId, String txnId,
                                         String deviceId, Date now, Date nextRetryAt) {
        OfflineSyncOutbox outbox = new OfflineSyncOutbox();
        outbox.setOfflineSyncId(offlineSyncId);
        outbox.setMessageBody(messageBody);
        outbox.setTraceId(traceId);
        outbox.setTxnId(txnId);
        outbox.setDestination(producerService.bindingFor(deviceId));
        outbox.setPublishStatus(Constants.OUTBOX_PENDING);
        outbox.setAttemptCount(0);
        outbox.setNextRetryAt(nextRetryAt);
        outbox.setCreatedAt(now);
        outbox.setUpdatedAt(now);
        return outbox;
    }

    private void failBusinessRecord(Long offlineSyncId, Long outboxId, String error) {
        if (offlineSyncId == null) {
            logMissingBusinessRecord(offlineSyncId, outboxId);
            return;
        }
        OfflineSync parent = offlineSyncRepository.findById(offlineSyncId).orElse(null);
        if (parent == null || parent.isDeleted()) {
            logMissingBusinessRecord(offlineSyncId, outboxId);
            return;
        }
        if (!Constants.IN_PROGRESS.equals(parent.getStatus())) {
            Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                    "left offline sync status unchanged offlineSyncId=", String.valueOf(offlineSyncId),
                    Constants.LOG_OUTBOX_ID, String.valueOf(outboxId),
                    " status=", String.valueOf(parent.getStatus())));
            return;
        }
        int updated = offlineSyncRepository.failIfInProgress(offlineSyncId, Constants.IN_PROGRESS, Constants.FAILED,
                messageFor(parent.getErrorMessage(), error));
        if (updated == 0) {
            Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                    "offline sync status changed before failure was stored offlineSyncId=",
                    String.valueOf(offlineSyncId),
                    Constants.LOG_OUTBOX_ID, String.valueOf(outboxId)));
        }
    }

    private String latestRecoveryError(Long offlineSyncId, OfflineSyncOutbox latest) {
        if (latest != null && hasText(latest.getLastError())) {
            return truncate(latest.getLastError());
        }
        OfflineSyncOutbox failed = outboxRepository
                .findFirstByOfflineSyncIdAndPublishStatusOrderByIdDesc(offlineSyncId, Constants.OUTBOX_FAILED)
                .orElse(null);
        if (failed != null && hasText(failed.getLastError())) {
            return truncate(failed.getLastError());
        }
        return Constants.OFFLINE_SYNC_RECOVERY_EXHAUSTED;
    }

    private static void recordOutboxFailure(OfflineSyncOutbox latest, String recorded) {
        if (latest == null) {
            return;
        }
        boolean changed = false;
        if (!Constants.OUTBOX_FAILED.equals(latest.getPublishStatus())) {
            latest.setPublishStatus(Constants.OUTBOX_FAILED);
            latest.setMessageBody(null);
            latest.setNextRetryAt(null);
            changed = true;
        }
        if (!hasText(latest.getLastError()) && hasText(recorded)) {
            latest.setLastError(recorded);
            changed = true;
        }
        if (changed) {
            latest.setUpdatedAt(new Date());
        }
    }

    private static void logMissingBusinessRecord(Long offlineSyncId, Long outboxId) {
        Logger.logWarn(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                "offline sync row missing for failed outbox offlineSyncId=", String.valueOf(offlineSyncId),
                Constants.LOG_OUTBOX_ID, String.valueOf(outboxId)));
    }

    /**
     * Prefers the new text. A blank new value keeps whatever was already stored.
     */
    private static String meaningfulError(String existing, String incoming) {
        String next = truncate(incoming);
        if (hasText(next)) {
            return next;
        }
        return existing;
    }

    /**
     * The recovery-cap sentence fills an empty message. It does not replace a reason already stored
     * on the business row.
     */
    private static String messageFor(String existing, String incoming) {
        String next = meaningfulError(existing, incoming);
        if (Constants.OFFLINE_SYNC_RECOVERY_EXHAUSTED.equals(next) && hasText(existing)) {
            return existing;
        }
        return next;
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    private static String truncate(String error) {
        if (error == null) {
            return null;
        }
        String trimmed = error.strip();
        if (trimmed.isEmpty()) {
            return null;
        }
        return trimmed.length() <= ERROR_MAX ? trimmed : trimmed.substring(0, ERROR_MAX);
    }
}
