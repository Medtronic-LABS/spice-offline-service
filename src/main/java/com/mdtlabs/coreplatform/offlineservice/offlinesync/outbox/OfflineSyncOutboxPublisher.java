package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.producer.ConfirmedMessage;
import com.mdtlabs.coreplatform.offlineservice.producer.DispatchedConfirm;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

import jakarta.annotation.PreDestroy;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

/**
 * Publishes pending outbox rows after the database transaction commits. One run keeps claiming
 * until the due rows are gone or {@code app.outbox.publisher.max-batches} is reached. Within a
 * claim every message is handed to the binder first, and each confirm is awaited afterwards, so
 * the broker round trip is one wait per batch. A row is marked {@code PUBLISHED} only after its
 * own confirm. {@code StreamBridge.send} returning true is only the binding accepting the message.
 */
@Component
@ConditionalOnRabbitMqReliability
public class OfflineSyncOutboxPublisher {

    private final OfflineSyncOutboxClaimService claimService;
    private final OfflineSyncOutboxService outboxService;
    private final OfflineSyncQueueMessageFactory messageFactory;
    private final ProducerService producerService;
    private final OfflineSyncPublishMetrics metrics;
    private final PublishFailureClassifier classifier = new PublishFailureClassifier();
    private final ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "offline-sync-outbox");
        thread.setDaemon(true);
        return thread;
    });

    @Value("${cloud.aws.sqs.url.requestQueue}")
    private String requestQueueURL;

    @Value("${app.outbox.publisher.batch-size:100}")
    private int batchSize = 100;

    @Value("${app.outbox.publisher.max-batches:50}")
    private int maxBatches = 50;

    @Value("${app.outbox.publisher.lease-seconds:30}")
    private int leaseSeconds = 30;

    @Value("${app.outbox.max-nack-attempts:8}")
    private int maxNackAttempts = 8;

    public OfflineSyncOutboxPublisher(OfflineSyncOutboxClaimService claimService,
                                      OfflineSyncOutboxService outboxService,
                                      OfflineSyncQueueMessageFactory messageFactory,
                                      ProducerService producerService,
                                      OfflineSyncPublishMetrics metrics) {
        this.claimService = claimService;
        this.outboxService = outboxService;
        this.messageFactory = messageFactory;
        this.producerService = producerService;
        this.metrics = metrics;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void afterCommit(OfflineSyncOutboxPendingEvent event) {
        executor.execute(this::publishPending);
    }

    @Scheduled(fixedDelayString = "${app.outbox.publisher.delay-ms:1000}")
    @SchedulerLock(name = "TaskScheduler_offlineSyncOutbox",
            lockAtLeastFor = "${app.outbox.publisher.lock-at-least:PT1S}",
            lockAtMostFor = "${app.outbox.publisher.lock-at-most:PT2M}")
    public void publishPendingScheduled() {
        publishPending();
    }

    public void publishPending() {
        synchronized (this) {
            int limit = OfflineSyncOutboxClaimService.batchLimit(batchSize);
            int batches = Math.max(maxBatches, 1);
            for (int batch = 0; batch < batches; batch++) {
                Date leaseUntil = Date.from(Instant.now().plusSeconds(leaseSeconds));
                List<OfflineSyncOutbox> claimed = claimService.claimPending(new Date(), leaseUntil, limit);
                if (claimed.isEmpty()) {
                    return;
                }
                boolean brokerAccepting = publishClaimed(claimed);
                if (!brokerAccepting || claimed.size() < limit) {
                    return;
                }
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdown();
    }

    /**
     * @return false when the broker is unreachable or a confirm timed out, so this run stops claiming
     */
    private boolean publishClaimed(List<OfflineSyncOutbox> claimed) {
        List<InFlight> inFlight = new ArrayList<>();
        boolean stop = false;
        String stopReason = null;
        PublishFailureClassifier.Kind stopKind = PublishFailureClassifier.Kind.CONNECTION;
        for (OfflineSyncOutbox row : claimed) {
            if (stop) {
                recordFailure(row, stopReason, stopKind);
                continue;
            }
            try {
                inFlight.add(new InFlight(row, producerService.dispatchConfirmed(messageFor(row))));
            } catch (RuntimeException | JsonProcessingException ex) {
                PublishFailureClassifier.Kind kind = classifier.classify(ex);
                recordFailure(row, ex.getMessage(), kind);
                if (classifier.abortsBatch(kind)) {
                    stop = true;
                    stopReason = ex.getMessage();
                    stopKind = kind;
                }
            }
        }
        long deadline = producerService.confirmDeadline();
        long confirmStarted = System.nanoTime();
        for (InFlight sent : inFlight) {
            try {
                producerService.awaitConfirmed(sent.dispatched(), deadline);
                outboxService.markPublished(sent.row().getId());
                metrics.outboxPublished(producerService.laneOf(sent.row().getDestination()));
            } catch (RuntimeException ex) {
                PublishFailureClassifier.Kind kind = classifier.classify(ex);
                recordFailure(sent.row(), ex.getMessage(), kind);
                if (classifier.abortsBatch(kind)) {
                    stop = true;
                }
            }
        }
        if (!inFlight.isEmpty()) {
            metrics.recordConfirmWait(System.nanoTime() - confirmStarted);
        }
        return !stop;
    }

    private ConfirmedMessage messageFor(OfflineSyncOutbox row) throws JsonProcessingException {
        Map<String, Object> headers = messageFactory.headersOf(row.getMessageBody());
        Object groupId = headers.get(Constants.FIELD_MESSAGE_GROUP_ID);
        String messageGroupId = groupId == null ? Instant.now().toString() : String.valueOf(groupId);
        return new ConfirmedMessage(row.getDestination(), row.getMessageBody(), messageGroupId, headers,
                requestQueueURL);
    }

    private record InFlight(OfflineSyncOutbox row, DispatchedConfirm dispatched) {
    }

    private void recordFailure(OfflineSyncOutbox row, String reason, PublishFailureClassifier.Kind kind) {
        int nextAttempt = row.getAttemptCount() + 1;
        String lane = producerService.laneOf(row.getDestination());
        Logger.logWarn(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX, "publish failed",
                " traceId=", String.valueOf(row.getTraceId()),
                " offlineSyncId=", String.valueOf(row.getOfflineSyncId()),
                Constants.LOG_TXN_ID, String.valueOf(row.getTxnId()),
                " outboxId=", String.valueOf(row.getId()),
                " destination=", String.valueOf(row.getDestination()),
                " lane=", String.valueOf(lane),
                " attempt=", String.valueOf(nextAttempt),
                " reason=", String.valueOf(reason)));
        metrics.publishFailure(kind, lane);
        if (classifier.failsPermanently(kind, nextAttempt, maxNackAttempts)) {
            outboxService.markFailed(row.getId(), reason);
            return;
        }
        outboxService.scheduleRetry(row.getId(), reason);
        metrics.outboxRetry(lane);
    }
}
