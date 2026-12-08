package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.producer.ConfirmedMessage;
import com.mdtlabs.coreplatform.offlineservice.producer.DispatchedConfirm;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;
import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import com.mdtlabs.coreplatform.offlineservice.reliability.OfflineSyncPublishMode;

/**
 * Publishes newly ingested offline sync rows straight to RabbitMQ, in
 * {@link OfflineSyncPublishMode#DIRECT_WITH_OUTBOX_FALLBACK}. Called on the request thread after the
 * ingest transaction has committed, so a message is never sent for a row that is not durable.
 *
 * <p>Rows go out in batches of {@link Constants#TEN}, the batch size of the original publish. Within a
 * batch every message is handed to the binder first and each publisher confirm is awaited afterwards,
 * against one deadline, the same way {@link OfflineSyncOutboxPublisher} does.
 *
 * <ul>
 * <li><b>Ack:</b> no outbox row. The ids of a batch's acknowledged rows are recorded once in
 * {@link DirectPublishConfirmations}, so the sweeper knows these rows are not lost.</li>
 * <li><b>Send did not complete</b> (connection refused, unknown host, any failure while handing the
 * message over) <b>or the broker refused it</b> (nack, returned) <b>or an unknown error</b>: the message is
 * stored as a pending outbox row, which the existing outbox publisher and sweeper re-send.</li>
 * <li><b>Sent, but the confirm timed out:</b> the broker may already hold the message, so it is not stored
 * in the outbox and no confirmation is recorded. If it was really lost, the row stays InProgress and the
 * sweeper recovers it after the lane's stuck threshold.</li>
 * <li><b>Non-retryable failure</b> ({@link PublishFailureClassifier.Kind#PERMANENT}): no outbox row and
 * no retry; the offline sync row is marked Failed while it is still InProgress.</li>
 * <li><b>Connection or timeout:</b> the broker is treated as down. The rest of the request goes to the
 * outbox without a broker attempt and the circuit opens for {@code app.outbox.direct-publish.circuit-open-ms},
 * so other requests do not each wait for a confirm timeout.</li>
 * </ul>
 *
 * <p>When the circuit window ends, exactly one caller probes the broker; the others keep using the
 * outbox until that probe is acknowledged. A broker failure never fails the request: the row is already
 * committed and its message is either confirmed or in the outbox. If even the outbox insert fails, the
 * error is logged and the stuck-row sweeper recovers the row.
 *
 * <p>A message is therefore never stored in the outbox once it may have reached the broker. A second
 * publish remains possible only through the sweeper, for a row whose confirm timed out, or whose
 * confirmation could not be written to Redis, and that is still waiting in the queue past the stuck
 * threshold; the consumer's processing claim and txnId checks make that delivery harmless.
 */
@Component
@ConditionalOnRabbitMqReliability
public class OfflineSyncDirectPublisher {

    /** {@link #circuitOpenUntil} value while the circuit is closed. */
    private static final long CIRCUIT_CLOSED = Long.MIN_VALUE;

    private final ProducerService producerService;
    private final OfflineSyncQueueMessageFactory messageFactory;
    private final OfflineSyncOutboxService outboxService;
    private final OfflineSyncPublishMetrics metrics;
    private final DirectPublishConfirmations confirmations;
    private final PublishFailureClassifier classifier = new PublishFailureClassifier();
    private final LongSupplier nanoClock;

    /** {@link System#nanoTime()} until which direct publishing is skipped, or {@link #CIRCUIT_CLOSED}. */
    private final AtomicLong circuitOpenUntil = new AtomicLong(CIRCUIT_CLOSED);

    @Value("${cloud.aws.sqs.url.requestQueue}")
    private String requestQueueURL;

    @Value("${app.outbox.direct-publish.circuit-open-ms:10000}")
    private long circuitOpenMs = 10000;

    @Autowired
    public OfflineSyncDirectPublisher(ProducerService producerService, OfflineSyncQueueMessageFactory messageFactory,
                                      OfflineSyncOutboxService outboxService, OfflineSyncPublishMetrics metrics,
                                      DirectPublishConfirmations confirmations) {
        this(producerService, messageFactory, outboxService, metrics, confirmations, System::nanoTime);
    }

    /** Lets a test move the clock that times the circuit window. */
    OfflineSyncDirectPublisher(ProducerService producerService, OfflineSyncQueueMessageFactory messageFactory,
                               OfflineSyncOutboxService outboxService, OfflineSyncPublishMetrics metrics,
                               DirectPublishConfirmations confirmations, LongSupplier nanoClock) {
        this.producerService = producerService;
        this.messageFactory = messageFactory;
        this.outboxService = outboxService;
        this.metrics = metrics;
        this.confirmations = confirmations;
        this.nanoClock = nanoClock;
    }

    /**
     * Publishes the committed rows of one sync request.
     *
     * @param rows     - the persisted rows, each with its id
     * @param deviceId - the request's deviceId. One request has one deviceId, so it picks the lane of
     *                 every row (UHIS-3069), as it does for an outbox row.
     */
    public void publish(List<OfflineSync> rows, String deviceId) {
        if (Objects.isNull(rows) || rows.isEmpty()) {
            return;
        }
        String binding = producerService.bindingFor(deviceId);
        Route route = new Route(binding, producerService.laneOf(binding), deviceId, Instant.now().toString());
        String skipReason = null;
        for (int start = Constants.ZERO; start < rows.size(); start += Constants.TEN) {
            List<OfflineSync> batch = rows.subList(start, Math.min(start + Constants.TEN, rows.size()));
            if (Objects.isNull(skipReason) && !allowDirect()) {
                skipReason = Constants.DIRECT_PUBLISH_CIRCUIT_OPEN;
            }
            if (Objects.nonNull(skipReason)) {
                for (OfflineSync row : batch) {
                    storeWithoutAttempt(row, route, skipReason);
                }
            } else {
                skipReason = publishBatch(batch, route);
            }
        }
    }

    /**
     * True while the circuit is open, or while one caller is probing after the window ended.
     */
    boolean isCircuitOpen() {
        long until = circuitOpenUntil.get();
        return until != CIRCUIT_CLOSED && nanoClock.getAsLong() - until < 0;
    }

    /**
     * @return the broker failure that stopped this batch, or null when the broker stayed reachable
     */
    private String publishBatch(List<OfflineSync> batch, Route route) {
        List<InFlight> inFlight = new ArrayList<>();
        String abortReason = null;
        for (OfflineSync row : batch) {
            if (Objects.nonNull(abortReason)) {
                storeWithoutAttempt(row, route, abortReason);
            } else {
                abortReason = dispatch(row, route, inFlight);
            }
        }
        long deadline = producerService.confirmDeadline();
        List<Long> confirmed = new ArrayList<>();
        for (InFlight sent : inFlight) {
            String failure = awaitConfirm(sent, route, deadline, confirmed);
            if (Objects.isNull(abortReason)) {
                abortReason = failure;
            }
        }
        recordConfirmed(confirmed, route);
        return abortReason;
    }

    /**
     * Leaves the sweeper a marker for each acknowledged row. A Redis failure does not fail the request: the
     * message is already with the broker, and the worst case is that the sweeper publishes a row that is
     * still waiting in the queue a second time.
     */
    private void recordConfirmed(List<Long> confirmed, Route route) {
        if (confirmed.isEmpty()) {
            return;
        }
        try {
            confirmations.markConfirmed(confirmed);
        } catch (RuntimeException ex) {
            Logger.logWarn(StringUtil.concatString(Constants.LOG_DIRECT_PUBLISH_PREFIX,
                    Constants.LOG_DIRECT_PUBLISH_MARKER_FAILED, String.valueOf(confirmed),
                    Constants.LOG_LANE, route.lane(), Constants.LOG_REASON, describe(ex)));
        }
    }

    private String dispatch(OfflineSync row, Route route, List<InFlight> inFlight) {
        String body;
        try {
            body = messageFactory.toMessageBody(row, route.groupId());
        } catch (JsonProcessingException ex) {
            return handleFailure(row, null, route, ex, false);
        }
        try {
            ConfirmedMessage message = new ConfirmedMessage(route.binding(), body, route.groupId(),
                    messageFactory.headersFor(row, route.groupId()), requestQueueURL);
            inFlight.add(new InFlight(row, body, producerService.dispatchConfirmed(message)));
            return null;
        } catch (RuntimeException ex) {
            return handleFailure(row, body, route, ex, false);
        }
    }

    private String awaitConfirm(InFlight sent, Route route, long deadline, List<Long> confirmed) {
        try {
            producerService.awaitConfirmed(sent.dispatched(), deadline);
        } catch (RuntimeException ex) {
            return handleFailure(sent.row(), sent.body(), route, ex, true);
        }
        closeCircuit();
        metrics.directPublished(route.lane());
        confirmed.add(sent.row().getId());
        return null;
    }

    /**
     * @param sent - true when the message was handed to the broker and only its confirm failed
     * @return the failure text when it means the broker is unreachable (the request stops trying it),
     * otherwise null
     */
    private String handleFailure(OfflineSync row, String body, Route route, Exception error, boolean sent) {
        PublishFailureClassifier.Kind kind = classifier.classify(error);
        String reason = describe(error);
        metrics.publishFailure(kind, route.lane());
        if (kind == PublishFailureClassifier.Kind.PERMANENT || Objects.isNull(body)) {
            failPermanently(row, route, kind, reason);
            return null;
        }
        if (sent && kind == PublishFailureClassifier.Kind.TIMEOUT) {
            // The broker may hold the message already; an outbox copy would publish it a second time.
            Logger.logWarn(describeRow(Constants.LOG_DIRECT_PUBLISH_UNCONFIRMED, row, route, kind, reason));
            metrics.publishUnconfirmed(route.lane());
            openCircuit(reason);
            return reason;
        }
        Logger.logWarn(describeRow(Constants.LOG_DIRECT_PUBLISH_FALLBACK, row, route, kind, reason));
        metrics.publishFallback(kind, route.lane());
        store(row, body, route, reason);
        if (classifier.abortsBatch(kind)) {
            openCircuit(reason);
            return reason;
        }
        return null;
    }

    /**
     * Stores a row in the outbox without a broker attempt: the circuit is open, or an earlier message of
     * this request found the broker unreachable.
     */
    private void storeWithoutAttempt(OfflineSync row, Route route, String reason) {
        String body;
        try {
            body = messageFactory.toMessageBody(row, route.groupId());
        } catch (JsonProcessingException ex) {
            metrics.publishFailure(PublishFailureClassifier.Kind.PERMANENT, route.lane());
            failPermanently(row, route, PublishFailureClassifier.Kind.PERMANENT, describe(ex));
            return;
        }
        Logger.logWarn(describeRow(Constants.LOG_DIRECT_PUBLISH_SKIPPED, row, route, null, reason));
        metrics.publishFallbackSkipped(route.lane());
        store(row, body, route, reason);
    }

    private void store(OfflineSync row, String body, Route route, String reason) {
        try {
            outboxService.enqueueFallback(row.getId(), body, String.valueOf(row.getId()), row.getTxnId(),
                    route.deviceId(), reason);
        } catch (RuntimeException ex) {
            // The row is committed InProgress, so it is not lost: the sweeper re-queues it.
            Logger.logError(describeRow(Constants.LOG_DIRECT_PUBLISH_OUTBOX_FAILED, row, route, null,
                    describe(ex)), ex);
        }
    }

    private void failPermanently(OfflineSync row, Route route, PublishFailureClassifier.Kind kind, String reason) {
        Logger.logWarn(describeRow(Constants.LOG_DIRECT_PUBLISH_PERMANENT, row, route, kind, reason));
        try {
            outboxService.failWithoutRetry(row.getId(), reason);
        } catch (RuntimeException ex) {
            Logger.logError(describeRow(Constants.LOG_DIRECT_PUBLISH_PERMANENT, row, route, kind, describe(ex)), ex);
        }
    }

    /**
     * Lets a caller publish directly. While the window is open nobody does. When it has ended, the
     * compare-and-set lets exactly one caller through as the probe and re-arms the window for the rest;
     * the probe's ack closes the circuit, its failure keeps it open.
     */
    private boolean allowDirect() {
        long until = circuitOpenUntil.get();
        if (until == CIRCUIT_CLOSED) {
            return true;
        }
        long now = nanoClock.getAsLong();
        if (now - until < 0) {
            return false;
        }
        return circuitOpenUntil.compareAndSet(until, now + openNanos());
    }

    private void openCircuit(String reason) {
        long previous = circuitOpenUntil.getAndSet(nanoClock.getAsLong() + openNanos());
        if (previous == CIRCUIT_CLOSED) {
            Logger.logWarn(StringUtil.concatString(Constants.LOG_DIRECT_PUBLISH_PREFIX,
                    Constants.LOG_DIRECT_PUBLISH_CIRCUIT_OPENED, String.valueOf(circuitOpenMs),
                    Constants.LOG_REASON, reason));
        }
    }

    private void closeCircuit() {
        if (circuitOpenUntil.get() != CIRCUIT_CLOSED && circuitOpenUntil.getAndSet(CIRCUIT_CLOSED) != CIRCUIT_CLOSED) {
            Logger.logInfo(StringUtil.concatString(Constants.LOG_DIRECT_PUBLISH_PREFIX,
                    Constants.LOG_DIRECT_PUBLISH_CIRCUIT_CLOSED));
        }
    }

    private long openNanos() {
        return TimeUnit.MILLISECONDS.toNanos(Math.max(circuitOpenMs, Constants.ZERO));
    }

    private static String describe(Exception error) {
        return Objects.toString(error.getMessage(), error.getClass().getSimpleName());
    }

    private static String describeRow(String event, OfflineSync row, Route route, PublishFailureClassifier.Kind kind,
                                      String reason) {
        return StringUtil.concatString(Constants.LOG_DIRECT_PUBLISH_PREFIX, event,
                Constants.LOG_TRACE_ID, String.valueOf(row.getId()),
                Constants.LOG_OFFLINE_SYNC_ID, String.valueOf(row.getId()),
                Constants.LOG_TXN_ID, String.valueOf(row.getTxnId()),
                Constants.LOG_LANE, route.lane(),
                Constants.LOG_KIND, String.valueOf(kind),
                Constants.LOG_REASON, reason);
    }

    /** Where one request's messages go: producer binding, its lane, the request's deviceId and message group. */
    private record Route(String binding, String lane, String deviceId, String groupId) {
    }

    private record InFlight(OfflineSync row, String body, DispatchedConfirm dispatched) {
    }
}
