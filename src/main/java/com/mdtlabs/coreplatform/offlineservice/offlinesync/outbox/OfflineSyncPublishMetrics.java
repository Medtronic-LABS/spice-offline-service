package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;

/**
 * Low-cardinality counters and gauges for publish and recovery. Record ids, payloads, and
 * exception text are never used as tags. Gauges read a snapshot refreshed on a schedule, so a
 * Prometheus scrape does not query the database. No-op when the process has no {@link MeterRegistry}.
 */
@Component
@ConditionalOnRabbitMqReliability
public class OfflineSyncPublishMetrics {

    static final String PUBLISH_FAILURE = "offline.sync.publish.failure";
    static final String PUBLISH_NACK = "offline.sync.publish.nack";
    static final String OUTBOX_PUBLISHED = "offline.sync.outbox.published";
    static final String DIRECT_PUBLISHED = "offline.sync.direct.published";
    static final String PUBLISH_FALLBACK = "offline.sync.publish.fallback";
    static final String OUTBOX_RETRY = "offline.sync.outbox.retry";
    static final String SWEEPER_RECOVERED = "offline.sync.sweeper.recovered";
    static final String SWEEPER_FAILURE = "offline.sync.sweeper.failure";
    static final String CONFIRM_WAIT = "offline.sync.publish.confirm";
    static final String OUTBOX_PENDING = "offline.sync.outbox.pending";
    static final String OUTBOX_PENDING_ELIGIBLE = "offline.sync.outbox.pending.eligible";
    static final String OUTBOX_PENDING_OLDEST_SECONDS = "offline.sync.outbox.pending.oldest";
    static final String OUTBOX_FAILED = "offline.sync.outbox.failed";
    static final String IN_PROGRESS_STUCK = "offline.sync.inprogress.stuck";
    private static final String REASON = "reason";
    private static final String LANE = "lane";

    private final MeterRegistry registry;
    private final OfflineSyncMetricsSampler sampler;
    private final AtomicReference<OfflineSyncMetricsSnapshot> snapshot =
            new AtomicReference<>(OfflineSyncMetricsSnapshot.EMPTY);

    @Value("${app.outbox.metrics.stuck-minutes:15}")
    private long stuckMinutes = 15;

    public OfflineSyncPublishMetrics(ObjectProvider<MeterRegistry> registries, OfflineSyncMetricsSampler sampler) {
        this.registry = registries.getIfAvailable();
        this.sampler = sampler;
        if (registry != null) {
            register(OUTBOX_PENDING, "PENDING outbox rows, including those waiting for a retry or lease",
                    OfflineSyncMetricsSnapshot::pending);
            register(OUTBOX_PENDING_ELIGIBLE, "PENDING outbox rows the publisher may claim now",
                    OfflineSyncMetricsSnapshot::eligible);
            Gauge.builder(OUTBOX_PENDING_OLDEST_SECONDS, snapshot, current -> current.get().oldestSeconds())
                    .description("Age in seconds of the oldest PENDING outbox row that is eligible to publish")
                    .baseUnit("seconds")
                    .register(registry);
            register(OUTBOX_FAILED, "Outbox rows that will not be retried", OfflineSyncMetricsSnapshot::failed);
            register(IN_PROGRESS_STUCK, "InProgress offline_sync rows last updated more than the stuck threshold ago",
                    OfflineSyncMetricsSnapshot::stuck);
        }
    }

    @PostConstruct
    void refreshOnStartup() {
        refresh();
    }

    @Scheduled(fixedDelayString = "${app.outbox.metrics.refresh-ms:15000}")
    public void refresh() {
        try {
            DateWindow window = window();
            snapshot.set(sampler.sample(window.now(), window.stuckBefore()));
        } catch (RuntimeException ex) {
            Logger.logWarn("offline sync metrics refresh failed: " + ex.getMessage());
        }
    }

    /**
     * How long this batch waited for its publisher confirms. One sample per claim, not per message.
     */
    public void recordConfirmWait(long nanos) {
        if (registry == null || nanos < 0) {
            return;
        }
        registry.timer(CONFIRM_WAIT).record(nanos, TimeUnit.NANOSECONDS);
    }

    /**
     * Every counter carries a {@code lane} tag ({@code field} or {@code migration}), so a migration
     * nack or a stuck migration batch is visible without being averaged into field traffic.
     */
    public void publishFailure(PublishFailureClassifier.Kind kind, String lane) {
        String reason = kind.name().toLowerCase(Locale.ROOT);
        increment(PUBLISH_FAILURE, reason, lane);
        if (kind == PublishFailureClassifier.Kind.NACK || kind == PublishFailureClassifier.Kind.RETURNED) {
            increment(PUBLISH_NACK, reason, lane);
        }
    }

    public void outboxPublished(String lane) {
        increment(OUTBOX_PUBLISHED, Constants.METRIC_REASON_PUBLISHED, lane);
    }

    /**
     * A new row was published directly and confirmed by the broker, so no outbox row was written.
     * Tagged by lane only: a direct publish has a single outcome.
     */
    public void directPublished(String lane) {
        if (registry == null) {
            return;
        }
        registry.counter(DIRECT_PUBLISHED, LANE, lane).increment();
    }

    /**
     * A direct publish failed with a retryable error and the message was stored in the outbox. The
     * reason tag is the failure kind, as for {@link #publishFailure}.
     */
    public void publishFallback(PublishFailureClassifier.Kind kind, String lane) {
        increment(PUBLISH_FALLBACK, kind.name().toLowerCase(Locale.ROOT), lane);
    }

    /**
     * A message was stored in the outbox without a broker attempt, because the circuit was open or an
     * earlier message of the same request found the broker unreachable.
     */
    public void publishFallbackSkipped(String lane) {
        increment(PUBLISH_FALLBACK, Constants.METRIC_REASON_SKIPPED, lane);
    }

    /**
     * A direct publish that was sent but whose confirm timed out. It is not stored in the outbox, because the
     * broker may already hold it; the sweeper recovers the row only if it stays InProgress.
     */
    public void publishUnconfirmed(String lane) {
        increment(PUBLISH_FALLBACK, Constants.METRIC_REASON_UNCONFIRMED, lane);
    }

    public void outboxRetry(String lane) {
        increment(OUTBOX_RETRY, "retry", lane);
    }

    public void sweeperRecovered(String lane) {
        increment(SWEEPER_RECOVERED, "recovered", lane);
    }

    public void sweeperFailure(String lane) {
        increment(SWEEPER_FAILURE, "failure", lane);
    }

    private void register(String name, String description,
                          java.util.function.ToLongFunction<OfflineSyncMetricsSnapshot> value) {
        Gauge.builder(name, snapshot, current -> value.applyAsLong(current.get()))
                .description(description)
                .register(registry);
    }

    private DateWindow window() {
        Instant now = Instant.now();
        return new DateWindow(java.util.Date.from(now),
                java.util.Date.from(now.minus(Math.max(stuckMinutes, 1), ChronoUnit.MINUTES)));
    }

    private void increment(String name, String reason, String lane) {
        if (registry == null) {
            return;
        }
        registry.counter(name, REASON, reason, LANE, lane).increment();
    }

    private record DateWindow(java.util.Date now, java.util.Date stuckBefore) {
    }
}
