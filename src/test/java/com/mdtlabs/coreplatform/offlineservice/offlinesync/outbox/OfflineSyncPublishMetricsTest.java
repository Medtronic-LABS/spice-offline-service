package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

class OfflineSyncPublishMetricsTest {

    @Test
    void countsFailuresNacksPublishesRetriesAndSweeperOutcomes() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OfflineSyncPublishMetrics metrics = metrics(registry, mock(OfflineSyncMetricsSampler.class));

        metrics.publishFailure(PublishFailureClassifier.Kind.NACK, "field");
        metrics.publishFailure(PublishFailureClassifier.Kind.CONNECTION, "migration");
        metrics.outboxPublished("field");
        metrics.outboxRetry("field");
        metrics.sweeperRecovered("migration");
        metrics.sweeperFailure("field");
        metrics.recordConfirmWait(1_000_000);

        double failures = registry.find(OfflineSyncPublishMetrics.PUBLISH_FAILURE).counters().stream()
                .mapToDouble(io.micrometer.core.instrument.Counter::count).sum();
        assertEquals(2.0, failures);
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.PUBLISH_NACK).counter().count());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PUBLISHED).counter().count());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_RETRY).counter().count());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.SWEEPER_RECOVERED).counter().count());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.SWEEPER_FAILURE).counter().count());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.CONFIRM_WAIT).timer().count());
    }

    @Test
    void countersAreTaggedWithTheLaneSoMigrationAndFieldAreSeparate() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OfflineSyncPublishMetrics metrics = metrics(registry, mock(OfflineSyncMetricsSampler.class));

        metrics.outboxPublished("field");
        metrics.outboxPublished("field");
        metrics.outboxPublished("migration");
        metrics.publishFailure(PublishFailureClassifier.Kind.NACK, "migration");

        assertEquals(2.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PUBLISHED).tag("lane", "field").counter()
                .count());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PUBLISHED).tag("lane", "migration")
                .counter().count());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.PUBLISH_NACK).tag("lane", "migration").counter()
                .count());
        assertEquals(0, registry.find(OfflineSyncPublishMetrics.PUBLISH_NACK).tag("lane", "field").counters()
                .size());
    }

    @Test
    void directPublishesAreCountedPerLaneOnly() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OfflineSyncPublishMetrics metrics = metrics(registry, mock(OfflineSyncMetricsSampler.class));

        metrics.directPublished("field");
        metrics.directPublished("field");
        metrics.directPublished("migration");

        assertEquals("offline.sync.direct.published", OfflineSyncPublishMetrics.DIRECT_PUBLISHED);
        assertEquals(2.0, registry.get(OfflineSyncPublishMetrics.DIRECT_PUBLISHED).tag("lane", "field").counter()
                .count());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.DIRECT_PUBLISHED).tag("lane", "migration")
                .counter().count());
        // One outcome only, so no reason tag: the meter has the lane tag and nothing else.
        assertEquals(1, registry.get(OfflineSyncPublishMetrics.DIRECT_PUBLISHED).tag("lane", "field").counter()
                .getId().getTags().size());
    }

    @Test
    void fallbacksAreCountedByFailureKindOrAsSkippedAndByLane() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OfflineSyncPublishMetrics metrics = metrics(registry, mock(OfflineSyncMetricsSampler.class));

        metrics.publishFallback(PublishFailureClassifier.Kind.CONNECTION, "field");
        metrics.publishFallback(PublishFailureClassifier.Kind.RETURNED, "migration");
        metrics.publishFallbackSkipped("field");
        metrics.publishFallbackSkipped("field");
        metrics.publishUnconfirmed("migration");

        assertEquals("offline.sync.publish.fallback", OfflineSyncPublishMetrics.PUBLISH_FALLBACK);
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.PUBLISH_FALLBACK).tag("reason", "connection")
                .tag("lane", "field").counter().count());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.PUBLISH_FALLBACK).tag("reason", "returned")
                .tag("lane", "migration").counter().count());
        assertEquals(2.0, registry.get(OfflineSyncPublishMetrics.PUBLISH_FALLBACK)
                .tag("reason", Constants.METRIC_REASON_SKIPPED).tag("lane", "field").counter().count());
        // Sent but not confirmed in time: counted as its own reason, not stored in the outbox.
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.PUBLISH_FALLBACK)
                .tag("reason", Constants.METRIC_REASON_UNCONFIRMED).tag("lane", "migration").counter().count());
        // A fallback is not a nack and does not touch the outbox publisher's counters.
        assertEquals(0, registry.find(OfflineSyncPublishMetrics.PUBLISH_NACK).counters().size());
        assertEquals(0, registry.find(OfflineSyncPublishMetrics.OUTBOX_RETRY).counters().size());
    }

    @Test
    void gaugesFollowTheLatestSnapshotAndKeepItWhenTheQueryFails() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OfflineSyncMetricsSampler sampler = mock(OfflineSyncMetricsSampler.class);
        when(sampler.sample(any(), any())).thenReturn(new OfflineSyncMetricsSnapshot(12, 7, 40, 2, 1))
                .thenThrow(new IllegalStateException("database unavailable"));
        OfflineSyncPublishMetrics metrics = metrics(registry, sampler);

        metrics.refresh();

        assertEquals(12.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PENDING).gauge().value());
        assertEquals(7.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PENDING_ELIGIBLE).gauge().value());
        assertEquals(40.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PENDING_OLDEST_SECONDS).gauge().value());
        assertEquals(2.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_FAILED).gauge().value());
        assertEquals(1.0, registry.get(OfflineSyncPublishMetrics.IN_PROGRESS_STUCK).gauge().value());

        assertDoesNotThrow(metrics::refresh);
        assertEquals(12.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PENDING).gauge().value());
        assertEquals(7.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PENDING_ELIGIBLE).gauge().value());
    }

    @Test
    void emptySnapshotIsZeroUntilARefresh() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        metrics(registry, mock(OfflineSyncMetricsSampler.class));

        assertEquals(0.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PENDING).gauge().value());
        assertEquals(0.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PENDING_ELIGIBLE).gauge().value());
        assertEquals(0.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_PENDING_OLDEST_SECONDS).gauge().value());
        assertEquals(0.0, registry.get(OfflineSyncPublishMetrics.OUTBOX_FAILED).gauge().value());
        assertEquals(0.0, registry.get(OfflineSyncPublishMetrics.IN_PROGRESS_STUCK).gauge().value());
    }

    @Test
    void doesNothingWhenNoRegistryIsPresent() {
        @SuppressWarnings("unchecked")
        ObjectProvider<io.micrometer.core.instrument.MeterRegistry> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(null);
        OfflineSyncPublishMetrics metrics = new OfflineSyncPublishMetrics(provider,
                mock(OfflineSyncMetricsSampler.class));

        assertDoesNotThrow(() -> metrics.publishFailure(PublishFailureClassifier.Kind.TIMEOUT, "field"));
        assertDoesNotThrow(() -> metrics.recordConfirmWait(5));
        assertDoesNotThrow(() -> metrics.directPublished("field"));
        assertDoesNotThrow(() -> metrics.publishFallback(PublishFailureClassifier.Kind.NACK, "field"));
        assertDoesNotThrow(() -> metrics.publishFallbackSkipped("field"));
        assertDoesNotThrow(() -> metrics.publishUnconfirmed("field"));
    }

    @SuppressWarnings("unchecked")
    private static OfflineSyncPublishMetrics metrics(SimpleMeterRegistry registry,
                                                    OfflineSyncMetricsSampler sampler) {
        ObjectProvider<io.micrometer.core.instrument.MeterRegistry> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(registry);
        return new OfflineSyncPublishMetrics(provider, sampler);
    }
}
