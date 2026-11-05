package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.sql.Timestamp;
import java.util.Date;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;

/**
 * Reads the outbox gauges in one aggregate query. The caller keeps the previous snapshot when
 * this throws, so a database outage does not fail the metrics endpoint or application startup.
 */
@Component
@ConditionalOnRabbitMqReliability
public class OfflineSyncMetricsSampler {

    private final EntityManager entityManager;

    public OfflineSyncMetricsSampler(EntityManager entityManager) {
        this.entityManager = entityManager;
    }

    @Transactional(readOnly = true)
    public OfflineSyncMetricsSnapshot sample(Date now, Date stuckBefore) {
        Query query = entityManager.createNativeQuery(OfflineSyncMetricsSnapshot.SQL);
        query.setParameter("sampleTime", new Timestamp(now.getTime()));
        query.setParameter("stuckBefore", new Timestamp(stuckBefore.getTime()));
        return OfflineSyncMetricsSnapshot.fromRow(query.getSingleResult());
    }
}
