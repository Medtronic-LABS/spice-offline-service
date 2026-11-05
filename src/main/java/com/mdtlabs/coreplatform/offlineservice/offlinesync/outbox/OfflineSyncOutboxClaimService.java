package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;

/**
 * Claims pending outbox rows with {@code FOR UPDATE SKIP LOCKED} and a lease, then commits before
 * the caller talks to RabbitMQ. A crash after the broker accepts the message leaves the row PENDING
 * until the lease expires, and the consumer's idempotency drops the duplicate delivery.
 */
@Service
@ConditionalOnRabbitMqReliability
public class OfflineSyncOutboxClaimService {

    /** Largest claim. A bigger publisher batch is reduced to this so the row lock stays bounded. */
    static final int MAX_BATCH = 100;

    private final EntityManager entityManager;

    public OfflineSyncOutboxClaimService(EntityManager entityManager) {
        this.entityManager = entityManager;
    }

    static int batchLimit(int requested) {
        return Math.clamp(requested, 1, MAX_BATCH);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public List<OfflineSyncOutbox> claimPending(Date now, Date leaseUntil, int limit) {
        int size = batchLimit(limit);
        Query select = entityManager.createNativeQuery(selectSql(size));
        select.setParameter("now", now);
        List<?> rawIds = select.getResultList();
        if (rawIds.isEmpty()) {
            return List.of();
        }
        List<Long> ids = new ArrayList<>(rawIds.size());
        for (Object rawId : rawIds) {
            ids.add(((Number) rawId).longValue());
        }
        Query update = entityManager.createNativeQuery(
                "UPDATE offline_sync_outbox SET next_retry_at = :lease, updated_at = CURRENT_TIMESTAMP "
                        + "WHERE id IN (:ids)");
        update.setParameter("lease", leaseUntil);
        update.setParameter("ids", ids);
        update.executeUpdate();
        List<OfflineSyncOutbox> claimed = new ArrayList<>(ids.size());
        for (Long id : ids) {
            OfflineSyncOutbox row = entityManager.find(OfflineSyncOutbox.class, id);
            if (row != null) {
                row.setNextRetryAt(leaseUntil);
                claimed.add(row);
            }
        }
        return claimed;
    }

    /**
     * {@code publish_status} is the {@link Constants#OUTBOX_PENDING} literal so a generic plan can use
     * {@code idx_offline_sync_outbox_pending_retry}, which is partial on that value.
     */
    static String selectSql(int size) {
        return "SELECT id FROM offline_sync_outbox WHERE publish_status = '" + Constants.OUTBOX_PENDING + "' "
                + "AND (next_retry_at IS NULL OR next_retry_at <= :now) "
                + "ORDER BY id LIMIT " + size + " FOR UPDATE SKIP LOCKED";
    }
}
