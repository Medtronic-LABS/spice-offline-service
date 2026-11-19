package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.function.ToIntFunction;

import org.hibernate.Session;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

/**
 * Deletes {@code PUBLISHED} outbox rows once they are older than the retention window. The payload
 * is already cleared when the row leaves {@code PENDING}. The row is kept until then because the
 * sweeper counts outbox rows against the recovery cap. {@code FAILED} rows stay.
 */
@Service
@ConditionalOnRabbitMqReliability
public class OfflineSyncOutboxPurge {

    static final int DEFAULT_PUBLISHED_DAYS = 7;
    static final int DEFAULT_BATCH_SIZE = 1000;
    static final int DEFAULT_MAX_BATCHES = 20;

    /**
     * {@code publish_status} is inlined so {@code idx_offline_sync_outbox_published} can be used.
     * The day count is bound, not written into the statement.
     */
    public static final String DELETE_SQL = """
            DELETE FROM offline_sync_outbox
            WHERE id IN (
                SELECT id FROM offline_sync_outbox
                WHERE publish_status = '%s'
                  AND published_at < ?
                ORDER BY published_at, id
                LIMIT ?
            )
            """.formatted(Constants.OUTBOX_PUBLISHED);

    private final TransactionTemplate transactions;

    @PersistenceContext
    private EntityManager entityManager;

    @Value("${app.outbox.retention.published-days:7}")
    private int publishedDays = DEFAULT_PUBLISHED_DAYS;

    @Value("${app.outbox.retention.batch-size:1000}")
    private int batchSize = DEFAULT_BATCH_SIZE;

    @Value("${app.outbox.retention.max-batches:20}")
    private int maxBatches = DEFAULT_MAX_BATCHES;

    public OfflineSyncOutboxPurge(PlatformTransactionManager transactionManager) {
        this.transactions = new TransactionTemplate(transactionManager);
    }

    @Scheduled(fixedDelayString = "${app.outbox.retention.delay-ms:3600000}")
    @SchedulerLock(name = "TaskScheduler_offlineSyncOutboxPurge",
            lockAtLeastFor = "${app.outbox.retention.lock-at-least:PT30S}",
            lockAtMostFor = "${app.outbox.retention.lock-at-most:PT5M}")
    public void purgePublished() {
        // void on purpose: ShedLock refuses to lock a scheduled method that returns a primitive, which made
        // every run fail with LockingNotSupportedException and left the retention below unapplied (UHIS-3515).
        purge(this::deleteBatch);
    }

    int purge(ToIntFunction<Date> delete) {
        Date cutoff = Date.from(Instant.now().minus(publishedDays, ChronoUnit.DAYS));
        int removed = 0;
        for (int batch = 0; batch < maxBatches; batch++) {
            int deleted = delete.applyAsInt(cutoff);
            removed += deleted;
            if (deleted < batchSize) {
                break;
            }
        }
        if (removed > 0) {
            Logger.logInfo(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                    "purged published outbox rows=", String.valueOf(removed),
                    " olderThanDays=", String.valueOf(publishedDays)));
        }
        return removed;
    }

    int deleteBatch(Date cutoff) {
        Integer deleted = transactions.execute(status -> deleteInTransaction(cutoff));
        return deleted == null ? 0 : deleted;
    }

    private int deleteInTransaction(Date cutoff) {
        Session session = entityManager.unwrap(Session.class);
        return session.doReturningWork(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(DELETE_SQL)) {
                statement.setTimestamp(1, new Timestamp(cutoff.getTime()));
                statement.setInt(2, batchSize);
                return statement.executeUpdate();
            } catch (SQLException exception) {
                throw new IllegalStateException("Could not purge published outbox rows", exception);
            }
        });
    }
}
