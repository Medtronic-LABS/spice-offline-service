package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * One refresh of the outbox gauges.
 * <p>
 * {@code pending} is every {@code PENDING} row, including a row whose retry or lease is still in
 * the future. {@code eligible} is the subset the publisher may claim now
 * ({@code next_retry_at} null or already due). {@code oldestSeconds} is how long the oldest
 * eligible row has existed, measured from {@code created_at}. A permanently failed row is
 * {@code FAILED} only; a retryable publish failure stays {@code PENDING}. {@code stuck} is an
 * {@code offline_sync} row still {@code InProgress}, not deleted, whose {@code updated_at} is
 * older than the configured threshold (or null).
 */
public record OfflineSyncMetricsSnapshot(long pending, long eligible, double oldestSeconds, long failed,
                                         long stuck) {

    static final OfflineSyncMetricsSnapshot EMPTY = new OfflineSyncMetricsSnapshot(0, 0, 0, 0, 0);

    /**
     * One round trip. Status literals match the partial indexes. {@code :sampleTime} is the
     * refresh instant and is repeated; {@code :stuckBefore} is the InProgress cutoff.
     */
    static final String SQL = "SELECT "
            + "(SELECT count(*) FROM offline_sync_outbox WHERE publish_status = '"
            + Constants.OUTBOX_PENDING + "') AS pending_count, "
            + "(SELECT count(*) FROM offline_sync_outbox WHERE publish_status = '"
            + Constants.OUTBOX_PENDING + "' AND (next_retry_at IS NULL OR next_retry_at <= :sampleTime)) "
            + "AS eligible_count, "
            + "(SELECT COALESCE(EXTRACT(EPOCH FROM (CAST(:sampleTime AS timestamp) - MIN(created_at))), 0) "
            + "FROM offline_sync_outbox WHERE publish_status = '" + Constants.OUTBOX_PENDING + "' "
            + "AND (next_retry_at IS NULL OR next_retry_at <= :sampleTime)) AS oldest_seconds, "
            + "(SELECT count(*) FROM offline_sync_outbox WHERE publish_status = '"
            + Constants.OUTBOX_FAILED + "') AS failed_count, "
            + "(SELECT count(*) FROM offline_sync WHERE status = '" + Constants.IN_PROGRESS + "' "
            + "AND is_deleted = false AND (updated_at IS NULL OR updated_at < :stuckBefore)) AS stuck_count";

    static OfflineSyncMetricsSnapshot fromRow(Object row) {
        if (!(row instanceof Object[] values) || values.length < 5) {
            throw new IllegalStateException("outbox metrics query returned an unexpected row");
        }
        return new OfflineSyncMetricsSnapshot(count(values[0]), count(values[1]), seconds(values[2]),
                count(values[3]), count(values[4]));
    }

    private static long count(Object value) {
        if (value == null) {
            return 0;
        }
        return ((Number) value).longValue();
    }

    private static double seconds(Object value) {
        if (value == null) {
            return 0;
        }
        return Math.max(0, ((Number) value).doubleValue());
    }
}
