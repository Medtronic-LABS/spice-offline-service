package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

class OfflineSyncMetricsSnapshotTest {

    @Test
    void readsCountsAndClampsANegativeAge() {
        OfflineSyncMetricsSnapshot snapshot = OfflineSyncMetricsSnapshot.fromRow(
                new Object[] {4L, 1L, -3.5, 2, 0});

        assertEquals(4, snapshot.pending());
        assertEquals(1, snapshot.eligible());
        assertEquals(0, snapshot.oldestSeconds());
        assertEquals(2, snapshot.failed());
        assertEquals(0, snapshot.stuck());
    }

    @Test
    void aMissingRowIsNotASnapshot() {
        assertThrows(IllegalStateException.class, () -> OfflineSyncMetricsSnapshot.fromRow(null));
        assertThrows(IllegalStateException.class, () -> OfflineSyncMetricsSnapshot.fromRow(new Object[] {1}));
    }

    @Test
    void queryUsesStatusLiteralsAndSeparatesEligibleFromFailed() {
        String sql = OfflineSyncMetricsSnapshot.SQL;
        assertTrue(sql.contains("publish_status = '" + Constants.OUTBOX_PENDING + "'"));
        assertTrue(sql.contains("publish_status = '" + Constants.OUTBOX_FAILED + "'"));
        assertTrue(sql.contains("status = '" + Constants.IN_PROGRESS + "'"));
        assertTrue(sql.contains("next_retry_at IS NULL OR next_retry_at <= :sampleTime"));
        assertTrue(sql.contains("updated_at < :stuckBefore"));
        assertTrue(sql.contains("is_deleted = false"));
        assertEquals(0, OfflineSyncMetricsSnapshot.EMPTY.pending());
        assertEquals(0, OfflineSyncMetricsSnapshot.EMPTY.oldestSeconds());
    }
}
