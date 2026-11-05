package com.mdtlabs.coreplatform.offlineservice.common.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Date;

import org.junit.jupiter.api.Test;

class OfflineSyncTest {

    @Test
    void processingStartedAtRoundTrips() {
        OfflineSync row = new OfflineSync();
        assertNull(row.getProcessingStartedAt());
        Date started = new Date();
        row.setProcessingStartedAt(started);
        assertEquals(started, row.getProcessingStartedAt());
    }
}
