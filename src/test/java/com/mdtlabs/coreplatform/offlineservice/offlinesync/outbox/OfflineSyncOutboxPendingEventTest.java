package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class OfflineSyncOutboxPendingEventTest {

    @Test
    void eventsAreEqual() {
        assertEquals(new OfflineSyncOutboxPendingEvent(), new OfflineSyncOutboxPendingEvent());
        assertEquals("offline-sync-outbox-pending", OfflineSyncOutboxPendingEvent.NAME);
    }
}
