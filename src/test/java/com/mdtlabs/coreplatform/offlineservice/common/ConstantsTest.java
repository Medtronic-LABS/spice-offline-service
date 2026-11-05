package com.mdtlabs.coreplatform.offlineservice.common;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class ConstantsTest {

    @Test
    void outboxStatusesAreDistinctFromOfflineSyncStatuses() {
        assertEquals("PENDING", Constants.OUTBOX_PENDING);
        assertEquals("PUBLISHED", Constants.OUTBOX_PUBLISHED);
        assertEquals("FAILED", Constants.OUTBOX_FAILED);
        assertEquals("Offline sync recovery attempts exhausted", Constants.OFFLINE_SYNC_RECOVERY_EXHAUSTED);
        assertEquals("Negative publisher confirm", Constants.NEGATIVE_PUBLISHER_CONFIRM);
        assertEquals("Message was returned by the broker", Constants.MESSAGE_RETURNED_BY_BROKER);
        assertEquals("Timed out awaiting publisher confirm", Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM);
        assertEquals("offline_sync_outbox", Constants.TABLE_OFFLINE_SYNC_OUTBOX);
        assertEquals("processing_started_at", Constants.COLUMN_PROCESSING_STARTED_AT);
        assertEquals(" txnId=", Constants.LOG_TXN_ID);
    }
}
