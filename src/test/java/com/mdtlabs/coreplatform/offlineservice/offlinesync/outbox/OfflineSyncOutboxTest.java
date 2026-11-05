package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

class OfflineSyncOutboxTest {

    @Test
    void storesTheLinkToTheOfflineSyncRow() {
        OfflineSyncOutbox row = new OfflineSyncOutbox();
        row.setOfflineSyncId(15L);
        row.setPublishStatus(Constants.OUTBOX_PENDING);
        row.setTxnId(null);
        assertEquals(15L, row.getOfflineSyncId());
        assertEquals(Constants.OUTBOX_PENDING, row.getPublishStatus());
    }
}
