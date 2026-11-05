package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.Method;

import org.junit.jupiter.api.Test;

class OfflineSyncOutboxRepositoryTest {

    @Test
    void pendingLookupIsByOfflineSyncIdAndStatus() throws Exception {
        Method method = OfflineSyncOutboxRepository.class.getMethod(
                "existsByOfflineSyncIdAndPublishStatus", Long.class, String.class);
        assertEquals(boolean.class, method.getReturnType());
        Method latest = OfflineSyncOutboxRepository.class.getMethod(
                "findFirstByOfflineSyncIdOrderByIdDesc", Long.class);
        assertEquals(java.util.Optional.class, latest.getReturnType());
    }
}
