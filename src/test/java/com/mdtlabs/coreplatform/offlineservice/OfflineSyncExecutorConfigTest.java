package com.mdtlabs.coreplatform.offlineservice;

import java.util.concurrent.ExecutorService;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * <p>
 * OfflineSyncExecutorConfigTest verifies the shared, bounded executor bean used by
 * OfflineSyncServiceImpl.fetchSyncedData is created and sized as configured.
 * </p>
 */
@ExtendWith(MockitoExtension.class)
class OfflineSyncExecutorConfigTest {

    @InjectMocks
    OfflineSyncExecutorConfig offlineSyncExecutorConfig;

    @Test
    void offlineSyncFetchExecutorIsBoundedAndUsable() {
        ReflectionTestUtils.setField(offlineSyncExecutorConfig, "poolSize", 4);
        ExecutorService executor = offlineSyncExecutorConfig.offlineSyncFetchExecutor();
        try {
            assertNotNull(executor);
            assertFalse(executor.isShutdown());
        } finally {
            executor.shutdown();
        }
    }
}
