package com.mdtlabs.coreplatform.offlineservice.offlinesync.claim;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hibernate.event.spi.PreUpdateEvent;
import org.junit.jupiter.api.Test;

class ProcessingClaimStateTest {

    @Test
    void flushOfAnotherEntityIsLeftAlone() {
        PreUpdateEvent event = mock(PreUpdateEvent.class);
        when(event.getEntity()).thenReturn("not an offline sync row");

        assertFalse(new ProcessingClaimState().onPreUpdate(event));
    }

    @Test
    void lockSqlRequiresTheOwnedTimestamp() {
        assertTrue(ProcessingClaimState.LOCK_SQL.contains("processing_started_at = ?"));
        assertTrue(ProcessingClaimState.LOCK_SQL.contains("FOR UPDATE"));
        assertNotNull(new ProcessingClaimState().processingClaimListener());
    }
}
