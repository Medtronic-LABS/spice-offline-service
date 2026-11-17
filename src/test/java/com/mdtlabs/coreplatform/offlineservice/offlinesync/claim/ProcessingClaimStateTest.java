package com.mdtlabs.coreplatform.offlineservice.offlinesync.claim;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Date;

import org.hibernate.event.spi.PreUpdateEvent;
import org.junit.jupiter.api.Test;

import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;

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

    @Test
    void nestedLockSqlChecksTheOwnedTimestampButNotTheStatus() {
        assertTrue(ProcessingClaimState.LOCK_NESTED_SQL.contains("processing_started_at = ?"));
        assertTrue(ProcessingClaimState.LOCK_NESTED_SQL.contains("FOR UPDATE"));
        assertFalse(ProcessingClaimState.LOCK_NESTED_SQL.contains("status"));
    }

    @Test
    void nestedClaimsAreHeldBesideTheQueuedRowClaimUntilStopped() {
        ProcessingClaimState state = new ProcessingClaimState();
        state.hold(1L, new Date());
        ProcessingClaimState.ActiveClaim child = state.holdNested(2L, new Date());
        ProcessingClaimState.ActiveClaim grandchild = state.holdNested(3L, new Date());

        assertSame(child, state.nested(2L));
        assertTrue(child.nested);
        assertFalse(state.current().nested);
        state.stopNested(2L);
        assertNull(state.nested(2L));
        assertTrue(child.closed);
        assertSame(grandchild, state.nested(3L));
        state.stop();
        assertNull(state.nested(3L));
        assertTrue(grandchild.closed);
        assertNull(state.current());
    }

    @Test
    void flushOfAnUnclaimedOfflineSyncRowIsLeftAlone() {
        PreUpdateEvent event = mock(PreUpdateEvent.class);
        when(event.getEntity()).thenReturn(new OfflineSync());
        when(event.getId()).thenReturn(9L);

        assertFalse(new ProcessingClaimState().onPreUpdate(event));
    }

    @Test
    void flushOfAClosedNestedClaimIsRejectedAsStale() {
        ProcessingClaimState state = new ProcessingClaimState();
        state.holdNested(10L, new Date()).closed = true;
        PreUpdateEvent event = mock(PreUpdateEvent.class);
        when(event.getEntity()).thenReturn(new OfflineSync());
        when(event.getId()).thenReturn(10L);

        assertThrows(OfflineSyncProcessingClaim.StaleProcessingClaimException.class, () -> state.onPreUpdate(event));
        state.stop();
    }
}
