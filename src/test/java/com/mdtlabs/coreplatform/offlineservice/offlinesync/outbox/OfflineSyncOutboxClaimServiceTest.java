package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Date;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;

@ExtendWith(MockitoExtension.class)
class OfflineSyncOutboxClaimServiceTest {

    @Mock
    private EntityManager entityManager;

    @Mock
    private Query select;

    @Mock
    private Query update;

    private OfflineSyncOutboxClaimService service;

    @BeforeEach
    void setUp() {
        service = new OfflineSyncOutboxClaimService(entityManager);
    }

    @Test
    void claimSqlLocksPendingRowsAndSkipsRowsHeldByAnotherInstance() throws Exception {
        String sql = OfflineSyncOutboxClaimService.selectSql(20);
        assertTrue(sql.contains("FOR UPDATE SKIP LOCKED"));
        assertTrue(sql.contains("publish_status = '" + Constants.OUTBOX_PENDING + "'"));
        assertTrue(sql.contains("LIMIT 20"));
        assertEquals(100, OfflineSyncOutboxClaimService.batchLimit(500));
        assertEquals(1, OfflineSyncOutboxClaimService.batchLimit(0));
        Transactional claim = OfflineSyncOutboxClaimService.class
                .getMethod("claimPending", java.util.Date.class, java.util.Date.class, int.class)
                .getAnnotation(Transactional.class);
        assertEquals(Propagation.REQUIRES_NEW, claim.propagation());
    }

    @Test
    void emptyClaimDoesNotUpdate() {
        when(entityManager.createNativeQuery(argThat(sql -> sql != null && sql.startsWith("SELECT")))).thenReturn(select);
        when(select.setParameter(anyString(), any())).thenReturn(select);
        when(select.getResultList()).thenReturn(List.of());

        assertEquals(List.of(), service.claimPending(new Date(), new Date(), 20));

        verify(entityManager, never()).createNativeQuery(argThat(sql -> sql != null && sql.startsWith("UPDATE")));
    }

    @Test
    void claimedRowCarriesTheLease() {
        when(entityManager.createNativeQuery(argThat(sql -> sql != null && sql.startsWith("SELECT")))).thenReturn(select);
        when(entityManager.createNativeQuery(argThat(sql -> sql != null && sql.startsWith("UPDATE")))).thenReturn(update);
        when(select.setParameter(anyString(), any())).thenReturn(select);
        when(select.getResultList()).thenReturn(List.of(7L));
        when(update.setParameter(anyString(), any())).thenReturn(update);
        when(update.executeUpdate()).thenReturn(1);
        OfflineSyncOutbox row = new OfflineSyncOutbox();
        row.setId(7L);
        when(entityManager.find(OfflineSyncOutbox.class, 7L)).thenReturn(row);
        Date lease = new Date(5_000L);

        List<OfflineSyncOutbox> claimed = service.claimPending(new Date(0L), lease, 20);

        assertEquals(1, claimed.size());
        assertEquals(lease, claimed.get(0).getNextRetryAt());
    }
}
