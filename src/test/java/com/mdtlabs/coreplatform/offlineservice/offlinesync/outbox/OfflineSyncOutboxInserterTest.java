package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

@ExtendWith(MockitoExtension.class)
class OfflineSyncOutboxInserterTest {

    @Mock
    private OfflineSyncOutboxRepository outboxRepository;

    @Mock
    private ApplicationEventPublisher eventPublisher;

    private OfflineSyncOutboxInserter inserter;

    @BeforeEach
    void setUp() {
        inserter = new OfflineSyncOutboxInserter(outboxRepository, eventPublisher);
    }

    @Test
    void insertRunsInItsOwnTransaction() throws NoSuchMethodException {
        Transactional transactional = OfflineSyncOutboxInserter.class
                .getMethod("insertIfAbsent", OfflineSyncOutbox.class)
                .getAnnotation(Transactional.class);

        assertNotNull(transactional);
        assertEquals(Propagation.REQUIRES_NEW, transactional.propagation());
    }

    @Test
    void savesAndPublishesWhenNoPendingRowExists() {
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(false);
        OfflineSyncOutbox outbox = pending(4L);

        assertTrue(inserter.insertIfAbsent(outbox));

        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository).save(captor.capture());
        assertEquals(4L, captor.getValue().getOfflineSyncId());
        verify(eventPublisher).publishEvent(any(OfflineSyncOutboxPendingEvent.class));
    }

    @Test
    void skipsSaveWhenAPendingRowAlreadyExists() {
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(true);

        assertFalse(inserter.insertIfAbsent(pending(4L)));

        verify(outboxRepository, never()).save(any());
        verify(eventPublisher, never()).publishEvent(any());
    }

    @Test
    void uniqueIndexCollisionPropagatesSoTheCallerCanTreatItAsAlreadyPending() {
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(false);
        when(outboxRepository.save(any())).thenThrow(new DataIntegrityViolationException("pending"));

        OfflineSyncOutbox outbox = pending(4L);
        assertThrows(DataIntegrityViolationException.class, () -> inserter.insertIfAbsent(outbox));

        verify(eventPublisher, never()).publishEvent(any());
    }

    private static OfflineSyncOutbox pending(Long id) {
        OfflineSyncOutbox outbox = new OfflineSyncOutbox();
        outbox.setOfflineSyncId(id);
        outbox.setPublishStatus(Constants.OUTBOX_PENDING);
        return outbox;
    }
}
