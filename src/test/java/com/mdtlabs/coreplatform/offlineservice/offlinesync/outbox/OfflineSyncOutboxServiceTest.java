package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Date;
import java.util.List;
import java.util.Optional;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.util.ReflectionTestUtils;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.mdtlabs.coreplatform.commonservice.common.exception.ServicesException;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

@ExtendWith(MockitoExtension.class)
class OfflineSyncOutboxServiceTest {

    @Mock
    private OfflineSyncRepository offlineSyncRepository;

    @Mock
    private OfflineSyncOutboxRepository outboxRepository;

    @Mock
    private OfflineSyncQueueMessageFactory messageFactory;

    @Mock
    private ApplicationEventPublisher eventPublisher;

    @Mock
    private ProducerService producerService;

    private static final String FIELD_BINDING = "RabbitMQProducerService-out-0";

    private static final String MIGRATION_BINDING = "RabbitMQMigrationProducerService-out-0";

    private static final String MIGRATION_DEVICE = "migration-runner";

    private OfflineSyncOutboxService service;

    @BeforeEach
    void setUp() {
        OfflineSyncOutboxInserter inserter = new OfflineSyncOutboxInserter(outboxRepository, eventPublisher);
        service = new OfflineSyncOutboxService(offlineSyncRepository, outboxRepository, messageFactory,
                eventPublisher, inserter, producerService);
        lenient().when(producerService.bindingFor(any())).thenAnswer(invocation ->
                MIGRATION_DEVICE.equals(invocation.getArgument(0)) ? MIGRATION_BINDING : FIELD_BINDING);
        ReflectionTestUtils.setField(service, "initialBackoffMs", 1000L);
        ReflectionTestUtils.setField(service, "maxBackoffMs", 60000L);
    }

    @Test
    void saveAndOutboxCommitTogether() throws Exception {
        OfflineSync row = row(null);
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> {
            List<OfflineSync> rows = invocation.getArgument(0);
            rows.get(0).setId(9L);
            return rows;
        });
        when(messageFactory.toMessageBody(any(), any())).thenReturn("[{\"payload\":\"{}\"}]");

        List<OfflineSync> saved = service.saveAllAndEnqueue(List.of(row));

        assertEquals(9L, saved.get(0).getId());
        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository).save(captor.capture());
        assertEquals(9L, captor.getValue().getOfflineSyncId());
        assertEquals(Constants.OUTBOX_PENDING, captor.getValue().getPublishStatus());
        assertNull(captor.getValue().getNextRetryAt());
        assertEquals("[{\"payload\":\"{}\"}]", captor.getValue().getMessageBody());
        verify(eventPublisher).publishEvent(any(OfflineSyncOutboxPendingEvent.class));
        assertNotNull(OfflineSyncOutboxService.class.getMethod("saveAllAndEnqueue", List.class)
                .getAnnotation(Transactional.class));
    }

    @Test
    void failureBeforeTheOutboxWritePropagatesAndSkipsTheOutbox() {
        when(offlineSyncRepository.saveAll(any())).thenThrow(new DataIntegrityViolationException("txn"));
        List<OfflineSync> rows = List.of(row(null));

        assertThrows(DataIntegrityViolationException.class, () -> service.saveAllAndEnqueue(rows));

        verify(outboxRepository, never()).save(any());
    }

    @Test
    void messageBuildFailurePropagatesSoTheTransactionCanRollBack() throws Exception {
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> {
            List<OfflineSync> rows = invocation.getArgument(0);
            rows.get(0).setId(3L);
            return rows;
        });
        when(messageFactory.toMessageBody(any(), any())).thenThrow(new com.fasterxml.jackson.core.JsonParseException(
                (com.fasterxml.jackson.core.JsonParser) null, "bad"));
        List<OfflineSync> rows = List.of(row(null));

        assertThrows(ServicesException.class, () -> service.saveAllAndEnqueue(rows));
    }

    @Test
    void firstPublishAndAdminRetryAreDueImmediately() {
        when(outboxRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        assertTrue(service.enqueueExisting(4L, "[]", "4", "txn-admin", null));

        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository).save(captor.capture());
        assertNull(captor.getValue().getNextRetryAt());
        assertEquals(0, captor.getValue().getAttemptCount());
    }

    @Test
    void consumerRetryWaitsForTheAttemptBackoff() {
        when(outboxRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        long before = System.currentTimeMillis();

        assertTrue(service.enqueueConsumerRetry(4L, "[]", "4", null, null, 2));

        long after = System.currentTimeMillis();
        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository).save(captor.capture());
        Date due = captor.getValue().getNextRetryAt();
        assertNotNull(due);
        assertTrue(due.getTime() >= before + 2000L);
        assertTrue(due.getTime() <= after + 2000L);
        assertEquals(0, captor.getValue().getAttemptCount());
        assertEquals(Constants.OUTBOX_PENDING, captor.getValue().getPublishStatus());
    }

    // Direct publish with outbox fallback: a failed direct publish is stored as pending, attempt 1 used.

    @Test
    void directPublishFallbackIsPendingWithTheFirstAttemptUsedAndItsError() {
        when(outboxRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        long before = System.currentTimeMillis();

        assertTrue(service.enqueueFallback(4L, "[]", "4", "txn-direct", null, "  Connection refused  "));

        long after = System.currentTimeMillis();
        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository).save(captor.capture());
        OfflineSyncOutbox stored = captor.getValue();
        assertEquals(4L, stored.getOfflineSyncId());
        assertEquals("[]", stored.getMessageBody());
        assertEquals("4", stored.getTraceId());
        assertEquals("txn-direct", stored.getTxnId());
        assertEquals(FIELD_BINDING, stored.getDestination());
        assertEquals(Constants.OUTBOX_PENDING, stored.getPublishStatus());
        assertEquals(1, stored.getAttemptCount());
        assertEquals("Connection refused", stored.getLastError());
        // Due after the attempt-1 backoff (1000 ms here), like a publish failure from the outbox publisher.
        assertTrue(stored.getNextRetryAt().getTime() >= before + 1000L);
        assertTrue(stored.getNextRetryAt().getTime() <= after + 1000L);
        verify(eventPublisher).publishEvent(any(OfflineSyncOutboxPendingEvent.class));
    }

    @Test
    void directPublishFallbackOfAMigrationRowKeepsTheMigrationBinding() {
        when(outboxRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        assertTrue(service.enqueueFallback(5L, "[]", "5", null, MIGRATION_DEVICE, "nack"));

        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository).save(captor.capture());
        assertEquals(MIGRATION_BINDING, captor.getValue().getDestination());
        assertNull(captor.getValue().getTxnId());
    }

    @Test
    void directPublishFallbackDoesNotAddASecondPendingRow() {
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(true);

        assertFalse(service.enqueueFallback(4L, "[]", "4", null, null, "timeout"));

        verify(outboxRepository, never()).save(any());
    }

    @Test
    void directPublishFallbackLosingTheUniqueIndexRaceIsTreatedAsAlreadyPending() {
        when(outboxRepository.save(any())).thenThrow(new DataIntegrityViolationException("pending"));

        assertFalse(service.enqueueFallback(4L, "[]", "4", null, null, "timeout"));
    }

    @Test
    void directPublishFallbackStoresALongErrorWithinTheColumn() {
        when(outboxRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.enqueueFallback(4L, "[]", "4", null, null, "x".repeat(1500));

        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository).save(captor.capture());
        assertEquals(1000, captor.getValue().getLastError().length());
    }

    @Test
    void permanentDirectFailureMarksAnInProgressRowFailedWithoutAnOutboxRow() throws Exception {
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(business(4L)));
        when(offlineSyncRepository.failIfInProgress(4L, Constants.IN_PROGRESS, Constants.FAILED, "cannot convert"))
                .thenReturn(1);

        service.failWithoutRetry(4L, "cannot convert");

        verify(offlineSyncRepository).failIfInProgress(4L, Constants.IN_PROGRESS, Constants.FAILED, "cannot convert");
        verify(outboxRepository, never()).save(any());
        Transactional transactional = OfflineSyncOutboxService.class
                .getMethod("failWithoutRetry", Long.class, String.class).getAnnotation(Transactional.class);
        assertEquals(Propagation.REQUIRES_NEW, transactional.propagation());
    }

    @Test
    void permanentDirectFailureLeavesAFinishedRowAlone() {
        OfflineSync done = business(4L);
        done.setStatus(Constants.SUCCESS);
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(done));

        service.failWithoutRetry(4L, "cannot convert");

        verify(offlineSyncRepository, never()).failIfInProgress(any(), any(), any(), any());
        assertEquals(Constants.SUCCESS, done.getStatus());
    }

    @Test
    void permanentDirectFailureWithoutAMessageStoresTheDefaultReason() {
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(business(4L)));

        service.failWithoutRetry(4L, "  ");

        verify(offlineSyncRepository).failIfInProgress(4L, Constants.IN_PROGRESS, Constants.FAILED,
                Constants.DIRECT_PUBLISH_PERMANENT_FAILURE);
    }

    // UHIS-3190 + UHIS-3069 - the lane is decided when the outbox row is written and stored on it.

    @Test
    void fieldAndMigrationRowsOfOneSaveAreAddressedToTheirOwnBindings() throws Exception {
        OfflineSync fieldRow = row(null);
        fieldRow.setDeviceId("field-device");
        OfflineSync migrationRow = row(null);
        migrationRow.setDeviceId(MIGRATION_DEVICE);
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> {
            List<OfflineSync> rows = invocation.getArgument(0);
            rows.get(0).setId(21L);
            rows.get(1).setId(22L);
            return rows;
        });
        when(messageFactory.toMessageBody(any(), any())).thenReturn("[{\"payload\":\"{}\"}]");

        service.saveAllAndEnqueue(List.of(fieldRow, migrationRow));

        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository, times(2)).save(captor.capture());
        OfflineSyncOutbox first = captor.getAllValues().get(0);
        OfflineSyncOutbox second = captor.getAllValues().get(1);
        assertEquals(21L, first.getOfflineSyncId());
        assertEquals(FIELD_BINDING, first.getDestination());
        assertEquals(22L, second.getOfflineSyncId());
        assertEquals(MIGRATION_BINDING, second.getDestination());
    }

    @Test
    void perRowFallbackKeepsTheMigrationBinding() throws Exception {
        OfflineSync migrationRow = row(null);
        migrationRow.setDeviceId(MIGRATION_DEVICE);
        when(offlineSyncRepository.saveAndFlush(any())).thenAnswer(invocation -> {
            OfflineSync saved = invocation.getArgument(0);
            saved.setId(31L);
            return saved;
        });
        when(messageFactory.toMessageBody(any(), any())).thenReturn("[{\"payload\":\"{}\"}]");

        service.saveOneAndEnqueue(migrationRow);

        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository).save(captor.capture());
        assertEquals(MIGRATION_BINDING, captor.getValue().getDestination());
    }

    @Test
    void rowWithoutADeviceIdIsFieldTraffic() throws Exception {
        when(offlineSyncRepository.saveAll(any())).thenAnswer(invocation -> {
            List<OfflineSync> rows = invocation.getArgument(0);
            rows.get(0).setId(41L);
            return rows;
        });
        when(messageFactory.toMessageBody(any(), any())).thenReturn("[{}]");

        service.saveAllAndEnqueue(List.of(row(null)));

        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository).save(captor.capture());
        assertEquals(FIELD_BINDING, captor.getValue().getDestination());
    }

    @Test
    void replayAndRecoveryOfAMigrationRowGoBackToTheMigrationBinding() {
        when(outboxRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        assertTrue(service.enqueueExisting(5L, "[]", "5", "txn-m", MIGRATION_DEVICE));
        assertTrue(service.enqueueExisting(6L, "[]", "6", "txn-f", "field-device"));

        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository, times(2)).save(captor.capture());
        assertEquals(MIGRATION_BINDING, captor.getAllValues().get(0).getDestination());
        assertEquals(FIELD_BINDING, captor.getAllValues().get(1).getDestination());
    }

    @Test
    void consumerRetryOfAMigrationRowStaysOnTheMigrationBindingAndKeepsItsBackoff() {
        when(outboxRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        assertTrue(service.enqueueConsumerRetry(7L, "[]", "7", null, MIGRATION_DEVICE, 2));
        assertTrue(service.enqueueConsumerRetry(8L, "[]", "8", null, "field-device", 2));

        ArgumentCaptor<OfflineSyncOutbox> captor = ArgumentCaptor.forClass(OfflineSyncOutbox.class);
        verify(outboxRepository, times(2)).save(captor.capture());
        assertEquals(MIGRATION_BINDING, captor.getAllValues().get(0).getDestination());
        assertNotNull(captor.getAllValues().get(0).getNextRetryAt());
        assertEquals(FIELD_BINDING, captor.getAllValues().get(1).getDestination());
    }

    @Test
    void secondPendingInsertIsRejected() {
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(true);

        assertFalse(service.enqueueExisting(4L, "[]", "4", null, null));

        verify(outboxRepository, never()).save(any());
    }

    @Test
    void uniqueIndexRaceIsTreatedAsAlreadyPending() {
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(false);
        when(outboxRepository.save(any())).thenThrow(new DataIntegrityViolationException("pending"));

        assertFalse(service.enqueueExisting(4L, "[]", "4", "txn", null));
    }

    @Test
    void publishedAndRetryUpdatesStayOnThePendingRow() {
        OfflineSyncOutbox pending = pending(8L);
        when(outboxRepository.findById(8L)).thenReturn(Optional.of(pending));

        service.markPublished(8L);
        assertEquals(Constants.OUTBOX_PUBLISHED, pending.getPublishStatus());
        assertNotNull(pending.getPublishedAt());
        assertNull(pending.getMessageBody());

        pending.setPublishStatus(Constants.OUTBOX_PENDING);
        service.scheduleRetry(8L, "down");
        assertEquals(1, pending.getAttemptCount());
        assertEquals(Constants.OUTBOX_PENDING, pending.getPublishStatus());
        assertTrue(pending.getNextRetryAt().after(new Date(System.currentTimeMillis() + 500)));
        verify(offlineSyncRepository, never()).failIfInProgress(any(), any(), any(), any());
    }

    @Test
    void backoffDoublesUntilTheCap() {
        assertEquals(1000L, service.retryDelayMillis(1));
        assertEquals(2000L, service.retryDelayMillis(2));
        assertEquals(4000L, service.retryDelayMillis(3));
        assertEquals(8000L, service.retryDelayMillis(4));
        assertEquals(60000L, service.retryDelayMillis(20));
    }

    @Test
    void markFailedStopsFurtherPublishes() {
        OfflineSyncOutbox pending = pending(8L);
        pending.setOfflineSyncId(4L);
        when(outboxRepository.findById(8L)).thenReturn(Optional.of(pending));
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(business(4L)));
        when(offlineSyncRepository.failIfInProgress(4L, Constants.IN_PROGRESS, Constants.FAILED,
                "Negative publisher confirm received")).thenReturn(1);

        service.markFailed(8L, "Negative publisher confirm received");

        assertEquals(Constants.OUTBOX_FAILED, pending.getPublishStatus());
        assertEquals("Negative publisher confirm received", pending.getLastError());
        assertEquals(1, pending.getAttemptCount());
        assertNull(pending.getMessageBody());
        verify(offlineSyncRepository).failIfInProgress(4L, Constants.IN_PROGRESS, Constants.FAILED,
                "Negative publisher confirm received");
    }

    @Test
    void repeatedMarkFailedKeepsTheFirstError() {
        OfflineSyncOutbox pending = pending(8L);
        pending.setOfflineSyncId(4L);
        when(outboxRepository.findById(8L)).thenReturn(Optional.of(pending));
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(business(4L)));
        when(offlineSyncRepository.failIfInProgress(eq(4L), eq(Constants.IN_PROGRESS), eq(Constants.FAILED), any()))
                .thenReturn(1);

        service.markFailed(8L, "Negative publisher confirm received");
        service.markFailed(8L, "later generic failure");

        assertEquals(Constants.OUTBOX_FAILED, pending.getPublishStatus());
        assertEquals("Negative publisher confirm received", pending.getLastError());
        assertEquals(1, pending.getAttemptCount());
        verify(offlineSyncRepository, times(1)).failIfInProgress(4L, Constants.IN_PROGRESS,
                Constants.FAILED, "Negative publisher confirm received");
    }

    @Test
    void blankFailureDoesNotReplaceAStoredError() {
        OfflineSyncOutbox pending = pending(8L);
        pending.setOfflineSyncId(4L);
        pending.setLastError("Negative publisher confirm received");
        OfflineSync parent = business(4L);
        parent.setErrorMessage("Negative publisher confirm received");
        when(outboxRepository.findById(8L)).thenReturn(Optional.of(pending));
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(parent));
        when(offlineSyncRepository.failIfInProgress(any(), any(), any(), any())).thenReturn(1);

        service.markFailed(8L, "   ");

        assertEquals("Negative publisher confirm received", pending.getLastError());
        verify(offlineSyncRepository).failIfInProgress(4L, Constants.IN_PROGRESS, Constants.FAILED,
                "Negative publisher confirm received");
    }

    @Test
    void longFailureIsStoredWithinTheOutboxColumn() {
        OfflineSyncOutbox pending = pending(8L);
        pending.setOfflineSyncId(4L);
        when(outboxRepository.findById(8L)).thenReturn(Optional.of(pending));
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(business(4L)));
        when(offlineSyncRepository.failIfInProgress(any(), any(), any(), any())).thenReturn(1);
        String reason = "x".repeat(1200);

        service.markFailed(8L, reason);

        assertEquals(1000, pending.getLastError().length());
        verify(offlineSyncRepository).failIfInProgress(4L, Constants.IN_PROGRESS, Constants.FAILED,
                "x".repeat(1000));
    }

    @Test
    void successParentIsNotMarkedFailed() {
        OfflineSyncOutbox pending = pending(8L);
        pending.setOfflineSyncId(4L);
        OfflineSync parent = business(4L);
        parent.setStatus(Constants.SUCCESS);
        parent.setErrorMessage("completed");
        when(outboxRepository.findById(8L)).thenReturn(Optional.of(pending));
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(parent));

        service.markFailed(8L, "stale nack");

        assertEquals(Constants.OUTBOX_FAILED, pending.getPublishStatus());
        assertEquals(Constants.SUCCESS, parent.getStatus());
        assertEquals("completed", parent.getErrorMessage());
        verify(offlineSyncRepository, never()).failIfInProgress(any(), any(), any(), any());
    }

    @Test
    void missingBusinessRecordIsLoggedAndTheOutboxStillFails() {
        OfflineSyncOutbox pending = pending(8L);
        pending.setOfflineSyncId(4L);
        OfflineSync unrelated = business(9L);
        when(outboxRepository.findById(8L)).thenReturn(Optional.of(pending));
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.empty());
        ListAppender<ILoggingEvent> logs = attachLog();

        try {
            service.markFailed(8L, "Negative publisher confirm received");
        } finally {
            detachLog(logs);
        }

        assertEquals(Constants.OUTBOX_FAILED, pending.getPublishStatus());
        assertEquals("Negative publisher confirm received", pending.getLastError());
        assertEquals(Constants.IN_PROGRESS, unrelated.getStatus());
        verify(offlineSyncRepository, never()).failIfInProgress(any(), any(), any(), any());
        assertTrue(logs.list.stream().anyMatch(event -> event.getLevel() == Level.WARN
                && event.getFormattedMessage().contains("offline sync row missing")
                && event.getFormattedMessage().contains("offlineSyncId=4")
                && event.getFormattedMessage().contains("outboxId=8")));
    }

    @Test
    void businessUpdateFailurePropagatesSoTheTransactionRollsBack() throws Exception {
        OfflineSyncOutbox pending = pending(8L);
        pending.setOfflineSyncId(4L);
        when(outboxRepository.findById(8L)).thenReturn(Optional.of(pending));
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(business(4L)));
        when(offlineSyncRepository.failIfInProgress(any(), any(), any(), any()))
                .thenThrow(new IllegalStateException("business update failed"));
        Transactional transactional = OfflineSyncOutboxService.class.getMethod("markFailed", Long.class, String.class)
                .getAnnotation(Transactional.class);

        assertEquals(Propagation.REQUIRES_NEW, transactional.propagation());
        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> service.markFailed(8L, "Negative publisher confirm received"));

        assertEquals("business update failed", thrown.getMessage());
    }

    @Test
    void exhaustedRecoveryFailsTheLatestOutboxAndTheBusinessRecord() {
        OfflineSyncOutbox latest = pending(30L);
        latest.setOfflineSyncId(4L);
        latest.setPublishStatus(Constants.OUTBOX_PUBLISHED);
        latest.setLastError("broker nack");
        latest.setMessageBody(null);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(false);
        when(outboxRepository.findFirstByOfflineSyncIdOrderByIdDesc(4L)).thenReturn(Optional.of(latest));
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(business(4L)));
        when(offlineSyncRepository.failIfInProgress(any(), any(), any(), any())).thenReturn(1);

        service.failExhaustedRecovery(4L);

        assertEquals(Constants.OUTBOX_FAILED, latest.getPublishStatus());
        assertEquals("broker nack", latest.getLastError());
        verify(offlineSyncRepository).failIfInProgress(4L, Constants.IN_PROGRESS, Constants.FAILED, "broker nack");
    }

    @Test
    void exhaustedRecoveryKeepsAUsefulBusinessError() {
        OfflineSyncOutbox latest = pending(31L);
        latest.setOfflineSyncId(4L);
        latest.setPublishStatus(Constants.OUTBOX_PUBLISHED);
        latest.setLastError(null);
        latest.setMessageBody(null);
        OfflineSync parent = business(4L);
        parent.setErrorMessage("member link failed");
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(false);
        when(outboxRepository.findFirstByOfflineSyncIdOrderByIdDesc(4L)).thenReturn(Optional.of(latest));
        when(outboxRepository.findFirstByOfflineSyncIdAndPublishStatusOrderByIdDesc(4L, Constants.OUTBOX_FAILED))
                .thenReturn(Optional.empty());
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(parent));
        when(offlineSyncRepository.failIfInProgress(any(), any(), any(), any())).thenReturn(1);

        service.failExhaustedRecovery(4L);

        assertEquals(Constants.OUTBOX_FAILED, latest.getPublishStatus());
        verify(offlineSyncRepository).failIfInProgress(4L, Constants.IN_PROGRESS, Constants.FAILED,
                "member link failed");
    }

    @Test
    void exhaustedRecoveryLeavesAPendingPublishAlone() {
        OfflineSyncOutbox latest = pending(32L);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(true);

        service.failExhaustedRecovery(4L);

        assertEquals(Constants.OUTBOX_PENDING, latest.getPublishStatus());
        verify(offlineSyncRepository, never()).failIfInProgress(any(), any(), any(), any());
    }

    @Test
    void exhaustedRecoveryDoesNotOverwriteSuccess() {
        OfflineSyncOutbox latest = pending(33L);
        latest.setOfflineSyncId(4L);
        latest.setPublishStatus(Constants.OUTBOX_PUBLISHED);
        latest.setLastError("stale");
        OfflineSync parent = business(4L);
        parent.setStatus(Constants.SUCCESS);
        when(outboxRepository.existsByOfflineSyncIdAndPublishStatus(4L, Constants.OUTBOX_PENDING)).thenReturn(false);
        when(outboxRepository.findFirstByOfflineSyncIdOrderByIdDesc(4L)).thenReturn(Optional.of(latest));
        when(offlineSyncRepository.findById(4L)).thenReturn(Optional.of(parent));

        service.failExhaustedRecovery(4L);

        assertEquals(Constants.SUCCESS, parent.getStatus());
        verify(offlineSyncRepository, never()).failIfInProgress(any(), any(), any(), any());
    }

    private static ListAppender<ILoggingEvent> attachLog() {
        Logger logger = (Logger) LoggerFactory.getLogger(
                com.mdtlabs.coreplatform.commonservice.common.Constants.LOGGER);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        return appender;
    }

    private static void detachLog(ListAppender<ILoggingEvent> appender) {
        Logger logger = (Logger) LoggerFactory.getLogger(
                com.mdtlabs.coreplatform.commonservice.common.Constants.LOGGER);
        logger.detachAppender(appender);
    }

    private static OfflineSync business(Long id) {
        OfflineSync row = row(id);
        row.setStatus(Constants.IN_PROGRESS);
        return row;
    }

    private static OfflineSync row(Long id) {
        OfflineSync row = new OfflineSync();
        row.setId(id);
        row.setType(Constants.HOUSEHOLD);
        row.setStatus(Constants.IN_PROGRESS);
        row.setRequestData(java.util.Map.of("referenceId", "hh"));
        return row;
    }

    private static OfflineSyncOutbox pending(Long id) {
        OfflineSyncOutbox row = new OfflineSyncOutbox();
        row.setId(id);
        row.setOfflineSyncId(id);
        row.setPublishStatus(Constants.OUTBOX_PENDING);
        row.setAttemptCount(0);
        row.setMessageBody("{\"payload\":\"body\"}");
        return row;
    }
}
