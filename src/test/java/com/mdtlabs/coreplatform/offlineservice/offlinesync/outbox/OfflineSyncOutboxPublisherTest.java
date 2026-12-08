package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.InOrder;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.integration.MessageTimeoutException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.test.util.ReflectionTestUtils;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.producer.DispatchedConfirm;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

@ExtendWith(MockitoExtension.class)
class OfflineSyncOutboxPublisherTest {

    @Mock
    private OfflineSyncOutboxClaimService claimService;

    @Mock
    private OfflineSyncOutboxService outboxService;

    @Mock
    private OfflineSyncQueueMessageFactory messageFactory;

    @Mock
    private ProducerService producerService;

    @Mock
    private OfflineSyncPublishMetrics metrics;

    private OfflineSyncOutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new OfflineSyncOutboxPublisher(claimService, outboxService, messageFactory, producerService, metrics);
        ReflectionTestUtils.setField(publisher, "requestQueueURL", "queue");
        ReflectionTestUtils.setField(publisher, "batchSize", 20);
        ReflectionTestUtils.setField(publisher, "maxBatches", 50);
        ReflectionTestUtils.setField(publisher, "leaseSeconds", 30);
        ReflectionTestUtils.setField(publisher, "maxNackAttempts", 8);
        lenient().when(producerService.laneOf(any())).thenAnswer(invocation ->
                MIGRATION_BINDING.equals(invocation.getArgument(0)) ? Constants.LANE_MIGRATION : Constants.LANE_FIELD);
    }

    private static final String MIGRATION_BINDING = "RabbitMQMigrationProducerService-out-0";

    @Test
    void marksPublishedOnlyAfterAConfirmedSend() throws Exception {
        OfflineSyncOutbox row = pending(1L, 0);
        when(claimService.claimPending(any(), any(), anyInt())).thenReturn(List.of(row));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        acceptDispatch();

        publisher.publishPending();

        InOrder order = inOrder(producerService, outboxService);
        order.verify(producerService).dispatchConfirmed(any());
        order.verify(producerService).awaitConfirmed(any(), anyLong());
        order.verify(outboxService).markPublished(1L);
        verify(outboxService, never()).scheduleRetry(any(), any());
        verify(metrics).outboxPublished(Constants.LANE_FIELD);
    }

    @Test
    void connectionFailureRetriesAndDoesNotSendTheRestOfTheBatch() throws Exception {
        ReflectionTestUtils.setField(publisher, "batchSize", 2);
        when(claimService.claimPending(any(), any(), eq(2))).thenReturn(
                List.of(pending(1L, 0), pending(2L, 0)), List.of(pending(3L, 0), pending(4L, 0)));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        doThrow(new RuntimeException(new UnknownHostException("rabbitmq"))).when(producerService)
                .dispatchConfirmed(any());

        publisher.publishPending();

        verify(producerService).dispatchConfirmed(any());
        verify(producerService, never()).awaitConfirmed(any(), anyLong());
        verify(claimService, times(1)).claimPending(any(), any(), eq(2));
        verify(outboxService).scheduleRetry(eq(1L), any());
        verify(outboxService).scheduleRetry(eq(2L), any());
        verify(outboxService, never()).markPublished(any());
        verify(metrics, times(2)).outboxRetry(Constants.LANE_FIELD);
    }

    @Test
    void aSocketConnectTimeoutAlsoStopsTheRunInsteadOfWaitingOnEveryRow() throws Exception {
        ReflectionTestUtils.setField(publisher, "batchSize", 2);
        when(claimService.claimPending(any(), any(), eq(2))).thenReturn(
                List.of(pending(1L, 0), pending(2L, 0)), List.of(pending(3L, 0), pending(4L, 0)));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        doThrow(new AmqpIOException(new SocketTimeoutException("Connect timed out"))).when(producerService)
                .dispatchConfirmed(any());

        publisher.publishPending();

        // Same as a refused connection: one connect attempt, the rest of the claim retried, no further claims.
        verify(producerService).dispatchConfirmed(any());
        verify(claimService, times(1)).claimPending(any(), any(), eq(2));
        verify(outboxService).scheduleRetry(eq(1L), any());
        verify(outboxService).scheduleRetry(eq(2L), any());
        verify(outboxService, never()).markFailed(any(), any());
    }

    @Test
    void nackStaysPendingUntilTheCapThenFails() throws Exception {
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        acceptDispatch();
        doThrow(new IllegalStateException("Negative publisher confirm received")).when(producerService)
                .awaitConfirmed(any(), anyLong());
        when(claimService.claimPending(any(), any(), anyInt())).thenReturn(List.of(pending(3L, 0)));

        publisher.publishPending();

        verify(outboxService).scheduleRetry(eq(3L), any());
        verify(outboxService, never()).markFailed(any(), any());

        when(claimService.claimPending(any(), any(), anyInt())).thenReturn(List.of(pending(3L, 7)));
        publisher.publishPending();
        verify(outboxService).markFailed(3L, "Negative publisher confirm received");
    }

    @Test
    void returnedMessageIsNotMarkedPublished() throws Exception {
        when(claimService.claimPending(any(), any(), anyInt())).thenReturn(List.of(pending(4L, 0)));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        acceptDispatch();
        doThrow(new IllegalStateException("Message was returned by the broker")).when(producerService)
                .awaitConfirmed(any(), anyLong());

        publisher.publishPending();

        verify(outboxService, never()).markPublished(any());
        verify(outboxService).scheduleRetry(eq(4L), any());
    }

    @Test
    void confirmTimeoutAbortsTheBatch() throws Exception {
        ReflectionTestUtils.setField(publisher, "batchSize", 2);
        when(claimService.claimPending(any(), any(), eq(2))).thenReturn(
                List.of(pending(5L, 0), pending(6L, 0)), List.of(pending(9L, 0)));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        acceptDispatch();
        doThrow(new MessageTimeoutException("Timed out awaiting publisher confirm")).when(producerService)
                .awaitConfirmed(any(), anyLong());

        publisher.publishPending();

        verify(producerService, times(2)).dispatchConfirmed(any());
        verify(producerService, times(2)).awaitConfirmed(any(), anyLong());
        verify(claimService, times(1)).claimPending(any(), any(), eq(2));
        verify(outboxService).scheduleRetry(eq(5L), any());
        verify(outboxService).scheduleRetry(eq(6L), any());
    }

    @Test
    void publishesAgainAfterTheBrokerRecovers() throws Exception {
        OfflineSyncOutbox row = pending(7L, 1);
        when(claimService.claimPending(any(), any(), anyInt())).thenReturn(List.of(row));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        doThrow(new RuntimeException(new UnknownHostException("rabbitmq")))
                .doReturn(dispatched())
                .when(producerService).dispatchConfirmed(any());

        publisher.publishPending();
        publisher.publishPending();

        verify(outboxService).scheduleRetry(eq(7L), any());
        verify(outboxService).markPublished(7L);
    }

    @Test
    void permanentErrorIsNotRetried() throws Exception {
        when(claimService.claimPending(any(), any(), anyInt())).thenReturn(List.of(pending(8L, 0)), List.of());
        when(messageFactory.headersOf(anyString())).thenThrow(new IllegalArgumentException(
                Constants.MALFORMED_OFFLINE_SYNC_MESSAGE));

        publisher.publishPending();
        publisher.publishPending();

        verify(outboxService).markFailed(8L, Constants.MALFORMED_OFFLINE_SYNC_MESSAGE);
        verify(outboxService, never()).scheduleRetry(any(), any());
        verify(producerService, never()).dispatchConfirmed(any());
    }

    @Test
    void oneRunDrainsUntilTheClaimComesBackShort() throws Exception {
        ReflectionTestUtils.setField(publisher, "batchSize", 2);
        when(claimService.claimPending(any(), any(), eq(2))).thenReturn(
                List.of(pending(1L, 0), pending(2L, 0)),
                List.of(pending(3L, 0), pending(4L, 0)),
                List.of(pending(5L, 0)));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        acceptDispatch();

        publisher.publishPending();

        verify(claimService, times(3)).claimPending(any(), any(), eq(2));
        verify(outboxService).markPublished(1L);
        verify(outboxService).markPublished(2L);
        verify(outboxService).markPublished(3L);
        verify(outboxService).markPublished(4L);
        verify(outboxService).markPublished(5L);
        verify(producerService, times(5)).awaitConfirmed(any(), anyLong());
    }

    @Test
    void aFullBatchDispatchesEveryMessageBeforeWaitingForConfirms() throws Exception {
        ReflectionTestUtils.setField(publisher, "batchSize", 2);
        when(claimService.claimPending(any(), any(), eq(2))).thenReturn(
                List.of(pending(1L, 0), pending(2L, 0)), List.of());
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        List<String> order = new ArrayList<>();
        when(producerService.dispatchConfirmed(any())).thenAnswer(invocation -> {
            order.add("dispatch");
            return dispatched();
        });
        org.mockito.Mockito.doAnswer(invocation -> {
            order.add("await");
            return null;
        }).when(producerService).awaitConfirmed(any(), anyLong());

        publisher.publishPending();

        assertEquals(List.of("dispatch", "dispatch", "await", "await"), order);
        verify(outboxService).markPublished(1L);
        verify(outboxService).markPublished(2L);
    }

    @Test
    void drainStopsAtTheBatchCap() throws Exception {
        ReflectionTestUtils.setField(publisher, "batchSize", 2);
        ReflectionTestUtils.setField(publisher, "maxBatches", 1);
        when(claimService.claimPending(any(), any(), eq(2))).thenReturn(List.of(pending(1L, 0), pending(2L, 0)));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        acceptDispatch();

        publisher.publishPending();

        verify(claimService, times(1)).claimPending(any(), any(), eq(2));
        verify(outboxService).markPublished(1L);
        verify(outboxService).markPublished(2L);
        verify(outboxService, never()).markPublished(3L);
    }

    @Test
    void requestedBatchIsCappedAtTheClaimLimit() {
        ReflectionTestUtils.setField(publisher, "batchSize", 500);
        when(claimService.claimPending(any(), any(), eq(OfflineSyncOutboxClaimService.MAX_BATCH))).thenReturn(List.of());

        publisher.publishPending();

        verify(claimService).claimPending(any(), any(), eq(100));
    }

    @Test
    void afterCommitPublishesWithoutWaitingOnTheCaller() {
        when(claimService.claimPending(any(), any(), anyInt())).thenReturn(List.of());

        publisher.afterCommit(new OfflineSyncOutboxPendingEvent());

        verify(claimService, timeout(2000)).claimPending(any(), any(), anyInt());
        publisher.shutdown();
    }

    @Test
    void scheduledPublishHoldsTheShedLock() throws Exception {
        SchedulerLock lock = OfflineSyncOutboxPublisher.class.getMethod("publishPendingScheduled")
                .getAnnotation(SchedulerLock.class);
        assertEquals("TaskScheduler_offlineSyncOutbox", lock.name());
        assertEquals("${app.outbox.publisher.delay-ms:1000}",
                OfflineSyncOutboxPublisher.class.getMethod("publishPendingScheduled")
                        .getAnnotation(Scheduled.class).fixedDelayString());
    }

    // UHIS-3190 + UHIS-3069 - each row is sent to the binding stored on it.

    @Test
    void everyRowIsSentToTheBindingStoredOnIt() throws Exception {
        OfflineSyncOutbox fieldRow = pending(1L, 0);
        OfflineSyncOutbox migrationRow = pending(2L, 0);
        migrationRow.setDestination(MIGRATION_BINDING);
        when(claimService.claimPending(any(), any(), anyInt())).thenReturn(List.of(fieldRow, migrationRow));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        acceptDispatch();

        publisher.publishPending();

        org.mockito.ArgumentCaptor<com.mdtlabs.coreplatform.offlineservice.producer.ConfirmedMessage> sent =
                org.mockito.ArgumentCaptor.forClass(
                        com.mdtlabs.coreplatform.offlineservice.producer.ConfirmedMessage.class);
        verify(producerService, times(2)).dispatchConfirmed(sent.capture());
        assertEquals("binding", sent.getAllValues().get(0).bindingName());
        assertEquals(MIGRATION_BINDING, sent.getAllValues().get(1).bindingName());
        verify(outboxService).markPublished(1L);
        verify(outboxService).markPublished(2L);
        verify(metrics).outboxPublished(Constants.LANE_FIELD);
        verify(metrics).outboxPublished(Constants.LANE_MIGRATION);
    }

    @Test
    void aNackOnAMigrationRowStaysRetryableAndIsCountedOnTheMigrationLane() throws Exception {
        OfflineSyncOutbox migrationRow = pending(5L, 0);
        migrationRow.setDestination(MIGRATION_BINDING);
        when(claimService.claimPending(any(), any(), anyInt())).thenReturn(List.of(migrationRow));
        when(messageFactory.headersOf(anyString())).thenReturn(headers());
        acceptDispatch();
        doThrow(new IllegalStateException("Negative publisher confirm received")).when(producerService)
                .awaitConfirmed(any(), anyLong());

        publisher.publishPending();

        verify(outboxService, never()).markPublished(any());
        verify(outboxService).scheduleRetry(eq(5L), any());
        verify(metrics).publishFailure(PublishFailureClassifier.Kind.NACK, Constants.LANE_MIGRATION);
        verify(metrics).outboxRetry(Constants.LANE_MIGRATION);
    }

    private void acceptDispatch() {
        when(producerService.dispatchConfirmed(any())).thenReturn(dispatched());
    }

    private static DispatchedConfirm dispatched() {
        return new DispatchedConfirm(new CorrelationData("confirm"), null, "binding");
    }

    private static Map<String, Object> headers() {
        return Map.of(Constants.FIELD_TRACE_ID, 1L, Constants.FIELD_MESSAGE_GROUP_ID, "group");
    }

    private static OfflineSyncOutbox pending(Long id, int attempts) {
        OfflineSyncOutbox row = new OfflineSyncOutbox();
        row.setId(id);
        row.setOfflineSyncId(id);
        row.setTraceId(String.valueOf(id));
        row.setTxnId("txn-" + id);
        row.setDestination("binding");
        row.setMessageBody("body");
        row.setPublishStatus(Constants.OUTBOX_PENDING);
        row.setAttemptCount(attempts);
        return row;
    }
}
