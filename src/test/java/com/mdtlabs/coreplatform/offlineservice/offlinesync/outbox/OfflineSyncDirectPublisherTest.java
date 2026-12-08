package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.AmqpIOException;
import org.springframework.messaging.MessageDeliveryException;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.test.util.ReflectionTestUtils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.producer.ConfirmedMessage;
import com.mdtlabs.coreplatform.offlineservice.producer.DispatchedConfirm;
import com.mdtlabs.coreplatform.offlineservice.producer.ProducerService;
import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;

@ExtendWith(MockitoExtension.class)
class OfflineSyncDirectPublisherTest {

    private static final String FIELD_BINDING = "RabbitMQProducerService-out-0";
    private static final String MIGRATION_BINDING = "RabbitMQMigrationProducerService-out-0";
    private static final String FIELD_DEVICE = "field-device";
    private static final String MIGRATION_DEVICE = "migration-runner";
    private static final String QUEUE = "request-queue";
    private static final long CIRCUIT_OPEN_MS = 10_000L;

    @Mock
    private ProducerService producerService;

    @Mock
    private OfflineSyncQueueMessageFactory messageFactory;

    @Mock
    private OfflineSyncOutboxService outboxService;

    @Mock
    private OfflineSyncPublishMetrics metrics;

    @Mock
    private DirectPublishConfirmations confirmations;

    private final AtomicLong clock = new AtomicLong(1_000_000_000L);

    private OfflineSyncDirectPublisher publisher;

    @BeforeEach
    void setUp() throws JsonProcessingException {
        publisher = new OfflineSyncDirectPublisher(producerService, messageFactory, outboxService, metrics,
                confirmations, clock::get);
        ReflectionTestUtils.setField(publisher, "requestQueueURL", QUEUE);
        ReflectionTestUtils.setField(publisher, "circuitOpenMs", CIRCUIT_OPEN_MS);
        lenient().when(producerService.bindingFor(any())).thenAnswer(invocation ->
                MIGRATION_DEVICE.equals(invocation.getArgument(0)) ? MIGRATION_BINDING : FIELD_BINDING);
        lenient().when(producerService.laneOf(any())).thenAnswer(invocation ->
                MIGRATION_BINDING.equals(invocation.getArgument(0)) ? Constants.LANE_MIGRATION : Constants.LANE_FIELD);
        lenient().when(producerService.confirmDeadline()).thenReturn(Long.MAX_VALUE);
        lenient().when(producerService.dispatchConfirmed(any())).thenAnswer(invocation ->
                new DispatchedConfirm(null, null, ((ConfirmedMessage) invocation.getArgument(0)).bindingName()));
        lenient().when(messageFactory.toMessageBody(any(), anyString())).thenAnswer(invocation ->
                "body-" + ((OfflineSync) invocation.getArgument(0)).getId());
        lenient().when(messageFactory.headersFor(any(), anyString())).thenAnswer(invocation -> {
            Map<String, Object> headers = new HashMap<>();
            headers.put(Constants.FIELD_TRACE_ID, ((OfflineSync) invocation.getArgument(0)).getId());
            headers.put(Constants.FIELD_MESSAGE_GROUP_ID, invocation.getArgument(1));
            return headers;
        });
        lenient().when(outboxService.enqueueFallback(any(), any(), any(), any(), any(), any())).thenReturn(true);
    }

    @Test
    void isGuardedByTheReliabilityFlag() {
        assertTrue(OfflineSyncDirectPublisher.class.isAnnotationPresent(ConditionalOnRabbitMqReliability.class));
    }

    @Test
    void ackWritesNoOutboxRowAndCountsADirectPublish() {
        publisher.publish(List.of(row(1L, "txn-1"), row(2L, "txn-2")), FIELD_DEVICE);

        ArgumentCaptor<ConfirmedMessage> sent = ArgumentCaptor.forClass(ConfirmedMessage.class);
        verify(producerService, times(2)).dispatchConfirmed(sent.capture());
        verify(producerService, times(2)).awaitConfirmed(any(), anyLong());
        ConfirmedMessage first = sent.getAllValues().getFirst();
        assertEquals(FIELD_BINDING, first.bindingName());
        assertEquals("body-1", first.messageBody());
        assertEquals(QUEUE, first.requestQueueURL());
        assertEquals(1L, first.messageAttributes().get(Constants.FIELD_TRACE_ID));
        assertEquals(first.messageGroupId(), first.messageAttributes().get(Constants.FIELD_MESSAGE_GROUP_ID));
        verify(metrics, times(2)).directPublished(Constants.LANE_FIELD);
        verify(outboxService, never()).enqueueFallback(any(), any(), any(), any(), any(), any());
        verify(outboxService, never()).failWithoutRetry(any(), any());
        verify(metrics, never()).publishFailure(any(), any());
        // One Redis round trip for the batch tells the sweeper both rows reached the broker.
        verify(confirmations).markConfirmed(List.of(1L, 2L));
    }

    @Test
    void theConfirmationsAreRecordedAfterEveryConfirmOfTheBatchWasAwaited() {
        publisher.publish(List.of(row(1L, "a"), row(2L, "b")), FIELD_DEVICE);

        InOrder order = inOrder(producerService, confirmations);
        order.verify(producerService, times(2)).awaitConfirmed(any(), anyLong());
        order.verify(confirmations).markConfirmed(List.of(1L, 2L));
    }

    @Test
    void onlyAcknowledgedRowsOfABatchAreRecordedAsConfirmed() {
        doAnswer(invocation -> null)
                .doThrow(new IllegalStateException(Constants.NEGATIVE_PUBLISHER_CONFIRM))
                .doAnswer(invocation -> null)
                .when(producerService).awaitConfirmed(any(), anyLong());

        publisher.publish(List.of(row(1L, "a"), row(2L, "b"), row(3L, "c")), FIELD_DEVICE);

        verify(confirmations).markConfirmed(List.of(1L, 3L));
        verify(outboxService).enqueueFallback(eq(2L), eq("body-2"), eq("2"), eq("b"), eq(FIELD_DEVICE), any());
    }

    @Test
    void aBatchWithNoAcknowledgedRowRecordsNothing() {
        doThrow(new IllegalStateException(Constants.NEGATIVE_PUBLISHER_CONFIRM)).when(producerService)
                .awaitConfirmed(any(), anyLong());

        publisher.publish(List.of(row(1L, "a")), FIELD_DEVICE);

        verifyNoInteractions(confirmations);
    }

    @Test
    void aConfirmationThatCannotBeRecordedIsLoggedAndDoesNotFailTheRequestOrStoreAnOutboxRow() {
        doThrow(new IllegalStateException("redis down")).when(confirmations).markConfirmed(any());

        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            assertDoesNotThrow(() -> publisher.publish(List.of(row(5L, "e"), row(6L, "f")), FIELD_DEVICE));

            log.verify(() -> Logger.logWarn(argThat((String message) ->
                    message.startsWith(Constants.LOG_DIRECT_PUBLISH_PREFIX + Constants.LOG_DIRECT_PUBLISH_MARKER_FAILED)
                            && message.contains("[5, 6]") && message.contains(" lane=field")
                            && message.contains("redis down"))));
        }
        verify(metrics, times(2)).directPublished(Constants.LANE_FIELD);
        verify(outboxService, never()).enqueueFallback(any(), any(), any(), any(), any(), any());
    }

    @Test
    void everyConfirmIsAwaitedAfterAllMessagesOfTheBatchWereDispatched() {
        publisher.publish(List.of(row(1L, "a"), row(2L, "b")), FIELD_DEVICE);

        InOrder order = inOrder(producerService);
        order.verify(producerService, times(2)).dispatchConfirmed(any());
        order.verify(producerService).confirmDeadline();
        order.verify(producerService, times(2)).awaitConfirmed(any(), eq(Long.MAX_VALUE));
    }

    @Test
    void connectionRefusedFallsBackToTheOutboxWithAWarnCarryingTheTraceId() {
        doThrow(new RuntimeException(new ConnectException("Connection refused"))).when(producerService)
                .dispatchConfirmed(any());

        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            publisher.publish(List.of(row(7L, "txn-7")), FIELD_DEVICE);

            log.verify(() -> Logger.logWarn(argThat((String message) ->
                    message.startsWith(Constants.LOG_DIRECT_PUBLISH_PREFIX + Constants.LOG_DIRECT_PUBLISH_FALLBACK)
                            && message.contains(" traceId=7") && message.contains(" offlineSyncId=7")
                            && message.contains(" txnId=txn-7") && message.contains(" lane=field")
                            && message.contains(" kind=CONNECTION"))));
        }
        verify(outboxService).enqueueFallback(eq(7L), eq("body-7"), eq("7"), eq("txn-7"), eq(FIELD_DEVICE),
                argThat(reason -> reason.contains("Connection refused")));
        verify(metrics).publishFailure(PublishFailureClassifier.Kind.CONNECTION, Constants.LANE_FIELD);
        verify(metrics).publishFallback(PublishFailureClassifier.Kind.CONNECTION, Constants.LANE_FIELD);
        verify(metrics, never()).directPublished(any());
        verify(producerService, never()).awaitConfirmed(any(), anyLong());
    }

    @Test
    void unknownHostFallsBackToTheOutbox() {
        doThrow(new RuntimeException(new UnknownHostException("rabbitmq"))).when(producerService)
                .dispatchConfirmed(any());

        publisher.publish(List.of(row(8L, "txn-8")), FIELD_DEVICE);

        verify(outboxService).enqueueFallback(eq(8L), eq("body-8"), eq("8"), eq("txn-8"), eq(FIELD_DEVICE), any());
        verify(metrics).publishFallback(PublishFailureClassifier.Kind.CONNECTION, Constants.LANE_FIELD);
        assertTrue(publisher.isCircuitOpen());
    }

    @Test
    void aSocketConnectTimeoutStopsTheBatchOpensTheCircuitAndStoresEveryRowInTheOutbox() {
        // RABBIT_MQ_CONNECTION_TIMEOUT expired: the broker host does not answer the TCP connect.
        doThrow(new MessageDeliveryException(MessageBuilder.withPayload("body").build(),
                "failed to send Message to channel",
                new AmqpIOException(new SocketTimeoutException("Connect timed out"))))
                .when(producerService).dispatchConfirmed(any());

        publisher.publish(rows(12), FIELD_DEVICE);
        publisher.publish(List.of(row(13L, "next-request")), FIELD_DEVICE);

        // One connect attempt for the whole request, not one per message; the next request does not try at all.
        verify(producerService, times(1)).dispatchConfirmed(any());
        verify(producerService, never()).awaitConfirmed(any(), anyLong());
        verify(outboxService).enqueueFallback(eq(1L), eq("body-1"), eq("1"), eq("txn-1"), eq(FIELD_DEVICE),
                argThat(reason -> reason.contains("failed to send Message")));
        verify(outboxService, times(13)).enqueueFallback(any(), any(), any(), any(), any(), any());
        verify(metrics).publishFallback(PublishFailureClassifier.Kind.CONNECTION, Constants.LANE_FIELD);
        verify(metrics, times(12)).publishFallbackSkipped(Constants.LANE_FIELD);
        verify(outboxService).enqueueFallback(13L, "body-13", "13", "next-request", FIELD_DEVICE,
                Constants.DIRECT_PUBLISH_CIRCUIT_OPEN);
        verifyNoInteractions(confirmations);
        assertTrue(publisher.isCircuitOpen());
    }

    @Test
    void aConfirmTimeoutAfterTheSendIsNotStoredInTheOutboxAndIsLeftForTheSweeper() {
        doThrow(new IllegalStateException(Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM)).when(producerService)
                .awaitConfirmed(any(), anyLong());

        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            publisher.publish(List.of(row(9L, "txn-9")), FIELD_DEVICE);

            log.verify(() -> Logger.logWarn(argThat((String message) ->
                    message.startsWith(Constants.LOG_DIRECT_PUBLISH_PREFIX + Constants.LOG_DIRECT_PUBLISH_UNCONFIRMED)
                            && message.contains(" traceId=9") && message.contains(" txnId=txn-9")
                            && message.contains(" kind=TIMEOUT"))));
        }
        // The broker may already hold it, so an outbox copy would publish it twice.
        verify(outboxService, never()).enqueueFallback(any(), any(), any(), any(), any(), any());
        // Not confirmed either: if it was lost, the sweeper recovers the row after the stuck threshold.
        verifyNoInteractions(confirmations);
        verify(metrics).publishFailure(PublishFailureClassifier.Kind.TIMEOUT, Constants.LANE_FIELD);
        verify(metrics).publishUnconfirmed(Constants.LANE_FIELD);
        verify(metrics, never()).publishFallback(any(), any());
        verify(metrics, never()).directPublished(any());
        assertTrue(publisher.isCircuitOpen());
    }

    @Test
    void aTimeoutWhileHandingTheMessageOverIsStoredInTheOutbox() {
        doThrow(new IllegalStateException(Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM)).when(producerService)
                .dispatchConfirmed(any());

        publisher.publish(List.of(row(19L, "txn-19")), FIELD_DEVICE);

        // The send itself did not complete, so the broker cannot have the message.
        verify(outboxService).enqueueFallback(19L, "body-19", "19", "txn-19", FIELD_DEVICE,
                Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM);
        verify(metrics).publishFallback(PublishFailureClassifier.Kind.TIMEOUT, Constants.LANE_FIELD);
        verify(metrics, never()).publishUnconfirmed(any());
        assertTrue(publisher.isCircuitOpen());
    }

    @Test
    void aConfirmTimeoutMidBatchSendsTheUndispatchedRestToTheOutboxOnlyAfterTheDeadline() {
        doAnswer(invocation -> null)
                .doThrow(new IllegalStateException(Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM))
                .doThrow(new IllegalStateException(Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM))
                .when(producerService).awaitConfirmed(any(), anyLong());

        publisher.publish(List.of(row(1L, "a"), row(2L, "b"), row(3L, "c")), FIELD_DEVICE);
        publisher.publish(List.of(row(4L, "d")), FIELD_DEVICE);

        // All three were handed over in one batch: the ack is recorded, the two timeouts are left alone.
        verify(confirmations).markConfirmed(List.of(1L));
        verify(outboxService, never()).enqueueFallback(eq(2L), any(), any(), any(), any(), any());
        verify(outboxService, never()).enqueueFallback(eq(3L), any(), any(), any(), any(), any());
        verify(metrics, times(2)).publishUnconfirmed(Constants.LANE_FIELD);
        // The next request finds the circuit open and never sends, so the outbox is safe for it.
        verify(outboxService).enqueueFallback(4L, "body-4", "4", "d", FIELD_DEVICE,
                Constants.DIRECT_PUBLISH_CIRCUIT_OPEN);
    }

    @Test
    void nackFallsBackToTheOutboxAndLeavesTheCircuitClosed() {
        doThrow(new IllegalStateException(Constants.NEGATIVE_PUBLISHER_CONFIRM + " queue full"))
                .when(producerService).awaitConfirmed(any(), anyLong());

        publisher.publish(List.of(row(10L, "txn-10")), FIELD_DEVICE);

        verify(outboxService).enqueueFallback(10L, "body-10", "10", "txn-10", FIELD_DEVICE,
                Constants.NEGATIVE_PUBLISHER_CONFIRM + " queue full");
        verify(metrics).publishFallback(PublishFailureClassifier.Kind.NACK, Constants.LANE_FIELD);
        assertFalse(publisher.isCircuitOpen());
    }

    @Test
    void returnedMessageFallsBackToTheOutbox() {
        doThrow(new IllegalStateException(Constants.MESSAGE_RETURNED_BY_BROKER)).when(producerService)
                .awaitConfirmed(any(), anyLong());

        publisher.publish(List.of(row(11L, "txn-11")), FIELD_DEVICE);

        verify(outboxService).enqueueFallback(11L, "body-11", "11", "txn-11", FIELD_DEVICE,
                Constants.MESSAGE_RETURNED_BY_BROKER);
        verify(metrics).publishFallback(PublishFailureClassifier.Kind.RETURNED, Constants.LANE_FIELD);
        assertFalse(publisher.isCircuitOpen());
    }

    @Test
    void unknownFailureFallsBackToTheOutboxWithoutOpeningTheCircuit() {
        doThrow(new IllegalStateException("something unexpected")).when(producerService).dispatchConfirmed(any());

        publisher.publish(List.of(row(12L, "txn-12"), row(13L, "txn-13")), FIELD_DEVICE);

        // An unknown error is not proof the broker is down, so the second message is still attempted.
        verify(producerService, times(2)).dispatchConfirmed(any());
        verify(outboxService).enqueueFallback(12L, "body-12", "12", "txn-12", FIELD_DEVICE, "something unexpected");
        verify(outboxService).enqueueFallback(13L, "body-13", "13", "txn-13", FIELD_DEVICE, "something unexpected");
        verify(metrics, times(2)).publishFallback(PublishFailureClassifier.Kind.TRANSIENT, Constants.LANE_FIELD);
        assertFalse(publisher.isCircuitOpen());
    }

    @Test
    void permanentFailureWritesNoOutboxRowAndFailsTheRow() {
        doThrow(new MessageConversionException("cannot convert")).when(producerService).dispatchConfirmed(any());

        publisher.publish(List.of(row(14L, "txn-14")), FIELD_DEVICE);

        verify(outboxService, never()).enqueueFallback(any(), any(), any(), any(), any(), any());
        verify(outboxService).failWithoutRetry(14L, "cannot convert");
        verify(metrics).publishFailure(PublishFailureClassifier.Kind.PERMANENT, Constants.LANE_FIELD);
        verify(metrics, never()).publishFallback(any(), any());
        assertFalse(publisher.isCircuitOpen());
    }

    @Test
    void noBrokerConfiguredIsPermanentAndNotRetried() {
        doThrow(new IllegalStateException(Constants.NO_MESSAGE_BROKER)).when(producerService).dispatchConfirmed(any());

        publisher.publish(List.of(row(15L, null)), FIELD_DEVICE);

        verify(outboxService).failWithoutRetry(15L, Constants.NO_MESSAGE_BROKER);
        verify(outboxService, never()).enqueueFallback(any(), any(), any(), any(), any(), any());
    }

    @Test
    void aMessageThatCannotBeSerializedIsPermanentAndNeverSent() throws JsonProcessingException {
        doThrow(new JsonProcessingException("bad payload") { }).when(messageFactory).toMessageBody(any(), anyString());

        publisher.publish(List.of(row(16L, "txn-16")), FIELD_DEVICE);

        verify(producerService, never()).dispatchConfirmed(any());
        verify(outboxService).failWithoutRetry(eq(16L), argThat(reason -> reason.contains("bad payload")));
        verify(outboxService, never()).enqueueFallback(any(), any(), any(), any(), any(), any());
    }

    @Test
    void aFailingFailedMarkDoesNotFailTheRequest() {
        doThrow(new MessageConversionException("cannot convert")).when(producerService).dispatchConfirmed(any());
        doThrow(new IllegalStateException("db down")).when(outboxService).failWithoutRetry(any(), any());

        assertDoesNotThrow(() -> publisher.publish(List.of(row(17L, "txn-17")), FIELD_DEVICE));
    }

    @Test
    void midBatchConnectionFailureStopsTheBatchAndStoresTheRestWithoutAnAttempt() {
        doAnswer(invocation -> new DispatchedConfirm(null, null, FIELD_BINDING))
                .doThrow(new RuntimeException(new ConnectException("Connection refused")))
                .when(producerService).dispatchConfirmed(any());

        publisher.publish(List.of(row(1L, "a"), row(2L, "b"), row(3L, "c"), row(4L, "d")), FIELD_DEVICE);

        verify(producerService, times(2)).dispatchConfirmed(any());
        // The message handed over before the failure is still confirmed.
        verify(producerService, times(1)).awaitConfirmed(any(), anyLong());
        verify(metrics).directPublished(Constants.LANE_FIELD);
        verify(outboxService, never()).enqueueFallback(eq(1L), any(), any(), any(), any(), any());
        verify(outboxService).enqueueFallback(eq(2L), eq("body-2"), eq("2"), eq("b"), eq(FIELD_DEVICE), any());
        verify(outboxService).enqueueFallback(eq(3L), eq("body-3"), eq("3"), eq("c"), eq(FIELD_DEVICE),
                argThat(reason -> reason.contains("Connection refused")));
        verify(outboxService).enqueueFallback(eq(4L), eq("body-4"), eq("4"), eq("d"), eq(FIELD_DEVICE), any());
        verify(metrics, times(1)).publishFailure(PublishFailureClassifier.Kind.CONNECTION, Constants.LANE_FIELD);
        verify(metrics, times(2)).publishFallbackSkipped(Constants.LANE_FIELD);
        verify(confirmations).markConfirmed(List.of(1L));
    }

    @Test
    void aConnectionFailureInTheFirstBatchSendsLaterBatchesStraightToTheOutbox() {
        doThrow(new RuntimeException(new ConnectException("Connection refused"))).when(producerService)
                .dispatchConfirmed(any());

        publisher.publish(rows(15), FIELD_DEVICE);

        verify(producerService, times(1)).dispatchConfirmed(any());
        verify(outboxService, times(15)).enqueueFallback(any(), any(), any(), any(), any(), any());
        verify(metrics, times(14)).publishFallbackSkipped(Constants.LANE_FIELD);
    }

    @Test
    void whileTheCircuitIsOpenNewRequestsGoStraightToTheOutbox() {
        doThrow(new RuntimeException(new ConnectException("Connection refused"))).when(producerService)
                .dispatchConfirmed(any());
        publisher.publish(List.of(row(1L, "a")), FIELD_DEVICE);
        assertTrue(publisher.isCircuitOpen());

        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(CIRCUIT_OPEN_MS - 1));
        publisher.publish(List.of(row(2L, "b")), FIELD_DEVICE);

        verify(producerService, times(1)).dispatchConfirmed(any());
        verify(outboxService).enqueueFallback(2L, "body-2", "2", "b", FIELD_DEVICE,
                Constants.DIRECT_PUBLISH_CIRCUIT_OPEN);
        verify(metrics).publishFallbackSkipped(Constants.LANE_FIELD);
    }

    @Test
    void directPublishingResumesAfterTheCircuitWindow() {
        doThrow(new RuntimeException(new ConnectException("Connection refused")))
                .doAnswer(invocation -> new DispatchedConfirm(null, null, FIELD_BINDING))
                .when(producerService).dispatchConfirmed(any());
        publisher.publish(List.of(row(1L, "a")), FIELD_DEVICE);

        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(CIRCUIT_OPEN_MS));
        publisher.publish(List.of(row(2L, "b")), FIELD_DEVICE);
        publisher.publish(List.of(row(3L, "c")), FIELD_DEVICE);

        verify(producerService, times(3)).dispatchConfirmed(any());
        verify(metrics, times(2)).directPublished(Constants.LANE_FIELD);
        verify(outboxService, never()).enqueueFallback(eq(2L), any(), any(), any(), any(), any());
        verify(outboxService, never()).enqueueFallback(eq(3L), any(), any(), any(), any(), any());
        assertFalse(publisher.isCircuitOpen());
    }

    @Test
    void onlyOneCallerProbesTheBrokerWhenTheWindowEnds() {
        doThrow(new RuntimeException(new ConnectException("Connection refused")))
                .doAnswer(invocation -> {
                    // A second request arriving while the probe is in flight must not also try the broker.
                    publisher.publish(List.of(row(3L, "concurrent")), FIELD_DEVICE);
                    return new DispatchedConfirm(null, null, FIELD_BINDING);
                })
                .when(producerService).dispatchConfirmed(any());
        publisher.publish(List.of(row(1L, "a")), FIELD_DEVICE);
        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(CIRCUIT_OPEN_MS + 1));

        publisher.publish(List.of(row(2L, "probe")), FIELD_DEVICE);

        verify(producerService, times(2)).dispatchConfirmed(any());
        verify(outboxService).enqueueFallback(3L, "body-3", "3", "concurrent", FIELD_DEVICE,
                Constants.DIRECT_PUBLISH_CIRCUIT_OPEN);
        verify(metrics).directPublished(Constants.LANE_FIELD);
        assertFalse(publisher.isCircuitOpen());
    }

    @Test
    void aFailedProbeKeepsTheCircuitOpenForAnotherWindow() {
        doThrow(new RuntimeException(new ConnectException("Connection refused"))).when(producerService)
                .dispatchConfirmed(any());
        publisher.publish(List.of(row(1L, "a")), FIELD_DEVICE);
        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(CIRCUIT_OPEN_MS + 1));

        publisher.publish(List.of(row(2L, "probe")), FIELD_DEVICE);
        publisher.publish(List.of(row(3L, "after")), FIELD_DEVICE);

        verify(producerService, times(2)).dispatchConfirmed(any());
        verify(outboxService).enqueueFallback(3L, "body-3", "3", "after", FIELD_DEVICE,
                Constants.DIRECT_PUBLISH_CIRCUIT_OPEN);
        assertTrue(publisher.isCircuitOpen());
    }

    @Test
    void theCircuitOpenedAndClosedLinesAreLoggedOncePerTransition() {
        doThrow(new RuntimeException(new ConnectException("Connection refused")))
                .doThrow(new RuntimeException(new ConnectException("Connection refused")))
                .doAnswer(invocation -> new DispatchedConfirm(null, null, FIELD_BINDING))
                .when(producerService).dispatchConfirmed(any());
        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            publisher.publish(List.of(row(1L, "a"), row(2L, "b")), FIELD_DEVICE);
            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(CIRCUIT_OPEN_MS + 1));
            publisher.publish(List.of(row(3L, "c")), FIELD_DEVICE);
            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(CIRCUIT_OPEN_MS + 1));
            publisher.publish(List.of(row(4L, "d")), FIELD_DEVICE);
            publisher.publish(List.of(row(5L, "e")), FIELD_DEVICE);

            log.verify(() -> Logger.logWarn(argThat((String message) ->
                    message.contains(Constants.LOG_DIRECT_PUBLISH_CIRCUIT_OPENED))), times(1));
            log.verify(() -> Logger.logInfo(argThat((String message) ->
                    message.contains(Constants.LOG_DIRECT_PUBLISH_CIRCUIT_CLOSED))), times(1));
        }
    }

    @Test
    void batchesLargerThanTenAreSplitWithOneConfirmDeadlineEach() {
        publisher.publish(rows(23), FIELD_DEVICE);

        verify(producerService, times(3)).confirmDeadline();
        verify(producerService, times(23)).dispatchConfirmed(any());
        verify(producerService, times(23)).awaitConfirmed(any(), anyLong());
        verify(metrics, times(23)).directPublished(Constants.LANE_FIELD);
        verify(confirmations, times(3)).markConfirmed(any());
        verify(outboxService, never()).enqueueFallback(any(), any(), any(), any(), any(), any());
    }

    @Test
    void aRowWithoutATxnIdIsPublishedAndFallsBackLikeAnyOther() {
        publisher.publish(List.of(row(20L, null)), FIELD_DEVICE);
        verify(metrics).directPublished(Constants.LANE_FIELD);

        doThrow(new IllegalStateException(Constants.NEGATIVE_PUBLISHER_CONFIRM)).when(producerService)
                .awaitConfirmed(any(), anyLong());
        publisher.publish(List.of(row(21L, null)), FIELD_DEVICE);
        verify(outboxService).enqueueFallback(eq(21L), eq("body-21"), eq("21"), isNull(), eq(FIELD_DEVICE), any());
    }

    @Test
    void aMigrationRequestIsPublishedOnTheMigrationBindingAndCountedOnItsLane() {
        publisher.publish(List.of(row(30L, "m")), MIGRATION_DEVICE);

        ArgumentCaptor<ConfirmedMessage> sent = ArgumentCaptor.forClass(ConfirmedMessage.class);
        verify(producerService).dispatchConfirmed(sent.capture());
        assertEquals(MIGRATION_BINDING, sent.getValue().bindingName());
        verify(metrics).directPublished(Constants.LANE_MIGRATION);
    }

    @Test
    void aFailedOutboxInsertIsLoggedAndDoesNotFailTheRequest() {
        doThrow(new RuntimeException(new ConnectException("Connection refused"))).when(producerService)
                .dispatchConfirmed(any());
        when(outboxService.enqueueFallback(any(), any(), any(), any(), any(), any()))
                .thenThrow(new IllegalStateException("database unavailable"));

        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            assertDoesNotThrow(() -> publisher.publish(List.of(row(40L, "x"), row(41L, "y")), FIELD_DEVICE));

            log.verify(() -> Logger.logError(argThat((String message) ->
                    message.contains(Constants.LOG_DIRECT_PUBLISH_OUTBOX_FAILED) && message.contains(" traceId=40")),
                    any(Exception.class)));
        }
    }

    @Test
    void anExistingPendingOutboxRowIsNotDuplicated() {
        doThrow(new IllegalStateException(Constants.NEGATIVE_PUBLISHER_CONFIRM)).when(producerService)
                .awaitConfirmed(any(), anyLong());
        when(outboxService.enqueueFallback(any(), any(), any(), any(), any(), any())).thenReturn(false);

        assertDoesNotThrow(() -> publisher.publish(List.of(row(50L, "dup")), FIELD_DEVICE));
        verify(outboxService, times(1)).enqueueFallback(any(), any(), any(), any(), any(), any());
    }

    @Test
    void nothingToPublishTouchesNothing() {
        publisher.publish(List.of(), FIELD_DEVICE);
        publisher.publish(null, FIELD_DEVICE);

        verifyNoInteractions(producerService, outboxService, metrics, messageFactory, confirmations);
    }

    @Test
    void aZeroCircuitWindowRetriesTheBrokerOnTheNextRequest() {
        ReflectionTestUtils.setField(publisher, "circuitOpenMs", 0L);
        doThrow(new RuntimeException(new ConnectException("Connection refused")))
                .doAnswer(invocation -> new DispatchedConfirm(null, null, FIELD_BINDING))
                .when(producerService).dispatchConfirmed(any());

        publisher.publish(List.of(row(1L, "a")), FIELD_DEVICE);
        publisher.publish(List.of(row(2L, "b")), FIELD_DEVICE);

        verify(producerService, times(2)).dispatchConfirmed(any());
        verify(metrics).directPublished(Constants.LANE_FIELD);
    }

    @Test
    void theSpringConstructorUsesTheSystemClock() {
        OfflineSyncDirectPublisher springBuilt = new OfflineSyncDirectPublisher(producerService, messageFactory,
                outboxService, metrics, confirmations);
        ReflectionTestUtils.setField(springBuilt, "requestQueueURL", QUEUE);

        springBuilt.publish(List.of(row(60L, "s")), FIELD_DEVICE);

        assertFalse(springBuilt.isCircuitOpen());
        verify(metrics).directPublished(Constants.LANE_FIELD);
    }

    private static List<OfflineSync> rows(int count) {
        List<OfflineSync> rows = new ArrayList<>();
        for (long id = 1; id <= count; id++) {
            rows.add(row(id, "txn-" + id));
        }
        return rows;
    }

    private static OfflineSync row(Long id, String txnId) {
        OfflineSync row = new OfflineSync();
        row.setId(id);
        row.setTxnId(txnId);
        row.setType(Constants.HOUSEHOLD);
        row.setStatus(Constants.IN_PROGRESS);
        return row;
    }
}
