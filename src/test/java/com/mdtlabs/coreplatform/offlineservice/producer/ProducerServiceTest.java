package com.mdtlabs.coreplatform.offlineservice.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.TestDataProvider;
import io.awspring.cloud.sqs.operations.SendResult;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.integration.MessageTimeoutException;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.ConnectException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.mdtlabs.coreplatform.commonservice.common.logger.MdcFilter;

/**
 * <p>
 * This class has the test methods for Producer Service class.
 * </p>
 *
 * @author Praveen created on Mar 29, 2024
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class ProducerServiceTest {

    @InjectMocks
    ProducerService producerService;

    @Mock
    private SqsTemplate sqsTemplate;

    @Mock
    private StreamBridge streamBridge;

    @Test
    void sendMessage() throws JsonProcessingException {
        //given
        Map<String, Object> messageAttributes = new HashMap<>();
        String serializedData = TestDataProvider.serializeData(TestDataProvider.getHouseholdData());
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.TRUE);

        //when
        when(sqsTemplate.send(any())).thenReturn(mock(SendResult.class));
        when(streamBridge.send(anyString(), anyList())).thenReturn(true);

        //then
        producerService.sendMessage(serializedData, TestConstants.GROUP_ID,
                messageAttributes, TestConstants.QUEUE_URL, false);
        verify(sqsTemplate, atLeastOnce()).send(any());
    }

    @Test
    void sendMessageWhenIsAwsSqsEnabledAndIsRabbitMqSqsEnabledIsFalse() throws JsonProcessingException {
        //given
        Map<String, Object> messageAttributes = new HashMap<>();
        String serializedData = TestDataProvider.serializeData(TestDataProvider.getHouseholdData());
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.FALSE);

        //then
        producerService.sendMessage(serializedData, TestConstants.GROUP_ID,
                messageAttributes, TestConstants.QUEUE_URL, false);
        verify(sqsTemplate, never()).send(any());
    }

    @Test
    void sendBulkMessage() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        Message<String> message = MessageBuilder
                .withPayload(serializedData)
                .copyHeaders(TestDataProvider.getMessageHeader(TestConstants.ONE))
                .build();
        List<Message<String>> messageEntries = List.of(message);
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.TRUE);

        when(sqsTemplate.send(any())).thenReturn(mock(SendResult.class));
        when(streamBridge.send(anyString(), anyList())).thenReturn(true);

        //then
        producerService.sendBulkMessage(messageEntries, TestConstants.QUEUE_URL, false);
        verify(sqsTemplate, atLeastOnce()).sendMany(TestConstants.QUEUE_URL, messageEntries);
    }

    @Test
    void sendBulkMessageWhenIsAwsSqsEnabledAndIsRabbitMqSqsEnabledIsFalse() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        Message<String> message = MessageBuilder
                .withPayload(serializedData)
                .copyHeaders(TestDataProvider.getMessageHeader(TestConstants.ONE))
                .build();
        List<Message<String>> messageEntries = List.of(message);
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.FALSE);

        //then
        producerService.sendBulkMessage(messageEntries, TestConstants.QUEUE_URL, false);
        verify(sqsTemplate, never()).sendMany(TestConstants.QUEUE_URL, messageEntries);

    }

    @Test
    void sendMessageLogsTraceOnSuccessWhenMqTraceEnabled() throws JsonProcessingException {
        //given
        Map<String, Object> messageAttributes = new HashMap<>();
        String serializedData = TestDataProvider.serializeData(TestDataProvider.getHouseholdData());
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, "mqTraceEnabled", true);
        ReflectionTestUtils.setField(producerService, "producerChannel", TestConstants.CLIENT);

        //when
        when(streamBridge.send(anyString(), any(Message.class))).thenReturn(true);

        //then
        producerService.sendMessage(serializedData, TestConstants.GROUP_ID,
                messageAttributes, TestConstants.QUEUE_URL, false);
        verify(streamBridge, atLeastOnce()).send(anyString(), any(Message.class));
    }

    @Test
    void sendMessageLogsTraceAndRethrowsWhenMqTraceEnabledAndSendFails() throws JsonProcessingException {
        //given
        Map<String, Object> messageAttributes = new HashMap<>();
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, "mqTraceEnabled", true);
        ReflectionTestUtils.setField(producerService, "producerChannel", TestConstants.CLIENT);

        //when
        doThrow(new RuntimeException(TestConstants.EXCEPTION)).when(streamBridge).send(anyString(), any(Message.class));

        //then
        assertThrows(RuntimeException.class, () -> producerService.sendMessage(serializedData, TestConstants.GROUP_ID,
                messageAttributes, TestConstants.QUEUE_URL, false));
    }

    @Test
    void sendBulkMessageLogsTraceOnSuccessWhenMqTraceEnabled() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        Message<String> message = MessageBuilder
                .withPayload(serializedData)
                .copyHeaders(TestDataProvider.getMessageHeader(TestConstants.ONE))
                .build();
        List<Message<String>> messageEntries = List.of(message);
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, "mqTraceEnabled", true);
        ReflectionTestUtils.setField(producerService, "producerChannel", TestConstants.CLIENT);
        ReflectionTestUtils.setField(producerService, "instanceId", TestConstants.CLIENT);

        when(streamBridge.send(anyString(), any(Message.class))).thenReturn(true);

        //then
        producerService.sendBulkMessage(messageEntries, TestConstants.QUEUE_URL, false);
        verify(streamBridge, atLeastOnce()).send(anyString(), any(Message.class));
    }

    @Test
    void sendBulkMessageLogsTraceAndRethrowsWhenMqTraceEnabledAndSendFails() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        Message<String> message = MessageBuilder
                .withPayload(serializedData)
                .copyHeaders(TestDataProvider.getMessageHeader(TestConstants.ONE))
                .build();
        List<Message<String>> messageEntries = List.of(message);
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, "mqTraceEnabled", true);
        ReflectionTestUtils.setField(producerService, "producerChannel", TestConstants.CLIENT);

        doThrow(new RuntimeException(TestConstants.EXCEPTION)).when(streamBridge).send(anyString(), any(Message.class));

        //then
        assertThrows(RuntimeException.class,
                () -> producerService.sendBulkMessage(messageEntries, TestConstants.QUEUE_URL, false));
    }

    // UHIS-3069 - deviceId-based lane routing.

    private static final String FIELD_CHANNEL = "fieldChannel";
    private static final String MIGRATION_CHANNEL = "migrationChannel";
    private static final String MIGRATION_DEVICE = "b1e0c790-b228-4b38-b2ea-7316f69d11c3";
    private static final String FIELD_DEVICE = "9f31c4aa-1111-4d2b-9c77-0bb4f2d2a501";

    private void configureLanes() {
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, "producerChannel", FIELD_CHANNEL);
        ReflectionTestUtils.setField(producerService, "migrationProducerChannel", MIGRATION_CHANNEL);
        ReflectionTestUtils.setField(producerService, "migrationDeviceIds", MIGRATION_DEVICE);
        producerService.initMigrationRouting();
        when(streamBridge.send(anyString(), any(Message.class))).thenReturn(true);
    }

    @Test
    void isMigrationDeviceMatchesConfiguredIdsOnly() {
        ReflectionTestUtils.setField(producerService, "migrationDeviceIds",
                " " + MIGRATION_DEVICE + " , 2222aaaa-0000-4444-8888-cccccccccccc ");
        producerService.initMigrationRouting();

        assertTrue(producerService.isMigrationDevice(MIGRATION_DEVICE));
        assertTrue(producerService.isMigrationDevice("2222aaaa-0000-4444-8888-cccccccccccc"));
        // Trimmed and compared case-insensitively, so a differently-cased id from the runner still matches.
        assertTrue(producerService.isMigrationDevice("  " + MIGRATION_DEVICE.toUpperCase() + "  "));
        assertFalse(producerService.isMigrationDevice(FIELD_DEVICE));
        assertFalse(producerService.isMigrationDevice(null));
        assertFalse(producerService.isMigrationDevice("  "));
    }

    @Test
    void isMigrationDeviceIsFalseWhenNothingIsConfigured() {
        ReflectionTestUtils.setField(producerService, "migrationDeviceIds", "");
        producerService.initMigrationRouting();

        assertFalse(producerService.isMigrationDevice(MIGRATION_DEVICE));
    }

    @Test
    void sendMessagePublishesMigrationTrafficToTheMigrationChannel() throws JsonProcessingException {
        configureLanes();

        producerService.sendMessage(TestDataProvider.serializeData(new HashMap<>()), TestConstants.GROUP_ID,
                new HashMap<>(), TestConstants.QUEUE_URL, true);

        verify(streamBridge).send(eq(MIGRATION_CHANNEL), any(Message.class));
        verify(streamBridge, never()).send(eq(FIELD_CHANNEL), any(Message.class));
    }

    @Test
    void sendMessagePublishesFieldTrafficToTheFieldChannel() throws JsonProcessingException {
        configureLanes();

        producerService.sendMessage(TestDataProvider.serializeData(new HashMap<>()), TestConstants.GROUP_ID,
                new HashMap<>(), TestConstants.QUEUE_URL, false);

        verify(streamBridge).send(eq(FIELD_CHANNEL), any(Message.class));
        verify(streamBridge, never()).send(eq(MIGRATION_CHANNEL), any(Message.class));
    }

    @Test
    void sendBulkMessagePublishesTheWholeBatchOnTheGivenLane() throws JsonProcessingException {
        configureLanes();
        String payload = TestDataProvider.serializeData(new HashMap<>());
        Message<String> first = MessageBuilder.withPayload(payload).build();
        Message<String> second = MessageBuilder.withPayload(payload).build();

        producerService.sendBulkMessage(List.of(first, second), TestConstants.QUEUE_URL, true);

        verify(streamBridge).send(MIGRATION_CHANNEL, first);
        verify(streamBridge).send(MIGRATION_CHANNEL, second);
        verify(streamBridge, never()).send(eq(FIELD_CHANNEL), any(Message.class));
    }

    @Test
    void sendBulkMessagePublishesFieldBatchesOnTheFieldChannel() throws JsonProcessingException {
        configureLanes();
        Message<String> message =
                MessageBuilder.withPayload(TestDataProvider.serializeData(new HashMap<>())).build();

        producerService.sendBulkMessage(List.of(message), TestConstants.QUEUE_URL, false);

        verify(streamBridge).send(FIELD_CHANNEL, message);
        verify(streamBridge, never()).send(eq(MIGRATION_CHANNEL), any(Message.class));
    }

    /**
     * Lane routing is a RabbitMQ concern only; the SQS path must keep sending to the queue URL it
     * was given, migration or not.
     */
    @Test
    void migrationLaneDoesNotAffectTheSqsPath() throws JsonProcessingException {
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.FALSE);
        SendResult<Object> sendResult = mock(SendResult.class);
        when(sqsTemplate.send(any())).thenReturn(sendResult);

        producerService.sendMessage(TestDataProvider.serializeData(new HashMap<>()), TestConstants.GROUP_ID,
                new HashMap<>(), TestConstants.QUEUE_URL, true);

        verify(sqsTemplate).send(any());
        verify(streamBridge, never()).send(anyString(), any(Message.class));
    }

    // UHIS-3190 + UHIS-3069 - the outbox resolves the lane once, from the row's deviceId.

    @Test
    void bindingForResolvesTheProducerBindingFromTheRowsDeviceId() {
        configureLanes();

        assertEquals(MIGRATION_CHANNEL, producerService.bindingFor(MIGRATION_DEVICE));
        assertEquals(MIGRATION_CHANNEL, producerService.bindingFor("  " + MIGRATION_DEVICE.toUpperCase() + " "));
        assertEquals(FIELD_CHANNEL, producerService.bindingFor(FIELD_DEVICE));
        assertEquals(FIELD_CHANNEL, producerService.bindingFor(null));
        assertEquals(FIELD_CHANNEL, producerService.bindingFor(" "));
    }

    @Test
    void bindingForIsTheFieldBindingWhenNoMigrationDeviceIsConfigured() {
        configureLanes();
        ReflectionTestUtils.setField(producerService, "migrationDeviceIds", "");
        producerService.initMigrationRouting();

        assertEquals(FIELD_CHANNEL, producerService.bindingFor(MIGRATION_DEVICE));
    }

    @Test
    void confirmedPublishGoesToTheBindingStoredOnTheOutboxRow() {
        configureLanes();
        completeConfirm(new CorrelationData.Confirm(true, null), null);

        producerService.sendConfirmed(MIGRATION_CHANNEL, "{}", "group", Map.of(Constants.FIELD_TRACE_ID, 1L),
                TestConstants.QUEUE_URL);

        verify(streamBridge).send(eq(MIGRATION_CHANNEL), any(Message.class));
        verify(streamBridge, never()).send(eq(FIELD_CHANNEL), any(Message.class));
        CorrelationData migrationCorrelation = correlationFromLastSend();
        assertTrue(migrationCorrelation.getFuture().isDone());
    }

    @Test
    void confirmedFieldPublishNeverTouchesTheMigrationBinding() {
        configureLanes();
        completeConfirm(new CorrelationData.Confirm(true, null), null);

        producerService.sendConfirmed(FIELD_CHANNEL, "{}", "group", Map.of(Constants.FIELD_TRACE_ID, 2L),
                TestConstants.QUEUE_URL);

        verify(streamBridge).send(eq(FIELD_CHANNEL), any(Message.class));
        verify(streamBridge, never()).send(eq(MIGRATION_CHANNEL), any(Message.class));
    }

    @Test
    void aNackOnTheMigrationBindingIsAPublishFailureForThatRow() {
        configureLanes();
        completeConfirm(new CorrelationData.Confirm(false, "migration exchange rejected"), null);

        Map<String, Object> headers = Map.of();
        IllegalStateException nack = assertThrows(IllegalStateException.class,
                () -> producerService.sendConfirmed(MIGRATION_CHANNEL, "{}", "group", headers, TestConstants.QUEUE_URL));

        assertTrue(nack.getMessage().contains(Constants.NEGATIVE_PUBLISHER_CONFIRM));
        verify(streamBridge, never()).send(eq(FIELD_CHANNEL), any(Message.class));
    }

    @Test
    void anUnroutableMigrationMessageIsNotConfirmedAsPublished() {
        configureLanes();
        ReturnedMessage returned = new ReturnedMessage(
                new org.springframework.amqp.core.Message(new byte[0], new MessageProperties()), 312, "NO_ROUTE", "x", "#");
        completeConfirm(new CorrelationData.Confirm(true, null), returned);

        Map<String, Object> headers = Map.of();
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> producerService.sendConfirmed(MIGRATION_CHANNEL, "{}", "group", headers, TestConstants.QUEUE_URL));

        assertTrue(error.getMessage().contains(Constants.MESSAGE_RETURNED_BY_BROKER));
    }

    /**
     * SQS mode has one request queue and no lanes. A migration-bound outbox row must reach SQS exactly
     * as a field one does, and must not be published to RabbitMQ.
     */
    @Test
    void sqsOnlyModeDeliversAMigrationBoundRowToSqsAndNeverToRabbit() {
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, "producerChannel", FIELD_CHANNEL);
        ReflectionTestUtils.setField(producerService, "migrationProducerChannel", MIGRATION_CHANNEL);
        when(sqsTemplate.send(any())).thenReturn(mock(SendResult.class));

        DispatchedConfirm dispatched = producerService.dispatchConfirmed(new ConfirmedMessage(MIGRATION_CHANNEL, "{}",
                "group", Map.of(Constants.FIELD_TRACE_ID, 3L), TestConstants.QUEUE_URL));
        producerService.awaitConfirmed(dispatched, producerService.confirmDeadline());

        verify(sqsTemplate).send(any());
        verify(streamBridge, never()).send(anyString(), any(Message.class));
    }

    @Test
    void aMissingBindingNameFallsBackToTheFieldBinding() {
        configureLanes();
        completeConfirm(new CorrelationData.Confirm(true, null), null);

        producerService.sendConfirmed(null, "{}", "group", Map.of(Constants.FIELD_TRACE_ID, 4L),
                TestConstants.QUEUE_URL);

        verify(streamBridge).send(eq(FIELD_CHANNEL), any(Message.class));
    }

    @Test
    void sendConfirmedPublishesWhenTheBrokerAccepts() {
        enableRabbit();
        completeConfirm(new CorrelationData.Confirm(true, null), null);

        producerService.sendConfirmed("RabbitMQProducerService-out-0", "{}", "group",
                Map.of(Constants.FIELD_TRACE_ID, 1L), TestConstants.QUEUE_URL);

        CorrelationData first = correlationFromLastSend();
        assertTrue(first.getFuture().isDone());
        producerService.sendConfirmed("RabbitMQProducerService-out-0", "{}", "group",
                Map.of(Constants.FIELD_TRACE_ID, 2L), TestConstants.QUEUE_URL);
        CorrelationData second = correlationFromLastSend();
        assertNotEquals(first.getId(), second.getId());
    }

    @Test
    void sendConfirmedTreatsANackAsAPublishFailure() {
        enableRabbit();
        completeConfirm(new CorrelationData.Confirm(false, "broker rejected"), null);

        Map<String, Object> attributes = Map.of();

        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> sendConfirmed(attributes));

        assertTrue(error.getMessage().contains(Constants.NEGATIVE_PUBLISHER_CONFIRM));
        assertTrue(error.getMessage().contains("broker rejected"));
    }

    @Test
    void sendConfirmedTreatsAReturnedMessageAsAPublishFailure() {
        enableRabbit();
        org.springframework.amqp.core.Message returned = org.springframework.amqp.core.MessageBuilder
                .withBody("{}".getBytes())
                .andProperties(new MessageProperties())
                .build();
        completeConfirm(new CorrelationData.Confirm(true, null),
                new ReturnedMessage(returned, 312, "NO_ROUTE", "exchange", "key"));

        Map<String, Object> attributes = Map.of();

        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> sendConfirmed(attributes));

        assertEquals(Constants.MESSAGE_RETURNED_BY_BROKER, error.getMessage());
    }

    @Test
    void sendConfirmedTimesOutWhenNoConfirmArrives() {
        enableRabbit();
        when(streamBridge.send(anyString(), any(Message.class))).thenReturn(true);

        Map<String, Object> attributes = Map.of();

        assertThrows(MessageTimeoutException.class, () -> sendConfirmed(attributes));
    }

    @Test
    void sendConfirmedThrowsWhenSendReturnsFalse() {
        enableRabbit();
        when(streamBridge.send(anyString(), any(Message.class))).thenReturn(false);
        Map<String, Object> headers = Map.of(Constants.FIELD_TRACE_ID, 1L);

        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> sendConfirmed(headers));
        org.junit.jupiter.api.Assertions.assertEquals(Constants.PUBLISH_NOT_CONFIRMED, error.getMessage());
    }

    @Test
    void sendConfirmedThrowsOnUnknownHost() {
        enableRabbit();
        doThrow(new RuntimeException(new UnknownHostException("rabbitmq")))
                .when(streamBridge).send(anyString(), any(Message.class));
        Map<String, Object> headers = Map.of();

        assertThrows(RuntimeException.class, () -> sendConfirmed(headers));
    }

    @Test
    void sendConfirmedThrowsOnConnectionRefused() {
        enableRabbit();
        doThrow(new RuntimeException(new ConnectException("Connection refused")))
                .when(streamBridge).send(anyString(), any(Message.class));
        Map<String, Object> headers = Map.of();

        assertThrows(RuntimeException.class, () -> sendConfirmed(headers));
    }

    @Test
    void sendConfirmedThrowsOnPublisherNack() {
        enableRabbit();
        doThrow(new RuntimeException("Negative publisher confirm received"))
                .when(streamBridge).send(anyString(), any(Message.class));
        Map<String, Object> headers = Map.of();

        assertThrows(RuntimeException.class, () -> sendConfirmed(headers));
    }

    @Test
    void sendConfirmedThrowsWhenTheBrokerReturnsTheMessage() {
        enableRabbit();
        doThrow(new RuntimeException("Message was returned by the broker"))
                .when(streamBridge).send(anyString(), any(Message.class));
        Map<String, Object> headers = Map.of();

        assertThrows(RuntimeException.class, () -> sendConfirmed(headers));
    }

    @Test
    void sendConfirmedThrowsOnConfirmTimeout() {
        enableRabbit();
        doThrow(new org.springframework.integration.MessageTimeoutException("Timed out awaiting publisher confirm"))
                .when(streamBridge).send(anyString(), any(Message.class));
        Map<String, Object> headers = Map.of();

        assertThrows(MessageTimeoutException.class, () -> sendConfirmed(headers));
    }

    @Test
    void sendConfirmedDoesNotCallTheBrokerWhenNoneIsEnabled() {
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.FALSE);
        Map<String, Object> headers = Map.of();

        assertThrows(IllegalStateException.class, () -> sendConfirmed(headers));
        verify(streamBridge, never()).send(anyString(), any(Message.class));
    }

    @Test
    void batchDispatchDoesNotWaitForTheConfirm() {
        enableRabbit();
        AtomicInteger sends = new AtomicInteger();
        when(streamBridge.send(anyString(), any(Message.class))).thenAnswer(invocation -> {
            sends.incrementAndGet();
            assertFalse(correlation(invocation.getArgument(1)).getFuture().isDone());
            return true;
        });
        List<DispatchedConfirm> dispatched = new ArrayList<>();
        for (int index = 0; index < 3; index++) {
            dispatched.add(producerService.dispatchConfirmed(new ConfirmedMessage(
                    "RabbitMQProducerService-out-0", "{}", "group-" + index,
                    Map.of(Constants.FIELD_TRACE_ID, index), TestConstants.QUEUE_URL)));
        }
        assertEquals(3, sends.get());
        long deadline = producerService.confirmDeadline();
        for (DispatchedConfirm item : dispatched) {
            item.correlation().getFuture().complete(new CorrelationData.Confirm(true, null));
            producerService.awaitConfirmed(item, deadline);
        }
        assertNotEquals(dispatched.get(0).correlation().getId(), dispatched.get(1).correlation().getId());
    }

    @Test
    void aNackFailsOnlyThatMessageInTheBatch() {
        enableRabbit();
        AtomicInteger sends = new AtomicInteger();
        when(streamBridge.send(anyString(), any(Message.class))).thenAnswer(invocation -> {
            CorrelationData data = correlation(invocation.getArgument(1));
            boolean ack = sends.getAndIncrement() != 1;
            data.getFuture().complete(new CorrelationData.Confirm(ack, ack ? null : "broker rejected"));
            return true;
        });
        List<DispatchedConfirm> dispatched = new ArrayList<>();
        for (int index = 0; index < 3; index++) {
            dispatched.add(producerService.dispatchConfirmed(new ConfirmedMessage(
                    "RabbitMQProducerService-out-0", "{}", "group",
                    Map.of(Constants.FIELD_TRACE_ID, index), TestConstants.QUEUE_URL)));
        }
        long deadline = producerService.confirmDeadline();
        producerService.awaitConfirmed(dispatched.get(0), deadline);
        DispatchedConfirm rejected = dispatched.get(1);
        IllegalStateException nack = assertThrows(IllegalStateException.class,
                () -> producerService.awaitConfirmed(rejected, deadline));
        producerService.awaitConfirmed(dispatched.get(2), deadline);
        assertTrue(nack.getMessage().contains(Constants.NEGATIVE_PUBLISHER_CONFIRM));
    }

    private void sendConfirmed(Map<String, Object> headers) {
        producerService.sendConfirmed("RabbitMQProducerService-out-0", "{}", "group", headers,
                TestConstants.QUEUE_URL);
    }

    private void enableRabbit() {
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, "producerChannel", "RabbitMQProducerService-out-0");
        ReflectionTestUtils.setField(producerService, "mqTraceEnabled", false);
        ReflectionTestUtils.setField(producerService, "confirmTimeoutMs", 200L);
    }

    private void completeConfirm(CorrelationData.Confirm confirm, ReturnedMessage returned) {
        when(streamBridge.send(anyString(), any(Message.class))).thenAnswer(invocation -> {
            CorrelationData data = correlation(invocation.getArgument(1));
            if (returned != null) {
                data.setReturned(returned);
            }
            data.getFuture().complete(confirm);
            return true;
        });
    }

    private CorrelationData correlationFromLastSend() {
        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        verify(streamBridge, atLeastOnce()).send(anyString(), captor.capture());
        return correlation(captor.getValue());
    }

    private static CorrelationData correlation(Message<?> message) {
        return (CorrelationData) message.getHeaders().get(AmqpHeaders.PUBLISH_CONFIRM_CORRELATION);
    }

    // UHIS-3353 - kill switch for the UHIS-3069 lane routing.

    @Test
    void migrationRoutingIsEnabledUnlessTurnedOff() {
        assertTrue(new ProducerService(streamBridge, sqsTemplate).migrationRoutingEnabled);
    }

    /**
     * The whole point of the switch: a configured migration deviceId stops being a migration
     * deviceId, so every call site falls back to the field lane without any of them knowing.
     */
    @Test
    void isMigrationDeviceIsFalseForEveryDeviceWhenRoutingIsDisabled() {
        ReflectionTestUtils.setField(producerService, "migrationDeviceIds", MIGRATION_DEVICE);
        ReflectionTestUtils.setField(producerService, "migrationRoutingEnabled", false);
        producerService.initMigrationRouting();

        assertFalse(producerService.isMigrationDevice(MIGRATION_DEVICE));
        assertFalse(producerService.isMigrationDevice(MIGRATION_DEVICE.toUpperCase()));
        assertFalse(producerService.isMigrationDevice(FIELD_DEVICE));
    }

    /**
     * UHIS-3190 resolves a row's binding through {@code bindingFor}, which is the one path the outbox
     * and the sweeper both use. The switch has to reach it, or a disabled lane would still be
     * addressed by every row the outbox publishes.
     */
    @Test
    void bindingForFallsBackToTheFieldLaneWhenRoutingIsDisabled() {
        configureLanes();
        assertEquals(MIGRATION_CHANNEL, producerService.bindingFor(MIGRATION_DEVICE));

        ReflectionTestUtils.setField(producerService, "migrationRoutingEnabled", false);

        assertEquals(FIELD_CHANNEL, producerService.bindingFor(MIGRATION_DEVICE));
        assertEquals(FIELD_CHANNEL, producerService.bindingFor(FIELD_DEVICE));
    }

    /**
     * The configured ids survive the flag being off - the runner still sends its deviceId and that
     * value is mandatory data for a migration run, so turning routing back on has to be this one
     * flag and nothing else.
     */
    @Test
    void disablingRoutingLeavesTheConfiguredDeviceIdsIntact() {
        ReflectionTestUtils.setField(producerService, "migrationDeviceIds", MIGRATION_DEVICE);
        ReflectionTestUtils.setField(producerService, "migrationRoutingEnabled", false);
        producerService.initMigrationRouting();
        assertFalse(producerService.isMigrationDevice(MIGRATION_DEVICE));

        ReflectionTestUtils.setField(producerService, "migrationRoutingEnabled", true);

        assertEquals(MIGRATION_DEVICE,
                ReflectionTestUtils.getField(producerService, "migrationDeviceIds"));
        assertTrue(producerService.isMigrationDevice(MIGRATION_DEVICE));
    }

    /**
     * The sweeper asks for the configured ids to decide whether a migration pass is worth running
     * (UHIS-3190). That list is the configuration, not the routing decision, so it stays populated
     * with the switch off - the rows it finds are then re-published on the field lane like any other.
     */
    @Test
    void theConfiguredIdsAreStillReportedToTheSweeperWhenRoutingIsDisabled() {
        ReflectionTestUtils.setField(producerService, "migrationDeviceIds", MIGRATION_DEVICE);
        ReflectionTestUtils.setField(producerService, "migrationRoutingEnabled", false);
        producerService.initMigrationRouting();

        assertEquals(List.of(MIGRATION_DEVICE), producerService.migrationDeviceIdList());
    }

    /**
     * A pod that is not routing migration traffic has to say why. The flag being off and no ids
     * being configured produce identical queue behaviour, so only the log tells them apart.
     */
    @Test
    void startupLineNamesTheActiveRoutingMode() {
        ReflectionTestUtils.setField(producerService, "migrationProducerChannel", MIGRATION_CHANNEL);
        ReflectionTestUtils.setField(producerService, "migrationDeviceIds", MIGRATION_DEVICE);
        producerService.initMigrationRouting();
        String enabled = producerService.describeMigrationRouting();
        assertTrue(enabled.contains(MIGRATION_DEVICE), enabled);
        assertTrue(enabled.contains(MIGRATION_CHANNEL), enabled);

        ReflectionTestUtils.setField(producerService, "migrationRoutingEnabled", false);
        String disabled = producerService.describeMigrationRouting();
        assertTrue(disabled.contains("MIGRATION_ROUTING_ENABLED=false"), disabled);
        // The retained ids are part of the line, so the log also shows what re-enabling would restore.
        assertTrue(disabled.contains(MIGRATION_DEVICE), disabled);

        ReflectionTestUtils.setField(producerService, "migrationRoutingEnabled", true);
        ReflectionTestUtils.setField(producerService, "migrationDeviceIds", "");
        producerService.initMigrationRouting();
        assertTrue(producerService.describeMigrationRouting().contains("No migration device ids configured"));
    }

    /**
     * End of the switch's reach: it decides the lane, it does not stop anything being published.
     * A caller that has already resolved the lane still publishes on it.
     */
    @Test
    void disablingRoutingDoesNotStopPublishing() throws JsonProcessingException {
        configureLanes();
        ReflectionTestUtils.setField(producerService, "migrationRoutingEnabled", false);

        producerService.sendMessage(TestDataProvider.serializeData(new HashMap<>()), TestConstants.GROUP_ID,
                new HashMap<>(), TestConstants.QUEUE_URL,
                producerService.isMigrationDevice(MIGRATION_DEVICE));

        verify(streamBridge).send(eq(FIELD_CHANNEL), any(Message.class));
        verify(streamBridge, never()).send(eq(MIGRATION_CHANNEL), any(Message.class));
    }

    @Test
    void rabbitMqMessageCarriesTheCorrelationHeadersAndTheNumericTraceId() {
        ReflectionTestUtils.setField(producerService, TestConstants.ISAWSSQSENABLED, Boolean.FALSE);
        ReflectionTestUtils.setField(producerService, TestConstants.ISRABBITMQSQSENABLED, Boolean.TRUE);
        ReflectionTestUtils.setField(producerService, "producerChannel", "request-out-0");
        when(streamBridge.send(anyString(), any(Message.class))).thenReturn(true);
        Map<String, Object> attributes = new HashMap<>();
        attributes.put(Constants.FIELD_TRACE_ID, 321L);
        attributes.put(MdcFilter.HEADER_REQUEST_ID, "req-321");
        attributes.put(MdcFilter.HEADER_USER_ID, "42");
        attributes.put(MdcFilter.HEADER_TENANT_ID, "7");

        producerService.sendMessage("[]", TestConstants.GROUP_ID, attributes, TestConstants.QUEUE_URL, false);

        ArgumentCaptor<Message> sent = ArgumentCaptor.forClass(Message.class);
        verify(streamBridge).send(anyString(), sent.capture());
        Map<String, Object> headers = sent.getValue().getHeaders();
        assertEquals(321L, headers.get(Constants.FIELD_TRACE_ID), "numeric traceID header is untouched");
        assertEquals("req-321", headers.get(MdcFilter.HEADER_REQUEST_ID));
        assertEquals("42", headers.get(MdcFilter.HEADER_USER_ID));
        assertEquals("7", headers.get(MdcFilter.HEADER_TENANT_ID));
    }
}
