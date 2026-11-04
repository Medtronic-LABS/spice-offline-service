package com.mdtlabs.coreplatform.offlineservice.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.TestDataProvider;
import io.awspring.cloud.sqs.operations.SendResult;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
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
}
