package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.TestDataProvider;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ConsumerData;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * <p>
 * This class has the test methods for OfflineSyncMessageHandler class - the processing both the
 * field and the migration consumer delegate to (UHIS-3069).
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class OfflineSyncMessageHandlerTest {

    @InjectMocks
    OfflineSyncMessageHandler offlineSyncMessageHandler;

    @Mock
    private OfflineSyncService offlineSyncService;

    @Mock
    private ObjectMapper objectMapper;

    private Message<String> buildMessage() throws Exception {
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        ConsumerData consumerData = new ConsumerData();
        consumerData.setPayload(serializedData);
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, TestConstants.ONE);
        consumerData.setHeaders(headers);
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenReturn(List.of(consumerData));
        return MessageBuilder.withPayload(serializedData).build();
    }

    @Test
    void handleProcessesMessageWhenTraceDisabled() throws Exception {
        ReflectionTestUtils.setField(offlineSyncMessageHandler, "mqTraceEnabled", false);
        Message<String> message = buildMessage();

        offlineSyncMessageHandler.handle(message, Constants.LANE_FIELD);

        verify(offlineSyncService, atLeastOnce()).processRequestQueue(anyString(), any());
    }

    @Test
    void handleProcessesMessageWhenTraceEnabled() throws Exception {
        ReflectionTestUtils.setField(offlineSyncMessageHandler, "mqTraceEnabled", true);
        ReflectionTestUtils.setField(offlineSyncMessageHandler, "instanceId", TestConstants.CLIENT);
        Message<String> message = buildMessage();

        offlineSyncMessageHandler.handle(message, Constants.LANE_MIGRATION);

        verify(offlineSyncService, atLeastOnce()).processRequestQueue(anyString(), any());
    }

    @Test
    void handleLogsErrorWhenProcessingThrows() throws Exception {
        ReflectionTestUtils.setField(offlineSyncMessageHandler, "mqTraceEnabled", true);
        Message<String> message = buildMessage();
        doThrow(new RuntimeException(TestConstants.EXCEPTION))
                .when(offlineSyncService).processRequestQueue(anyString(), any());

        offlineSyncMessageHandler.handle(message, Constants.LANE_FIELD);

        verify(offlineSyncService, atLeastOnce()).processRequestQueue(anyString(), any());
    }

    @Test
    void handleLogsErrorWhenPayloadDeserializationThrows() throws Exception {
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenThrow(new RuntimeException(TestConstants.EXCEPTION));
        Message<String> message = MessageBuilder.withPayload("bad-payload").build();

        offlineSyncMessageHandler.handle(message, Constants.LANE_FIELD);

        verify(offlineSyncService, never()).processRequestQueue(anyString(), any());
    }
}
