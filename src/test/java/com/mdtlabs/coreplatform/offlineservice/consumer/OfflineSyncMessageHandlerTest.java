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
import org.junit.jupiter.api.AfterEach;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.messaging.MessageHeaders;
import java.util.ArrayList;
import com.mdtlabs.coreplatform.commonservice.common.logger.MdcFilter;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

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

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    /** What the consumer saw in the MDC (and in the numeric traceID header) at the moment it processed a record. */
    private record Seen(String traceId, String userId, String tenantId, Object rowId) { }

    private ConsumerData consumerRecord(Map<String, Object> headers) {
        ConsumerData consumerData = new ConsumerData();
        consumerData.setPayload("{}");
        consumerData.setHeaders(headers);
        return consumerData;
    }

    private List<Seen> handleAndRecordWhatEachRecordSaw(List<ConsumerData> records) throws Exception {
        when(objectMapper.readValue(anyString(), any(TypeReference.class))).thenReturn(records);
        List<Seen> seen = new ArrayList<>();
        org.mockito.Mockito.doAnswer(invocation -> {
            MessageHeaders headers = invocation.getArgument(1);
            seen.add(new Seen(MDC.get(MdcFilter.TRACE_ID), MDC.get(MdcFilter.USER_ID),
                    MDC.get(MdcFilter.TENANT_ID), headers.get(Constants.FIELD_TRACE_ID)));
            return null;
        }).when(offlineSyncService).processRequestQueue(anyString(), any());
        offlineSyncMessageHandler.handle(MessageBuilder.withPayload("[]").build(), Constants.LANE_FIELD);
        return seen;
    }

    @Test
    void consumerRestoresTheProducersContextWhileProcessingAndLeavesNothingBehind() throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, 555L);
        headers.put(MdcFilter.HEADER_REQUEST_ID, "req-555");
        headers.put(MdcFilter.HEADER_USER_ID, "42");
        headers.put(MdcFilter.HEADER_TENANT_ID, "7");

        List<Seen> seen = handleAndRecordWhatEachRecordSaw(List.of(consumerRecord(headers)));

        assertEquals(List.of(new Seen("req-555", "42", "7", 555L)), seen,
                "producer ids restored; the numeric traceID header reaches processRequestQueue unchanged");
        assertNull(MDC.get(MdcFilter.TRACE_ID));
        assertNull(MDC.get(MdcFilter.USER_ID));
        assertNull(MDC.get(MdcFilter.TENANT_ID));
    }

    @Test
    void consumerPutsBackTheContextTheThreadHadBeforeTheMessage() throws Exception {
        MDC.put(MdcFilter.TRACE_ID, "listener-thread");
        Map<String, Object> headers = new HashMap<>();
        headers.put(MdcFilter.HEADER_REQUEST_ID, "req-1");

        handleAndRecordWhatEachRecordSaw(List.of(consumerRecord(headers)));

        assertEquals("listener-thread", MDC.get(MdcFilter.TRACE_ID));
    }

    @Test
    void recordsInOneMessageDoNotSeeEachOthersContext() throws Exception {
        Map<String, Object> first = new HashMap<>();
        first.put(Constants.FIELD_TRACE_ID, 1L);
        first.put(MdcFilter.HEADER_REQUEST_ID, "req-first");
        first.put(MdcFilter.HEADER_USER_ID, "42");
        first.put(MdcFilter.HEADER_TENANT_ID, "7");
        Map<String, Object> second = new HashMap<>();
        second.put(Constants.FIELD_TRACE_ID, 2L);
        second.put(MdcFilter.HEADER_REQUEST_ID, "req-second");

        List<Seen> seen = handleAndRecordWhatEachRecordSaw(List.of(consumerRecord(first), consumerRecord(second)));

        assertEquals(new Seen("req-first", "42", "7", 1L), seen.get(0));
        assertEquals(new Seen("req-second", null, null, 2L), seen.get(1),
                "the second record must not inherit the first record's user or tenant");
    }

    @Test
    void messageWithoutCorrelationHeadersStillGetsAGeneratedTraceId() throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, 9L);

        List<Seen> seen = handleAndRecordWhatEachRecordSaw(List.of(consumerRecord(headers)));

        assertEquals(1, seen.size());
        assertDoesNotThrow(() -> java.util.UUID.fromString(seen.get(0).traceId()));
        assertNull(seen.get(0).userId());
        assertNull(seen.get(0).tenantId());
        assertEquals(9L, seen.get(0).rowId());
        assertNull(MDC.get(MdcFilter.TRACE_ID));
    }

    @Test
    void recordWithNoHeadersAtAllIsStillProcessedWithAGeneratedTraceId() throws Exception {
        List<Seen> seen = handleAndRecordWhatEachRecordSaw(List.of(consumerRecord(null)));

        assertEquals(1, seen.size());
        assertDoesNotThrow(() -> java.util.UUID.fromString(seen.get(0).traceId()));
    }

    @Test
    void contextIsClearedEvenWhenProcessingAFailingRecordThrows() throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put(MdcFilter.HEADER_REQUEST_ID, "req-boom");
        headers.put(MdcFilter.HEADER_USER_ID, "42");
        when(objectMapper.readValue(anyString(), any(TypeReference.class))).thenReturn(List.of(consumerRecord(headers)));
        doThrow(new RuntimeException(TestConstants.EXCEPTION)).when(offlineSyncService).processRequestQueue(anyString(), any());

        offlineSyncMessageHandler.handle(MessageBuilder.withPayload("[]").build(), Constants.LANE_FIELD);

        assertNull(MDC.get(MdcFilter.TRACE_ID));
        assertNull(MDC.get(MdcFilter.USER_ID));
    }

    /** Keeps the MDC as it was when each ERROR event was logged (a logging event reads it lazily otherwise). */
    private static final class ErrorMdcCapture extends AppenderBase<ILoggingEvent> {

        private final List<Map<String, String>> mdcAtError = new ArrayList<>();

        @Override
        protected void append(ILoggingEvent event) {
            if (event.getLevel() == Level.ERROR) {
                mdcAtError.add(new HashMap<>(event.getMDCPropertyMap()));
            }
        }
    }

    private ErrorMdcCapture captureErrorsOfTheHandler() {
        ch.qos.logback.classic.Logger logger =
                (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(OfflineSyncMessageHandler.class);
        ErrorMdcCapture capture = new ErrorMdcCapture();
        capture.setContext(logger.getLoggerContext());
        capture.start();
        logger.addAppender(capture);
        return capture;
    }

    private void stopCapturing(ErrorMdcCapture capture) {
        ((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(OfflineSyncMessageHandler.class))
                .detachAppender(capture);
        capture.stop();
    }

    @Test
    void aFailingRecordIsLoggedWithThatRecordsContext() throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put(MdcFilter.HEADER_REQUEST_ID, "req-fail");
        headers.put(MdcFilter.HEADER_USER_ID, "42");
        headers.put(MdcFilter.HEADER_TENANT_ID, "7");
        when(objectMapper.readValue(anyString(), any(TypeReference.class))).thenReturn(List.of(consumerRecord(headers)));
        doThrow(new RuntimeException(TestConstants.EXCEPTION)).when(offlineSyncService).processRequestQueue(anyString(), any());
        ErrorMdcCapture capture = captureErrorsOfTheHandler();
        try {
            offlineSyncMessageHandler.handle(MessageBuilder.withPayload("[]").build(), Constants.LANE_FIELD);
        } finally {
            stopCapturing(capture);
        }

        assertEquals(1, capture.mdcAtError.size());
        assertEquals(Map.of(MdcFilter.TRACE_ID, "req-fail", MdcFilter.USER_ID, "42", MdcFilter.TENANT_ID, "7"),
                capture.mdcAtError.get(0));
        assertNull(MDC.get(MdcFilter.TRACE_ID));
    }

    @Test
    void aFailingRecordStillStopsTheRestOfTheBatchAsBefore() throws Exception {
        Map<String, Object> first = new HashMap<>();
        first.put(MdcFilter.HEADER_REQUEST_ID, "req-first");
        Map<String, Object> second = new HashMap<>();
        second.put(MdcFilter.HEADER_REQUEST_ID, "req-second");
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenReturn(List.of(consumerRecord(first), consumerRecord(second)));
        doThrow(new RuntimeException(TestConstants.EXCEPTION)).when(offlineSyncService).processRequestQueue(anyString(), any());

        offlineSyncMessageHandler.handle(MessageBuilder.withPayload("[]").build(), Constants.LANE_FIELD);

        verify(offlineSyncService, org.mockito.Mockito.times(1)).processRequestQueue(anyString(), any());
    }

    @Test
    void aBatchThatCannotBeDeserializedIsLoggedWithoutAnyRecordContext() throws Exception {
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenThrow(new RuntimeException(TestConstants.EXCEPTION));
        ErrorMdcCapture capture = captureErrorsOfTheHandler();
        try {
            offlineSyncMessageHandler.handle(MessageBuilder.withPayload("bad-payload").build(), Constants.LANE_FIELD);
        } finally {
            stopCapturing(capture);
        }

        assertEquals(1, capture.mdcAtError.size());
        assertEquals(Map.of(), capture.mdcAtError.get(0));
    }
}
