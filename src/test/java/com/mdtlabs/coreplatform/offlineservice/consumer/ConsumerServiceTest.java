package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;

import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.TestDataProvider;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.messaging.MessageHeaders;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import com.mdtlabs.coreplatform.commonservice.common.logger.MdcFilter;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import java.util.Map;

import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * <p>
 * This class has the test methods for Consumer Service class.
 * </p>
 *
 * @author Praveen created on Mar 29, 2024
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class ConsumerServiceTest {

    @InjectMocks
    AWSConsumerService consumerService;

    @Mock
    private OfflineSyncService offlineSyncService;

    @Test
    void loadMessagesFromRequestQueue() throws JsonProcessingException {
        //given
        MessageHeaders messageHeaders = TestDataProvider.getMessageHeader(TestConstants.ONE);
        String serializedData = TestDataProvider.serializeData(new HashMap<>());

        //then
        consumerService.loadMessagesFromRequestQueue(serializedData, messageHeaders);
        verify(offlineSyncService, atLeastOnce()).processRequestQueue(serializedData, messageHeaders);
        doThrow(new RuntimeException(TestConstants.EXCEPTION)).when(offlineSyncService).processRequestQueue(serializedData, messageHeaders);
        consumerService.loadMessagesFromRequestQueue(serializedData, messageHeaders);
        verify(offlineSyncService, times(2)).processRequestQueue(serializedData, messageHeaders);
    }

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    @Test
    void sqsListenerRestoresTheProducersContextWhileProcessingAndCleansUp() {
        Map<String, Object> headerMap = new HashMap<>();
        headerMap.put(Constants.FIELD_TRACE_ID, 700L);
        headerMap.put(MdcFilter.HEADER_REQUEST_ID, "req-700");
        headerMap.put(MdcFilter.HEADER_USER_ID, "42");
        headerMap.put(MdcFilter.HEADER_TENANT_ID, "7");
        MessageHeaders headers = new MessageHeaders(headerMap);
        Map<String, String> seen = new HashMap<>();
        org.mockito.Mockito.doAnswer(invocation -> {
            seen.put("traceId", MDC.get(MdcFilter.TRACE_ID));
            seen.put("userId", MDC.get(MdcFilter.USER_ID));
            seen.put("tenantId", MDC.get(MdcFilter.TENANT_ID));
            seen.put("rowId", String.valueOf(((MessageHeaders) invocation.getArgument(1)).get(Constants.FIELD_TRACE_ID)));
            return null;
        }).when(offlineSyncService).processRequestQueue("{}", headers);

        consumerService.loadMessagesFromRequestQueue("{}", headers);

        assertEquals(Map.of("traceId", "req-700", "userId", "42", "tenantId", "7", "rowId", "700"), seen);
        assertNull(MDC.get(MdcFilter.TRACE_ID));
        assertNull(MDC.get(MdcFilter.USER_ID));
        assertNull(MDC.get(MdcFilter.TENANT_ID));
    }

    @Test
    void sqsListenerWithoutCorrelationHeadersGeneratesATraceIdAndCleansUp() {
        MessageHeaders headers = TestDataProvider.getMessageHeader(TestConstants.ONE);
        Map<String, String> seen = new HashMap<>();
        org.mockito.Mockito.doAnswer(invocation -> {
            seen.put("traceId", MDC.get(MdcFilter.TRACE_ID));
            seen.put("userId", String.valueOf(MDC.get(MdcFilter.USER_ID)));
            return null;
        }).when(offlineSyncService).processRequestQueue("{}", headers);

        consumerService.loadMessagesFromRequestQueue("{}", headers);

        assertDoesNotThrow(() -> java.util.UUID.fromString(seen.get("traceId")));
        assertEquals("null", seen.get("userId"));
        assertNull(MDC.get(MdcFilter.TRACE_ID));
    }

    @Test
    void sqsListenerClearsTheContextAndRestoresThePreviousOneWhenProcessingThrows() {
        MDC.put(MdcFilter.TRACE_ID, "listener-thread");
        MessageHeaders headers = new MessageHeaders(Map.of(MdcFilter.HEADER_REQUEST_ID, "req-fail",
                MdcFilter.HEADER_USER_ID, "42"));
        doThrow(new RuntimeException(TestConstants.EXCEPTION)).when(offlineSyncService).processRequestQueue("{}", headers);

        consumerService.loadMessagesFromRequestQueue("{}", headers);

        assertEquals("listener-thread", MDC.get(MdcFilter.TRACE_ID));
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

    @Test
    void sqsListenerLogsAFailedMessageWithThatMessagesContext() {
        MessageHeaders headers = new MessageHeaders(Map.of(MdcFilter.HEADER_REQUEST_ID, "req-fail",
                MdcFilter.HEADER_USER_ID, "42", MdcFilter.HEADER_TENANT_ID, "7"));
        doThrow(new RuntimeException(TestConstants.EXCEPTION)).when(offlineSyncService).processRequestQueue("{}", headers);
        ch.qos.logback.classic.Logger logger =
                (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(AWSConsumerService.class);
        ErrorMdcCapture capture = new ErrorMdcCapture();
        capture.setContext(logger.getLoggerContext());
        capture.start();
        logger.addAppender(capture);
        try {
            consumerService.loadMessagesFromRequestQueue("{}", headers);
        } finally {
            logger.detachAppender(capture);
            capture.stop();
        }

        assertEquals(1, capture.mdcAtError.size());
        assertEquals(Map.of(MdcFilter.TRACE_ID, "req-fail", MdcFilter.USER_ID, "42", MdcFilter.TENANT_ID, "7"),
                capture.mdcAtError.get(0));
        assertNull(MDC.get(MdcFilter.TRACE_ID));
    }
}
