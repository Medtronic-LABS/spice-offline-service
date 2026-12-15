package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import org.junit.jupiter.api.AfterEach;
import org.slf4j.MDC;
import com.mdtlabs.coreplatform.commonservice.common.logger.MdcFilter;

class OfflineSyncQueueMessageFactoryTest {

    private final OfflineSyncQueueMessageFactory factory = new OfflineSyncQueueMessageFactory(new ObjectMapper());

    @Test
    void buildsTheExistingConsumerEnvelope() throws Exception {
        OfflineSync row = new OfflineSync();
        row.setId(42L);
        row.setTxnId(null);
        row.setRequestData(Map.of("referenceId", "hh-1"));

        String body = factory.toMessageBody(row, "group-1");
        Map<String, Object> headers = factory.headersOf(body);

        assertTrue(body.startsWith("["));
        assertEquals(42, ((Number) headers.get(Constants.FIELD_TRACE_ID)).intValue());
        assertEquals("group-1", headers.get(Constants.FIELD_MESSAGE_GROUP_ID));
    }

    @Test
    void directPublishHeadersMatchTheHeadersEmbeddedInTheBody() throws Exception {
        OfflineSync row = new OfflineSync();
        row.setId(43L);
        row.setRequestData(Map.of("referenceId", "hh-2"));

        Map<String, Object> direct = factory.headersFor(row, "group-2");
        Map<String, Object> embedded = factory.headersOf(factory.toMessageBody(row, "group-2"));

        assertEquals(43L, direct.get(Constants.FIELD_TRACE_ID));
        assertEquals("group-2", direct.get(Constants.FIELD_MESSAGE_GROUP_ID));
        assertEquals(2, direct.size());
        assertEquals(embedded.keySet(), direct.keySet());
        assertEquals(((Number) embedded.get(Constants.FIELD_TRACE_ID)).longValue(), direct.get(Constants.FIELD_TRACE_ID));
    }

    @Test
    void rejectsABodyThatIsNotAConsumerMessage() {
        assertThrows(IllegalArgumentException.class, () -> factory.headersOf("[]"));
    }

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    @Test
    void headersForCarriesTheRequestContextAndKeepsTheNumericTraceId() {
        MDC.put(MdcFilter.TRACE_ID, "req-77");
        MDC.put(MdcFilter.USER_ID, "42");
        MDC.put(MdcFilter.TENANT_ID, "7");
        OfflineSync row = new OfflineSync();
        row.setId(77L);

        Map<String, Object> headers = factory.headersFor(row, "group-3");

        assertEquals(77L, headers.get(Constants.FIELD_TRACE_ID), "offline_sync id stays the numeric traceID header");
        assertEquals("group-3", headers.get(Constants.FIELD_MESSAGE_GROUP_ID));
        assertEquals("req-77", headers.get(MdcFilter.HEADER_REQUEST_ID));
        assertEquals("42", headers.get(MdcFilter.HEADER_USER_ID));
        assertEquals("7", headers.get(MdcFilter.HEADER_TENANT_ID));
    }

    @Test
    void headersForOffARequestThreadCarriesNoCorrelationHeaders() {
        OfflineSync row = new OfflineSync();
        row.setId(78L);

        Map<String, Object> headers = factory.headersFor(row, "group-4");

        assertEquals(2, headers.size(), "a sweeper has no request, so it adds no ids: " + headers);
        assertNull(headers.get(MdcFilter.HEADER_REQUEST_ID));
    }

    @Test
    void outboxBodyBuiltOnTheRequestThreadKeepsTheRequestContextForTheLaterPublish() throws Exception {
        MDC.put(MdcFilter.TRACE_ID, "req-88");
        MDC.put(MdcFilter.USER_ID, "42");
        MDC.put(MdcFilter.TENANT_ID, "7");
        OfflineSync row = new OfflineSync();
        row.setId(88L);
        row.setRequestData(Map.of("referenceId", "hh-8"));
        String body = factory.toMessageBody(row, "group-5");

        // The outbox publisher runs later on another thread with no request: the stored body is all it has.
        MDC.clear();
        Map<String, Object> publishedHeaders = factory.headersOf(body);

        assertEquals("req-88", publishedHeaders.get(MdcFilter.HEADER_REQUEST_ID));
        assertEquals("42", publishedHeaders.get(MdcFilter.HEADER_USER_ID));
        assertEquals("7", publishedHeaders.get(MdcFilter.HEADER_TENANT_ID));
        assertEquals(88L, ((Number) publishedHeaders.get(Constants.FIELD_TRACE_ID)).longValue());
    }

    @Test
    void directPublishAndOutboxHeadersStayIdenticalWhenAContextIsPresent() throws Exception {
        MDC.put(MdcFilter.TRACE_ID, "req-99");
        OfflineSync row = new OfflineSync();
        row.setId(99L);
        row.setRequestData(Map.of("referenceId", "hh-9"));

        Map<String, Object> direct = factory.headersFor(row, "group-6");
        Map<String, Object> embedded = factory.headersOf(factory.toMessageBody(row, "group-6"));

        assertEquals(embedded.keySet(), direct.keySet());
        assertEquals(direct.get(MdcFilter.HEADER_REQUEST_ID), embedded.get(MdcFilter.HEADER_REQUEST_ID));
    }
}
