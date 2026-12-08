package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;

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
}
