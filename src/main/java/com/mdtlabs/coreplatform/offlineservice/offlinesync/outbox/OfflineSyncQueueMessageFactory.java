package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.MdcMessageHeaders;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ConsumerData;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;

/**
 * Builds the same consumer payload {@code OfflineSyncServiceImpl#constructMessageEntries} has always sent:
 * a one-element JSON list of {@link ConsumerData}.
 */
@Component
@ConditionalOnRabbitMqReliability
public class OfflineSyncQueueMessageFactory {

    private static final TypeReference<List<ConsumerData>> CONSUMER_LIST = new TypeReference<>() {
    };

    private final ObjectMapper objectMapper;

    public OfflineSyncQueueMessageFactory(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public String toMessageBody(OfflineSync offlineSync, String groupId) throws JsonProcessingException {
        ConsumerData consumerData = new ConsumerData();
        consumerData.setPayload(objectMapper.writeValueAsString(offlineSync.getRequestData()));
        consumerData.setHeaders(headersFor(offlineSync, groupId));
        return objectMapper.writeValueAsString(List.of(consumerData));
    }

    /**
     * The broker headers of a message for this row: the trace id (the row id) and the message group.
     * The same values {@link #toMessageBody} embeds in the body, so a direct publish and an outbox
     * publish of one row carry identical headers.
     */
    public Map<String, Object> headersFor(OfflineSync offlineSync, String groupId) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, offlineSync.getId());
        headers.put(Constants.FIELD_MESSAGE_GROUP_ID, groupId);
        MdcMessageHeaders.copyTo(headers);
        return headers;
    }

    public Map<String, Object> headersOf(String messageBody) throws JsonProcessingException {
        List<ConsumerData> messages = objectMapper.readValue(messageBody, CONSUMER_LIST);
        if (messages == null || messages.isEmpty() || messages.get(0).getHeaders() == null) {
            throw new IllegalArgumentException(Constants.MALFORMED_OFFLINE_SYNC_MESSAGE);
        }
        return new HashMap<>(messages.get(0).getHeaders());
    }
}
