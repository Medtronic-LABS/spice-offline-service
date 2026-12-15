package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.MdcMessageHeaders;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ConsumerData;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Objects;

/**
 * <p>
 * Processing shared by the field and migration queue consumers (UHIS-3069). Both lanes run exactly
 * the same work; only the queue they read from and the number of threads on it differ.
 * </p>
 * <p>
 * The two consumers delegate here rather than one extending the other. UHIS-3239 adds an in-flight
 * counter to the field consumer so its gate can tell how busy field traffic is; a migration
 * consumer that inherited that counter would report itself as field load and throttle itself for
 * being busy. Keeping the shared work in a collaborator means per-lane behaviour attaches to one
 * bean only.
 * </p>
 */
@Component
public class OfflineSyncMessageHandler {

    private final OfflineSyncService offlineSyncService;

    private final ObjectMapper objectMapper;

    @Value("${app.mq-trace-enabled:false}")
    boolean mqTraceEnabled;

    @Value("${HOSTNAME:local}")
    String instanceId;

    public OfflineSyncMessageHandler(OfflineSyncService offlineSyncService, ObjectMapper objectMapper) {
        this.offlineSyncService = offlineSyncService;
        this.objectMapper = objectMapper;
    }

    /**
     * Deserializes a queue message and hands each record to the sync service.
     *
     * @param messages the content from queue
     * @param lane     which queue it arrived on, for trace logs only
     */
    public void handle(Message<String> messages, String lane) {
        try {
            Logger.logDebug("Listening Data from Rabbit MQ");
            List<ConsumerData> consumerArr =
                    objectMapper.readValue(messages.getPayload(), new TypeReference<List<ConsumerData>>() {});

            if (mqTraceEnabled) {
                List<Object> receivedTraceIds = consumerArr.stream()
                        .map(cd -> Objects.isNull(cd.getHeaders()) ? null
                                : cd.getHeaders().get(Constants.FIELD_TRACE_ID))
                        .toList();
                Logger.logInfo(StringUtil.concatString("[MQ-TRACE] CONSUMER received instance=", instanceId,
                        " lane=", lane, " records=", String.valueOf(consumerArr.size()),
                        " syncIds=", String.valueOf(receivedTraceIds)));
            }

            for (ConsumerData message : consumerArr) {
                try (var _ = MdcMessageHeaders.restoreFrom(message.getHeaders())) {
                    if (!processRecord(message, lane)) {
                        return; // as before, the rest of the batch is not processed after a failure
                    }
                }
            }
        } catch (Exception e) {
            // Not tied to one record (for example the batch could not be deserialized), so no record context.
            logConsumerError(lane, e);
        }
    }

    /**
     * Processes one record. Called inside that record's MDC scope, so a failure is logged here with the record's
     * traceId / userId / tenantId.
     *
     * @return true when the record was processed, false when it failed (the failure has already been logged)
     */
    private boolean processRecord(ConsumerData message, String lane) {
        try {
            offlineSyncService.processRequestQueue(message.getPayload(), new MessageHeaders(message.getHeaders()));
            return true;
        } catch (Exception e) {
            logConsumerError(lane, e);
            return false;
        }
    }

    private void logConsumerError(String lane, Exception e) {
        Logger.logError(StringUtil.concatString(
                "[MQ-TRACE] CONSUMER error processing message from request queue(Rabbit MQ) lane=", lane,
                ": ", e.getMessage()));
    }
}
