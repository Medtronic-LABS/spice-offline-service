package com.mdtlabs.coreplatform.offlineservice.producer;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

@Service
public class ProducerService {

    @Value("${app.is-aws-sqs-enabled}")
    public Boolean isAwsSqsEnabled;

    @Value("${app.is-rabbitmq-sqs-enabled}")
    public Boolean isRabbitMqSqsEnabled;

    @Value("${app.mq-producer-channnel}")
    public String producerChannel;

    /**
     * Channel for data-migration traffic (UHIS-3069). Defaults to the field channel, so an
     * environment that has not configured the migration queue keeps the previous single-lane
     * behaviour. The "channnel" spelling matches the existing property above deliberately, to keep
     * the pair greppable.
     */
    @Value("${app.mq-migration-producer-channnel:${app.mq-producer-channnel}}")
    public String migrationProducerChannel;

    /**
     * Device ids the data-migration runner sends on every sync request (UHIS-3069).
     *
     * <p>The runner authenticates as each individual Shasthya Kormi rather than as a dedicated
     * account, so the authenticated user is indistinguishable from a real field worker and cannot
     * be used to route. The top-level {@code deviceId} on the request body is the only marker that
     * separates a migration batch from a device upload, and every migration script in a run sends
     * the same one.
     *
     * <p>Comma-separated, so a run with a new id - or a second script with its own - is a config
     * change rather than a release. An id that is not listed is treated as field traffic, which is
     * the pre-UHIS-3069 behaviour.
     */
    @Value("${app.migration-device-ids:}")
    public String migrationDeviceIds;

    /**
     * {@link #migrationDeviceIds} parsed once at startup by {@link #initMigrationRouting()}. Every
     * published record consults it, so it is not re-parsed per call.
     */
    private Set<String> migrationDeviceIdSet = Set.of();

    @Value("${app.mq-trace-enabled:false}")
    public boolean mqTraceEnabled;

    @Value("${HOSTNAME:local}")
    public String instanceId;

    private final StreamBridge streamBridge;

    private final SqsTemplate sqsTemplate;

    @Autowired
    public ProducerService(StreamBridge streamBridge, @Autowired(required = false) SqsTemplate sqsTemplate) {
        this.streamBridge = streamBridge;
        this.sqsTemplate = sqsTemplate;
    }

    /**
     * Parses the configured migration device ids and logs them once at startup. The ids are expected
     * to change between migration runs, and a stale list silently sends migration traffic down the
     * field lane - exactly the condition UHIS-3069 exists to remove - so the effective value needs
     * to be visible in the logs rather than only in a ConfigMap.
     *
     * <p>A test that sets {@code migrationDeviceIds} by reflection has to call this afterwards, the
     * same way the container does.
     */
    @PostConstruct
    void initMigrationRouting() {
        migrationDeviceIdSet = parseMigrationDeviceIds();
        Logger.logInfo(migrationDeviceIdSet.isEmpty()
                ? "[UHIS-3069] No migration device ids configured; all sync traffic uses the field queue."
                : String.format("[UHIS-3069] Migration device ids=%s channel=%s",
                        migrationDeviceIdSet, migrationProducerChannel));
    }

    /**
     * True when the request's deviceId identifies the data-migration runner.
     *
     * @param deviceId - the top-level deviceId from the sync request, may be null
     * @return true when this deviceId is configured as a migration device
     */
    public boolean isMigrationDevice(String deviceId) {
        if (Objects.isNull(deviceId) || deviceId.isBlank()) {
            return false;
        }
        return migrationDeviceIdSet.contains(deviceId.trim().toLowerCase(Locale.ROOT));
    }

    private Set<String> parseMigrationDeviceIds() {
        if (Objects.isNull(migrationDeviceIds) || migrationDeviceIds.isBlank()) {
            return Set.of();
        }
        return Arrays.stream(migrationDeviceIds.split(Constants.COMMA))
                .map(String::trim)
                .filter(id -> !id.isEmpty())
                .map(id -> id.toLowerCase(Locale.ROOT))
                .collect(Collectors.toSet());
    }

    /**
     * Picks the destination channel. Field uploads and migration batches are published to separate
     * channels so their consumers can be scaled independently.
     *
     * <p>The lane is passed in by the caller rather than read back off the message. Every caller
     * already holds the {@code offline_sync} row - including the retry path, where
     * {@code processRequestQueue} has loaded it to count the attempt - so {@code deviceId} is
     * always at hand and there is nothing to carry on the wire.
     *
     * @param migration - true when this is data-migration traffic
     * @return the migration channel for migration traffic, otherwise the field channel
     */
    private String channelFor(boolean migration) {
        return migration ? migrationProducerChannel : producerChannel;
    }

    /**
     * @param migration - true to publish on the data-migration lane instead of the field lane
     *                    (UHIS-3069). Affects RabbitMQ only; the SQS path always uses
     *                    {@code requestQueueURL} as given.
     */
    public void sendMessage(String messageBody, String messageGroupId,
                            Map<String, Object> messageAttributes, String requestQueueURL,
                            boolean migration) {

        if (Boolean.TRUE.equals(isAwsSqsEnabled)) {
            sqsTemplate.send(sqsSendOptions -> sqsSendOptions.queue(requestQueueURL).payload(messageBody)
                    .messageGroupId(messageGroupId)
                    .headers(messageAttributes));
        }
        if (Boolean.TRUE.equals(isRabbitMqSqsEnabled)) {
            messageAttributes.put(Constants.FIELD_MESSAGE_GROUP_ID, messageGroupId);
            MessageHeaders messageHeaders = new MessageHeaders(messageAttributes);
            Message<String> message = MessageBuilder
                    .withPayload(messageBody)
                    .copyHeaders(messageHeaders)
                    .build();

            Object traceId = messageAttributes.get(Constants.FIELD_TRACE_ID);
            String channel = channelFor(migration);
            try {
                boolean sent = streamBridge.send(channel, message);
                if (mqTraceEnabled) {
                    Logger.logInfo(String.format(
                            "[MQ-TRACE] PRODUCER publish (single) channel=%s traceId=%s groupId=%s sent=%s payloadBytes=%d",
                            channel, String.valueOf(traceId), messageGroupId, sent,
                            messageBody == null ? 0 : messageBody.length()));
                }
            } catch (Exception e) {
                if (mqTraceEnabled) {
                    Logger.logError(String.format(
                            "[MQ-TRACE] PRODUCER publish FAILED (single) channel=%s traceId=%s groupId=%s error=%s",
                            channel, String.valueOf(traceId), messageGroupId, e.getMessage()), e);
                }
                throw e;
            }
        }
    }

    /**
     * @param migration - true to publish the whole batch on the data-migration lane (UHIS-3069).
     *                    One sync request carries one deviceId, so a batch is never mixed.
     */
    public void sendBulkMessage(List<Message<String>> messageEntries, String requestQueueURL, boolean migration) {
        if (Boolean.TRUE.equals(isAwsSqsEnabled)) {
            sqsTemplate.sendMany(requestQueueURL, messageEntries);
        }
        if (Boolean.TRUE.equals(isRabbitMqSqsEnabled)) {
            // Send each message individually; the RabbitMQ binder expects one message per send().
            // Sending a List as payload causes MessageHandlingException and does not match consumer expectations.
            // Trade-off: N sends instead of one; batch size is already capped (e.g. 10) upstream.
            if (mqTraceEnabled) {
                Logger.logInfo(String.format(
                        "[MQ-TRACE] PRODUCER publish (bulk) channel=%s count=%d",
                        channelFor(migration), messageEntries.size()));
            }
            for (Message<String> message : messageEntries) {
                publishBulkMessage(message, migration);
            }
        }
    }

    private void publishBulkMessage(Message<String> message, boolean migration) {
        Object traceId = message.getHeaders().get(Constants.FIELD_TRACE_ID);
        String channel = channelFor(migration);
        try {
            boolean sent = streamBridge.send(channel, message);
            if (mqTraceEnabled) {
                Logger.logInfo(String.format(
                        "[MQ-TRACE] PRODUCER publish instance=%s channel=%s traceId=%s sent=%s",
                        instanceId, channel, String.valueOf(traceId), sent));
            }
        } catch (Exception e) {
            if (mqTraceEnabled) {
                Logger.logError(String.format(
                        "[MQ-TRACE] PRODUCER publish FAILED instance=%s channel=%s traceId=%s error=%s",
                        instanceId, channel, String.valueOf(traceId), e.getMessage()), e);
            }
            throw e;
        }
    }
}
