package com.mdtlabs.coreplatform.offlineservice.producer;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import jakarta.annotation.PostConstruct;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.integration.MessageTimeoutException;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
     * Kill switch for the UHIS-3069 queue split (UHIS-3353).
     *
     * <p>Set to false, every sync request is published on the field lane regardless of its deviceId,
     * which is the pre-UHIS-3069 behaviour: migrations keep running, they just share the field queue
     * again. It exists so the split can be backed out in production from configuration alone.
     *
     * <p>{@link #migrationDeviceIds} is deliberately left untouched when this is off - the runner
     * still sends its deviceId and that value is mandatory data for a migration run, so clearing it
     * is not a usable way to disable routing. Re-enabling is this one flag.
     *
     * <p>Read at startup, so a flip needs a ConfigMap change and a pod restart. Draining order on the
     * way out is on UHIS-3353: stop routing first, let the migration queue empty, and only then turn
     * {@code MIGRATION_CONSUMER_ENABLED} off, or the remaining messages are stranded.
     *
     * <p>Initialised to true so an instance built outside Spring - every unit test here - behaves the
     * same as a deployed pod. A bare {@code boolean} field would default to false and quietly turn
     * migration routing off in any test that did not know to set it.
     */
    @Value("${app.migration-routing-enabled:true}")
    public boolean migrationRoutingEnabled = true;

    /**
     * {@link #migrationDeviceIds} parsed once at startup by {@link #initMigrationRouting()}. Every
     * published record consults it, so it is not re-parsed per call.
     */
    private Set<String> migrationDeviceIdSet = Set.of();

    @Value("${app.mq-trace-enabled:false}")
    public boolean mqTraceEnabled;

    @Value("${HOSTNAME:local}")
    public String instanceId;

    @Value("${app.outbox.confirm-timeout-ms:5000}")
    private long confirmTimeoutMs = 5000;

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
        Logger.logInfo(describeMigrationRouting());
    }

    /**
     * The one startup line that says which lane this pod will publish on. Every state is named, so a
     * pod that is not routing migration traffic always says why - the flag being off and no ids being
     * configured look identical from the queues alone.
     */
    String describeMigrationRouting() {
        if (!migrationRoutingEnabled) {
            return String.format("[UHIS-3353] Migration routing DISABLED by MIGRATION_ROUTING_ENABLED=false; "
                            + "all sync traffic uses the field queue. Configured ids=%s retained.",
                    migrationDeviceIdSet);
        }
        return migrationDeviceIdSet.isEmpty()
                ? "[UHIS-3069] No migration device ids configured; all sync traffic uses the field queue."
                : String.format("[UHIS-3069] Migration device ids=%s channel=%s",
                        migrationDeviceIdSet, migrationProducerChannel);
    }

    /**
     * True when the request's deviceId identifies the data-migration runner.
     *
     * <p>Always false while {@link #migrationRoutingEnabled} is off, whatever the configured ids are
     * (UHIS-3353) - that is the single point the kill switch acts on, so every call site falls back
     * to the field lane together.
     *
     * @param deviceId - the top-level deviceId from the sync request, may be null
     * @return true when this deviceId is configured as a migration device
     */
    public boolean isMigrationDevice(String deviceId) {
        if (!migrationRoutingEnabled) {
            return false;
        }
        if (Objects.isNull(deviceId) || deviceId.isBlank()) {
            return false;
        }
        return migrationDeviceIdSet.contains(deviceId.trim().toLowerCase(Locale.ROOT));
    }

    /**
     * The configured migration device ids, lower-cased and sorted. The stuck-row sweeper passes these
     * to its lane queries so the field and migration passes select disjoint rows.
     *
     * @return an immutable list, empty when no migration lane is configured
     */
    public List<String> migrationDeviceIdList() {
        return migrationDeviceIdSet.stream().sorted().toList();
    }

    /**
     * Names the lane an outbox row's stored binding belongs to, for logs and metric tags. The binding
     * is the only routing information that survives on the row once the request is gone.
     *
     * @param bindingName - {@code offline_sync_outbox.destination}
     * @return {@link Constants#LANE_MIGRATION} for the migration producer binding, otherwise
     * {@link Constants#LANE_FIELD}
     */
    public String laneOf(String bindingName) {
        boolean migration = Objects.nonNull(bindingName) && !Objects.equals(migrationProducerChannel, producerChannel)
                && bindingName.equals(migrationProducerChannel);
        return migration ? Constants.LANE_MIGRATION : Constants.LANE_FIELD;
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
     * Resolves the producer binding for a row from its own {@code deviceId}. The transactional outbox
     * calls this when it writes a row, so the lane decision is stored with the row and still holds
     * when the publisher sends it later on a scheduler thread, with no request and no user in scope
     * (UHIS-3190 + UHIS-3069). A null or unlisted deviceId is field traffic.
     *
     * @param deviceId - the {@code offline_sync.device_id} of the row being queued, may be null
     * @return the migration producer binding for a migration device, otherwise the field binding
     */
    public String bindingFor(String deviceId) {
        return channelFor(isMigrationDevice(deviceId));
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
                logPublishFailure(traceId, channel, e.getMessage());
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
     * Publishes one message and returns only after RabbitMQ confirms it.
     * {@code use-confirm-header} tells the binder to honour {@link AmqpHeaders#PUBLISH_CONFIRM_CORRELATION}.
     * {@code StreamBridge.send} returning true means the binding accepted the message. This method then
     * waits on that correlation's future. A nack, a returned message, a connection failure, or a timeout
     * is thrown so the outbox row stays unpublished.
     */
    public void sendConfirmed(String bindingName, String messageBody, String messageGroupId,
                              Map<String, Object> messageAttributes, String requestQueueURL) {
        DispatchedConfirm dispatched = dispatchConfirmed(new ConfirmedMessage(bindingName, messageBody,
                messageGroupId, messageAttributes, requestQueueURL));
        awaitConfirmed(dispatched, confirmDeadline());
    }

    /**
     * Hands one message to the binder and returns its confirm handle. Does not wait.
     * A batch publisher calls this for every row, then {@link #awaitConfirmed} for each handle,
     * so the broker round trip overlaps.
     */
    public DispatchedConfirm dispatchConfirmed(ConfirmedMessage message) {
        Map<String, Object> attributes = new HashMap<>();
        if (message.messageAttributes() != null) {
            attributes.putAll(message.messageAttributes());
        }
        if (!Boolean.TRUE.equals(isAwsSqsEnabled) && !Boolean.TRUE.equals(isRabbitMqSqsEnabled)) {
            logPublishFailure(attributes.get(Constants.FIELD_TRACE_ID), message.bindingName(),
                    Constants.NO_MESSAGE_BROKER);
            throw new IllegalStateException(Constants.NO_MESSAGE_BROKER);
        }
        if (Boolean.TRUE.equals(isAwsSqsEnabled)) {
            try {
                sqsTemplate.send(sqsSendOptions -> sqsSendOptions.queue(message.requestQueueURL())
                        .payload(message.messageBody())
                        .messageGroupId(message.messageGroupId())
                        .headers(attributes));
            } catch (RuntimeException e) {
                logPublishFailure(attributes.get(Constants.FIELD_TRACE_ID), message.requestQueueURL(),
                        e.getMessage());
                throw e;
            }
        }
        if (Boolean.TRUE.equals(isRabbitMqSqsEnabled)) {
            attributes.put(Constants.FIELD_MESSAGE_GROUP_ID, message.messageGroupId());
            CorrelationData correlation = new CorrelationData(UUID.randomUUID().toString());
            Message<String> brokerMessage = MessageBuilder.withPayload(message.messageBody())
                    .copyHeaders(attributes)
                    .setHeader(AmqpHeaders.PUBLISH_CONFIRM_CORRELATION, correlation)
                    .build();
            String destination = message.bindingName() == null ? producerChannel : message.bindingName();
            try {
                boolean sent = streamBridge.send(destination, brokerMessage);
                if (!sent) {
                    throw new IllegalStateException(Constants.PUBLISH_NOT_CONFIRMED);
                }
                return new DispatchedConfirm(correlation, brokerMessage, destination);
            } catch (RuntimeException e) {
                logPublishFailure(attributes.get(Constants.FIELD_TRACE_ID), destination, e.getMessage());
                throw e;
            }
        }
        return new DispatchedConfirm(null, null, message.requestQueueURL());
    }

    /**
     * Deadline for every confirm in one batch. Waiting is bounded by this once, not once per message.
     */
    public long confirmDeadline() {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(confirmTimeoutMs);
    }

    /**
     * Waits until {@code deadlineNanos} for this message's confirm. A nack, a return, or a timeout
     * is thrown for this message only. Another message's correlation is not consulted.
     */
    public void awaitConfirmed(DispatchedConfirm dispatched, long deadlineNanos) {
        if (dispatched == null || dispatched.correlation() == null) {
            return;
        }
        try {
            awaitBrokerConfirm(dispatched.correlation(), dispatched.message(), deadlineNanos);
        } catch (RuntimeException e) {
            Object traceId = dispatched.message() == null ? null
                    : dispatched.message().getHeaders().get(Constants.FIELD_TRACE_ID);
            logPublishFailure(traceId, dispatched.destination(), e.getMessage());
            throw e;
        }
    }

    /**
     * One correlation object per send. The binder completes that object's future, so a late confirm
     * for an earlier send cannot be applied to this outbox row.
     */
    private void awaitBrokerConfirm(CorrelationData correlation, Message<?> message, long deadlineNanos) {
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            throw new MessageTimeoutException(message, Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM,
                    new TimeoutException(Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM));
        }
        long remainingMs = Math.max(1, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
        CorrelationData.Confirm confirm;
        try {
            confirm = correlation.getFuture().get(remainingMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException ex) {
            throw new MessageTimeoutException(message, Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM, ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(Constants.FAILED_TO_GET_PUBLISHER_CONFIRM, ex);
        } catch (ExecutionException ex) {
            throw new IllegalStateException(Constants.FAILED_TO_GET_PUBLISHER_CONFIRM, ex);
        }
        if (!confirm.isAck()) {
            throw new IllegalStateException(nackReason(confirm));
        }
        if (correlation.getReturned() != null) {
            throw new IllegalStateException(Constants.MESSAGE_RETURNED_BY_BROKER);
        }
    }

    private static String nackReason(CorrelationData.Confirm confirm) {
        String reason = confirm.getReason();
        if (!StringUtils.hasText(reason)) {
            return Constants.NEGATIVE_PUBLISHER_CONFIRM;
        }
        return Constants.NEGATIVE_PUBLISHER_CONFIRM + " " + reason;
    }

    private static void logPublishFailure(Object traceId, String destination, String reason) {
        Logger.logWarn(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX, "publish failed",
                " traceId=", String.valueOf(traceId),
                " destination=", String.valueOf(destination),
                " reason=", String.valueOf(reason)));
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
            logPublishFailure(traceId, channel, e.getMessage());
            if (mqTraceEnabled) {
                Logger.logError(String.format(
                        "[MQ-TRACE] PRODUCER publish FAILED instance=%s channel=%s traceId=%s error=%s",
                        instanceId, channel, String.valueOf(traceId), e.getMessage()), e);
            }
            throw e;
        }
    }
}
