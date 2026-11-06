package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * <p>
 * This class is a service class to perform operation on listen queue from Rabbit MQ
 * </p>
 * <p>
 * Field-device uploads. The bean name is load-bearing: Spring Cloud Stream derives the binding name
 * {@code rabbitMQConsumerService-in-0} from it, and since the Spring Cloud 2025.0.0 upgrade a
 * mismatch is silently ignored and the consumer binds to an anonymous queue instead (UHIS-2569).
 * Do not rename without renaming the binding in application.yml.
 * </p>
 *
 * @author jayarathinam created on Sep 18, 2024
 */
@Service
@ConditionalOnProperty(name = "app.is-rabbitmq-sqs-enabled", havingValue = "true", matchIfMissing = true)
public class RabbitMQConsumerService implements Consumer<Message<String>> {

    private final OfflineSyncMessageHandler messageHandler;

    /**
     * Field messages being processed on this pod right now (UHIS-3239).
     *
     * <p>{@link FieldPriorityGate} needs to know whether field work is waiting, and queue depth
     * alone does not say: the binder's prefetch is 1, so every field thread can be busy on a slow
     * record while the queue reads empty. This counter is the second signal.
     *
     * <p>It lives on the field consumer only. {@link RabbitMQMigrationConsumerService} delegates to
     * the same handler but keeps its own bean, so migration work is never counted as field load -
     * a migration consumer that reported itself as busy would throttle itself for being busy.
     */
    private final AtomicInteger inFlight = new AtomicInteger();

    public RabbitMQConsumerService(OfflineSyncMessageHandler messageHandler) {
        this.messageHandler = messageHandler;
    }

    /**
     *  Poll data from queue.
     *  @param messages the content from queue
     */
    @Override
    public void accept(Message<String> messages) {
        inFlight.incrementAndGet();
        try {
            messageHandler.handle(messages, Constants.LANE_FIELD);
        } finally {
            // The handler swallows its own exceptions today, but the decrement is in a finally so a
            // later change there cannot leak the count and leave the gate throttled for good.
            inFlight.decrementAndGet();
        }
    }

    /**
     * @return field messages in flight on this pod
     */
    public int getInFlight() {
        return inFlight.get();
    }

}
