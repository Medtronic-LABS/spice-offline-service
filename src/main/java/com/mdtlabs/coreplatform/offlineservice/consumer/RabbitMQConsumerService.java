package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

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

    public RabbitMQConsumerService(OfflineSyncMessageHandler messageHandler) {
        this.messageHandler = messageHandler;
    }

    /**
     *  Poll data from queue.
     *  @param messages the content from queue
     */
    @Override
    public void accept(Message<String> messages) {
        messageHandler.handle(messages, Constants.LANE_FIELD);
    }

}
