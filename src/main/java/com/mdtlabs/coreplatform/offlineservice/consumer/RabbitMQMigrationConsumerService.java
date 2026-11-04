package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

import java.util.function.Consumer;

/**
 * <p>
 * Data-migration traffic (UHIS-3069). Same processing as the field consumer, on its own queue and
 * its own thread count, so a migration can be slowed down or paused without delaying field sync.
 * </p>
 * <p>
 * The bean name fixes the binding name {@code rabbitMQMigrationConsumerService-in-0}; see the note
 * on {@link RabbitMQConsumerService} about UHIS-2569.
 * </p>
 */
@Service
@ConditionalOnProperty(name = "app.is-rabbitmq-sqs-enabled", havingValue = "true", matchIfMissing = true)
public class RabbitMQMigrationConsumerService implements Consumer<Message<String>> {

    private final OfflineSyncMessageHandler messageHandler;

    public RabbitMQMigrationConsumerService(OfflineSyncMessageHandler messageHandler) {
        this.messageHandler = messageHandler;
    }

    /**
     *  Poll data from the migration queue.
     *  @param messages the content from queue
     */
    @Override
    public void accept(Message<String> messages) {
        messageHandler.handle(messages, Constants.LANE_MIGRATION);
    }

}
