package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import org.springframework.amqp.rabbit.listener.MessageListenerContainer;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.stream.config.ListenerContainerCustomizer;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * <p>
 * Hands {@link FieldPriorityGate} the migration lane's listener container (UHIS-3239).
 * </p>
 * <p>
 * The gate changes how many migration threads run, which means calling the container directly -
 * there is no actuator bindings endpoint exposed, and the binder gives no other handle on a running
 * consumer. Spring Cloud Stream calls this customizer once per consumer binding as it is created,
 * with the destination and group it was built from, so the migration container can be picked out
 * without parsing a queue name.
 * </p>
 * <p>
 * Only {@link SimpleMessageListenerContainer} is captured: it is the container the Rabbit binder
 * creates for these bindings, and it is the one whose concurrency can be changed while it runs. If
 * a future binder change produces a different container type the gate simply stays idle, which
 * leaves UHIS-3069 behaviour intact rather than failing at startup.
 * </p>
 */
@Component
@ConditionalOnProperty(name = "app.is-rabbitmq-sqs-enabled", havingValue = "true", matchIfMissing = true)
public class MigrationContainerCustomizer implements ListenerContainerCustomizer<MessageListenerContainer> {

    @Value("${spring.cloud.stream.bindings.rabbitMQMigrationConsumerService-in-0.destination:}")
    String migrationExchange;

    @Value("${spring.cloud.stream.bindings.rabbitMQMigrationConsumerService-in-0.group:}")
    String migrationGroup;

    private final AtomicReference<SimpleMessageListenerContainer> migrationContainer = new AtomicReference<>();

    /**
     * @param container   the listener container the binder has just built
     * @param destination the exchange it was built for
     * @param group       the consumer group it was built for
     */
    @Override
    public void configure(MessageListenerContainer container, String destination, String group) {
        if (!isMigrationBinding(destination, group)
                || !(container instanceof SimpleMessageListenerContainer listenerContainer)) {
            return;
        }
        this.migrationContainer.set(listenerContainer);
        Logger.logInfo(StringUtil.concatString("[FIELD-PRIORITY] Migration container captured for queue ",
                destination, "; the gate can adjust it at runtime."));
    }

    /**
     * @return the migration listener container, or null when the lane is not configured
     */
    public SimpleMessageListenerContainer getMigrationContainer() {
        return migrationContainer.get();
    }

    /**
     * The binder passes the provisioned destination, which for RabbitMQ is the <em>queue</em> name
     * {@code exchange.group} - not the exchange. Comparing it against the configured exchange
     * silently matches nothing, so the queue name is rebuilt here from the same two properties
     * {@link MigrationLaneGuard} validates.
     */
    private boolean isMigrationBinding(String destination, String group) {
        return Objects.equals(migrationGroup, group) && Objects.equals(migrationQueueName(), destination);
    }

    private String migrationQueueName() {
        return StringUtil.concatString(migrationExchange, Constants.DOT, migrationGroup);
    }
}
