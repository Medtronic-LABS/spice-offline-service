package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.cloud.stream.binding.BindingsLifecycleController;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.util.ClassUtils;

import java.beans.Introspector;
import java.util.Objects;

/**
 * <p>
 * Stops the migration consumer when it has been enabled without a queue of its own (UHIS-3069).
 * </p>
 * <p>
 * The migration destination and group fall back to the field values when unset, which keeps an
 * unconfigured environment on exactly its previous behaviour. The same fallback turns a half-done
 * rollout into the opposite of what this ticket is for, in two ways - and the lane needs an exchange
 * of its own to avoid both:
 * </p>
 * <ul>
 * <li>Neither set: the migration consumer resolves to the FIELD queue and adds its threads to it -
 * 7 instead of 5 - raising the database load the separate lane exists to lower.</li>
 * <li>Only the group set: the binder declares a second queue, but binds it to the field exchange
 * with routing key {@code #} like every other group. A topic exchange copies each message to every
 * bound queue, so both consumers receive all field traffic and all migration traffic, and every
 * record is processed twice.</li>
 * </ul>
 * <p>
 * Both are silent - the queues look right in the RabbitMQ UI - so neither can be left to a
 * runbook.
 * </p>
 * <p>
 * The consumer is stopped rather than the application failing to start: a misconfigured ConfigMap
 * would otherwise take field sync down with it, and field sync is the traffic this ticket protects.
 * The lane simply does not come up, the reason is logged as an error, and the environment is left
 * behaving as it did before the release.
 * </p>
 */
@Component
@ConditionalOnProperty(name = "app.is-rabbitmq-sqs-enabled", havingValue = "true", matchIfMissing = true)
public class MigrationLaneGuard {

    /**
     * Derived from the bean name the same way the binder derives it, so a rename of the consumer
     * class cannot leave this guard pointing at a binding that no longer exists (UHIS-2569).
     */
    static final String MIGRATION_BINDING =
            Introspector.decapitalize(ClassUtils.getShortName(RabbitMQMigrationConsumerService.class)) + "-in-0";

    @Value("${spring.cloud.stream.bindings.rabbitMQConsumerService-in-0.destination:}")
    String fieldExchange;

    @Value("${spring.cloud.stream.bindings.rabbitMQConsumerService-in-0.group:}")
    String fieldGroup;

    @Value("${spring.cloud.stream.bindings.rabbitMQMigrationConsumerService-in-0.destination:}")
    String migrationExchange;

    @Value("${spring.cloud.stream.bindings.rabbitMQMigrationConsumerService-in-0.group:}")
    String migrationGroup;

    @Value("${spring.cloud.stream.bindings.rabbitMQMigrationConsumerService-in-0.consumer.auto-startup:false}")
    boolean migrationConsumerEnabled;

    private final BindingsLifecycleController bindingsLifecycleController;

    /**
     * True only once the lane has been checked and found usable (UHIS-3239).
     *
     * <p>{@link FieldPriorityGate} adjusts the migration container at runtime, so it has to know
     * the difference between a lane that is merely idle and one this guard deliberately stopped.
     * Without that, the first time the gate decided field traffic was quiet it would start the very
     * consumer the guard had just shut down, and the misconfiguration would come back silently.
     * Volatile because the gate's scheduler thread reads what the startup thread writes.
     */
    private volatile boolean laneActive;

    public MigrationLaneGuard(BindingsLifecycleController bindingsLifecycleController) {
        this.bindingsLifecycleController = bindingsLifecycleController;
    }

    /**
     * @return true when the migration consumer is enabled and has an exchange of its own, so it is
     *         safe for the gate to start and stop it
     */
    public boolean isLaneActive() {
        return laneActive;
    }

    /**
     * Runs once the bindings are up. A consumer enabled without its own queue has therefore already
     * started on the field queue for the moment it takes to get here; stopping it releases those
     * threads again, and the error below says what to set.
     */
    @EventListener(ApplicationReadyEvent.class)
    void verifyMigrationLaneHasItsOwnQueue() {
        if (!migrationConsumerEnabled) {
            Logger.logInfo(StringUtil.concatString("[UHIS-3069] Migration consumer is off; field queue ",
                    queueName(fieldExchange, fieldGroup), " unchanged."));
            return;
        }
        if (sharesTheFieldExchange()) {
            bindingsLifecycleController.stop(MIGRATION_BINDING);
            Logger.logError(StringUtil.concatString(
                    "[UHIS-3069] MIGRATION_CONSUMER_ENABLED is true but the migration lane has no exchange of its"
                            + " own, so ", reasonForSharedExchange(),
                    " Migration consumer stopped; field sync is unaffected and this environment behaves as it did"
                            + " before. Set RABBIT_MQ_MIGRATION_EXCHANGE_NAME and RABBIT_MQ_MIGRATION_GROUP and"
                            + " restart to enable the lane."));
            return;
        }
        laneActive = true;
        Logger.logInfo(StringUtil.concatString("[UHIS-3069] Migration consumer started on ",
                queueName(migrationExchange, migrationGroup), ", separate from the field queue ",
                queueName(fieldExchange, fieldGroup), "."));
    }

    /**
     * The exchange alone decides this. Every group bound to one exchange is bound with routing key
     * {@code #}, so a second group there does not split the traffic - it duplicates it. Only a
     * separate exchange gives the migration lane traffic of its own.
     */
    private boolean sharesTheFieldExchange() {
        return Objects.equals(fieldExchange, migrationExchange);
    }

    /**
     * Names which of the two shared-exchange mistakes this is, so the log says what was configured
     * rather than only what to set.
     */
    private String reasonForSharedExchange() {
        if (Objects.equals(fieldGroup, migrationGroup)) {
            return StringUtil.concatString("the migration consumer would read the field queue ",
                    queueName(fieldExchange, fieldGroup), " and add its threads to it.");
        }
        return StringUtil.concatString("its queue ", queueName(migrationExchange, migrationGroup),
                " would be bound to the field exchange ", fieldExchange,
                " alongside ", queueName(fieldExchange, fieldGroup),
                " and receive a copy of every message, processing each record twice.");
    }

    private String queueName(String exchange, String group) {
        return StringUtil.concatString(exchange, Constants.DOT, group);
    }
}
