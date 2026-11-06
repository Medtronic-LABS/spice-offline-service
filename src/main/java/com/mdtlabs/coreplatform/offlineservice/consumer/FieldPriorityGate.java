package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Objects;
import java.util.Properties;

/**
 * <p>
 * Gives field offline-sync priority over data migration (UHIS-3239).
 * </p>
 * <p>
 * UHIS-3069 put the two on separate queues, so a field upload never waits in line behind a
 * migration record. They still share one database. This gate adds the missing half: while field
 * work is waiting, migration is throttled back so field threads get database time; when the field
 * queue is quiet, migration returns to its configured speed. It replaces the manual "run migrations
 * overnight" stopgap.
 * </p>
 * <p>
 * Deliberately no {@code @SchedulerLock}, unlike the other scheduled jobs in this service. Half the
 * decision is {@code fieldInFlight}, which is a per-pod number, and the container being adjusted is
 * this pod's own. Every pod must therefore decide for itself; a cluster-wide lock would let one pod
 * make the call for all of them using only its own load.
 * </p>
 */
@Component
@ConditionalOnProperty(name = "app.is-rabbitmq-sqs-enabled", havingValue = "true", matchIfMissing = true)
public class FieldPriorityGate {

    private static final String LOG_PREFIX = "[FIELD-PRIORITY] ";

    @Value("${app.field-priority.enabled:true}")
    boolean gateEnabled;

    @Value("${app.field-priority.mode:THROTTLE}")
    String mode;

    @Value("${app.field-priority.migration-floor:1}")
    int migrationFloor;

    @Value("${app.field-priority.high-watermark:20}")
    int highWatermark;

    @Value("${app.field-priority.low-watermark:5}")
    int lowWatermark;

    @Value("${app.field-priority.busy-percent:100}")
    int busyPercent;

    @Value("${app.field-priority.min-state-seconds:30}")
    long minStateSeconds;

    @Value("${app.field-priority.max-pause-minutes:15}")
    long maxPauseMinutes;

    @Value("${spring.cloud.stream.bindings.rabbitMQConsumerService-in-0.destination:}")
    String fieldExchange;

    @Value("${spring.cloud.stream.bindings.rabbitMQConsumerService-in-0.group:}")
    String fieldGroup;

    @Value("${spring.cloud.stream.bindings.rabbitMQConsumerService-in-0.consumer.concurrency:5}")
    int fieldConcurrency;

    @Value("${spring.cloud.stream.bindings.rabbitMQMigrationConsumerService-in-0.consumer.concurrency:2}")
    int migrationConcurrency;

    private final AmqpAdmin amqpAdmin;
    private final MigrationContainerCustomizer containerCustomizer;
    private final MigrationLaneGuard laneGuard;
    private final RabbitMQConsumerService fieldConsumer;

    private boolean throttled;
    private Instant stateSince = Instant.now();
    private boolean depthUnavailableLogged;
    private boolean missingContainerLogged;
    /** Last concurrency applied to the migration container; -1 until the gate has touched it. */
    private int appliedThreads = -1;

    public FieldPriorityGate(AmqpAdmin amqpAdmin, MigrationContainerCustomizer containerCustomizer,
                             MigrationLaneGuard laneGuard, RabbitMQConsumerService fieldConsumer) {
        this.amqpAdmin = amqpAdmin;
        this.containerCustomizer = containerCustomizer;
        this.laneGuard = laneGuard;
        this.fieldConsumer = fieldConsumer;
    }

    /**
     * One pass of the state machine. Runs on every pod, independently.
     */
    @Scheduled(fixedDelayString = "${app.field-priority.poll-ms:5000}")
    public void evaluate() {
        SimpleMessageListenerContainer container = containerCustomizer.getMigrationContainer();
        // The lane must be enabled AND validated by the guard. Without the second check the gate
        // would start a container the guard had just stopped for being misconfigured (UHIS-3069).
        if (!gateEnabled || !laneGuard.isLaneActive()) {
            return;
        }
        if (Objects.isNull(container)) {
            // The lane is up but the customizer never matched it, so the gate has nothing to
            // adjust and migration runs unthrottled. Silent here once cost a debugging session,
            // because everything else looks healthy: two queues, right consumer counts, no errors.
            logMissingContainerOnce();
            return;
        }
        Integer fieldDepth = fieldQueueDepth();
        if (Objects.isNull(fieldDepth)) {
            // Broker unreachable or the queue is gone. Hold the current state rather than guessing:
            // guessing NORMAL floods the database, guessing THROTTLED stalls the migration.
            return;
        }
        int inFlight = fieldConsumer.getInFlight();
        boolean fieldBusy = isFieldBusy(inFlight);

        if (throttled) {
            releaseIfQuiet(container, fieldDepth, inFlight, fieldBusy);
        } else if (fieldDepth >= highWatermark || fieldBusy) {
            applyThrottle(container, fieldDepth, inFlight);
        }
    }

    /**
     * Back to full speed only when the backlog is below the low watermark and no field thread is
     * busy. The two watermarks are deliberately different: one threshold would flip the gate on
     * every message that crossed it.
     */
    private void releaseIfQuiet(SimpleMessageListenerContainer container, int fieldDepth, int inFlight,
                                boolean fieldBusy) {
        boolean quiet = fieldDepth <= lowWatermark && !fieldBusy;
        if (quiet && heldLongEnough()) {
            setMigrationThreads(container, migrationConcurrency);
            transitionTo(false, "NORMAL", fieldDepth, inFlight, migrationConcurrency);
            return;
        }
        if (!quiet) {
            return;
        }
        // Field is quiet but the minimum state time has not elapsed, so the gate stays throttled.
        // In STRICT mode that means zero migration threads, and a steady trickle of field work
        // could hold it there indefinitely; let one thread back in so a migration window cannot be
        // stalled for ever.
        releaseOneThreadIfStarved(container, fieldDepth, inFlight);
    }

    private void releaseOneThreadIfStarved(SimpleMessageListenerContainer container, int fieldDepth, int inFlight) {
        if (!isStrictMode() || !pausedTooLong()) {
            return;
        }
        container.start();
        setMigrationThreads(container, Constants.ONE);
        stateSince = Instant.now();
        Logger.logWarn(StringUtil.concatString(LOG_PREFIX, "STARVATION GUARD migration paused over ",
                String.valueOf(maxPauseMinutes), "m; allowing 1 thread. fieldDepth=", String.valueOf(fieldDepth),
                " busy=", String.valueOf(inFlight), Constants.FORWARD_SLASH, String.valueOf(fieldConcurrency)));
    }

    private void applyThrottle(SimpleMessageListenerContainer container, int fieldDepth, int inFlight) {
        if (!heldLongEnough()) {
            return;
        }
        if (isStrictMode()) {
            container.stop();
            transitionTo(true, "THROTTLED(STRICT, stopped)", fieldDepth, inFlight, 0);
            return;
        }
        setMigrationThreads(container, migrationFloor);
        transitionTo(true, "THROTTLED", fieldDepth, inFlight, migrationFloor);
    }

    /**
     * Reads the ready-message count straight from the broker. Every pod sees the same number, so no
     * coordination between pods is needed.
     *
     * @return ready messages on the field queue, or null when the broker could not answer
     */
    private Integer fieldQueueDepth() {
        String queue = StringUtil.concatString(fieldExchange, Constants.DOT, fieldGroup);
        try {
            Properties properties = amqpAdmin.getQueueProperties(queue);
            if (Objects.isNull(properties)) {
                logDepthUnavailableOnce(queue, "queue not found");
                return null;
            }
            depthUnavailableLogged = false;
            Object count = properties.get(RabbitAdmin.QUEUE_MESSAGE_COUNT);
            return count instanceof Number number ? number.intValue() : Constants.ZERO;
        } catch (Exception e) {
            logDepthUnavailableOnce(queue, e.getMessage());
            return null;
        }
    }

    /**
     * With prefetch 1 the queue can read empty while every field thread is busy on a slow record,
     * so depth alone would miss a fully loaded pod.
     */
    private boolean isFieldBusy(int inFlight) {
        if (fieldConcurrency <= Constants.ZERO) {
            return false;
        }
        return inFlight * 100 >= busyPercent * fieldConcurrency;
    }

    /**
     * {@code SimpleMessageListenerContainer} exposes no getter for its current concurrency, so the
     * last value applied is tracked here and the container is only touched when it actually
     * changes. Lowering it stops the excess consumers once their current message is done.
     */
    private void setMigrationThreads(SimpleMessageListenerContainer container, int threads) {
        if (appliedThreads != threads) {
            container.setConcurrentConsumers(threads);
            appliedThreads = threads;
        }
        if (!container.isRunning()) {
            container.start();
        }
    }

    private boolean heldLongEnough() {
        return stateSince.plusSeconds(minStateSeconds).isBefore(Instant.now());
    }

    private boolean pausedTooLong() {
        return stateSince.plusSeconds(maxPauseMinutes * 60).isBefore(Instant.now());
    }

    private boolean isStrictMode() {
        return Constants.FIELD_PRIORITY_STRICT.equalsIgnoreCase(mode);
    }

    private void transitionTo(boolean nowThrottled, String label, int fieldDepth, int inFlight, int threads) {
        throttled = nowThrottled;
        stateSince = Instant.now();
        Logger.logInfo(StringUtil.concatString(LOG_PREFIX, label,
                " fieldDepth=", String.valueOf(fieldDepth),
                " busy=", String.valueOf(inFlight), Constants.FORWARD_SLASH, String.valueOf(fieldConcurrency),
                " migrationConcurrency=", String.valueOf(threads)));
    }

    private void logMissingContainerOnce() {
        if (missingContainerLogged) {
            return;
        }
        missingContainerLogged = true;
        Logger.logWarn(StringUtil.concatString(LOG_PREFIX, "migration lane is active but its listener container"
                + " was never captured, so the gate cannot throttle it and migration will run at full speed."
                + " Check MigrationContainerCustomizer against the binder's destination naming."));
    }

    private void logDepthUnavailableOnce(String queue, String reason) {
        if (depthUnavailableLogged) {
            return;
        }
        depthUnavailableLogged = true;
        Logger.logWarn(StringUtil.concatString(LOG_PREFIX, "could not read depth of ", queue,
                " (", String.valueOf(reason), "); holding state ", throttled ? "THROTTLED" : "NORMAL"));
    }
}
