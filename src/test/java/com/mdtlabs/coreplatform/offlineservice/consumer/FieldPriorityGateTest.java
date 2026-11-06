package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Instant;
import java.util.Properties;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * <p>
 * This class has the test methods for FieldPriorityGate class (UHIS-3239).
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class FieldPriorityGateTest {

    private static final int FIELD_CONCURRENCY = 5;
    private static final int MIGRATION_CONCURRENCY = 6;
    private static final int FLOOR = 1;

    @InjectMocks
    FieldPriorityGate fieldPriorityGate;

    @Mock
    private AmqpAdmin amqpAdmin;

    @Mock
    private MigrationContainerCustomizer containerCustomizer;

    @Mock
    private MigrationLaneGuard laneGuard;

    @Mock
    private RabbitMQConsumerService fieldConsumer;

    @Mock
    private SimpleMessageListenerContainer container;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(fieldPriorityGate, "gateEnabled", true);
        ReflectionTestUtils.setField(fieldPriorityGate, "mode", "THROTTLE");
        ReflectionTestUtils.setField(fieldPriorityGate, "migrationFloor", FLOOR);
        ReflectionTestUtils.setField(fieldPriorityGate, "highWatermark", 20);
        ReflectionTestUtils.setField(fieldPriorityGate, "lowWatermark", 5);
        ReflectionTestUtils.setField(fieldPriorityGate, "busyPercent", 100);
        ReflectionTestUtils.setField(fieldPriorityGate, "minStateSeconds", 30L);
        ReflectionTestUtils.setField(fieldPriorityGate, "maxPauseMinutes", 15L);
        ReflectionTestUtils.setField(fieldPriorityGate, "fieldExchange", "SPICE_EXCHANGE");
        ReflectionTestUtils.setField(fieldPriorityGate, "fieldGroup", "SPICE_GROUP");
        ReflectionTestUtils.setField(fieldPriorityGate, "fieldConcurrency", FIELD_CONCURRENCY);
        ReflectionTestUtils.setField(fieldPriorityGate, "migrationConcurrency", MIGRATION_CONCURRENCY);

        when(laneGuard.isLaneActive()).thenReturn(true);
        when(containerCustomizer.getMigrationContainer()).thenReturn(container);
        when(container.isRunning()).thenReturn(true);
        settled();
    }

    /** Backdates the state clock so the minimum-time-in-state rule does not block a transition. */
    private void settled() {
        ReflectionTestUtils.setField(fieldPriorityGate, "stateSince", Instant.now().minusSeconds(120));
    }

    private void depth(int readyMessages) {
        Properties properties = new Properties();
        properties.put(RabbitAdmin.QUEUE_MESSAGE_COUNT, readyMessages);
        when(amqpAdmin.getQueueProperties(anyString())).thenReturn(properties);
    }

    private void busyThreads(int inFlight) {
        when(fieldConsumer.getInFlight()).thenReturn(inFlight);
    }

    /** Puts the gate into the throttled state through its own code path, not by reflection. */
    private void givenThrottled() {
        depth(50);
        busyThreads(0);
        fieldPriorityGate.evaluate();
        settled();
    }

    @Test
    void throttlesWhenTheFieldBacklogIsAboveTheHighWatermark() {
        depth(25);
        busyThreads(0);

        fieldPriorityGate.evaluate();

        verify(container).setConcurrentConsumers(FLOOR);
    }

    /**
     * The binder's prefetch is 1, so the queue reads empty while every field thread is busy on a
     * slow record. Depth alone would miss a fully loaded pod.
     */
    @Test
    void throttlesWhenEveryFieldThreadIsBusyEvenThoughTheQueueIsEmpty() {
        depth(0);
        busyThreads(FIELD_CONCURRENCY);

        fieldPriorityGate.evaluate();

        verify(container).setConcurrentConsumers(FLOOR);
    }

    @Test
    void staysAtFullSpeedWhenFieldIsQuiet() {
        depth(2);
        busyThreads(1);

        fieldPriorityGate.evaluate();

        verify(container, never()).setConcurrentConsumers(FLOOR);
    }

    @Test
    void returnsToFullSpeedOnceTheBacklogClears() {
        givenThrottled();
        depth(1);
        busyThreads(0);

        fieldPriorityGate.evaluate();

        verify(container).setConcurrentConsumers(MIGRATION_CONCURRENCY);
    }

    /**
     * Between the two watermarks the gate holds whatever state it is in, so a queue hovering around
     * one threshold cannot flip it on every message.
     */
    @Test
    void staysThrottledBetweenTheTwoWatermarks() {
        givenThrottled();
        depth(12);
        busyThreads(0);

        fieldPriorityGate.evaluate();

        verify(container, never()).setConcurrentConsumers(MIGRATION_CONCURRENCY);
    }

    @Test
    void doesNotSwitchStateBeforeTheMinimumTimeHasElapsed() {
        ReflectionTestUtils.setField(fieldPriorityGate, "stateSince", Instant.now());
        depth(100);
        busyThreads(FIELD_CONCURRENCY);

        fieldPriorityGate.evaluate();

        verify(container, never()).setConcurrentConsumers(FLOOR);
    }

    /**
     * The guard stops the migration consumer when the lane is misconfigured. The gate must never
     * undo that - otherwise the first quiet moment would silently restore a broken setup.
     */
    @Test
    void neverTouchesAContainerTheGuardHasStopped() {
        when(laneGuard.isLaneActive()).thenReturn(false);
        depth(0);
        busyThreads(0);

        fieldPriorityGate.evaluate();

        verifyNoInteractions(container);
    }

    @Test
    void doesNothingWhenTheGateIsDisabled() {
        ReflectionTestUtils.setField(fieldPriorityGate, "gateEnabled", false);
        depth(100);
        busyThreads(FIELD_CONCURRENCY);

        fieldPriorityGate.evaluate();

        verifyNoInteractions(container);
    }

    @Test
    void doesNothingWhenTheMigrationLaneIsNotConfigured() {
        when(containerCustomizer.getMigrationContainer()).thenReturn(null);
        depth(100);
        busyThreads(FIELD_CONCURRENCY);

        fieldPriorityGate.evaluate();

        verifyNoInteractions(container);
    }

    /**
     * Guessing on a failed depth read is worse than waiting: NORMAL would flood the database,
     * THROTTLED would stall a migration for no reason.
     */
    @Test
    void holdsStateWhenTheBrokerCannotBeReached() {
        givenThrottled();
        when(amqpAdmin.getQueueProperties(anyString()))
                .thenThrow(new org.springframework.amqp.AmqpIOException("broker down", new java.io.IOException()));
        busyThreads(0);

        fieldPriorityGate.evaluate();

        verify(container, never()).setConcurrentConsumers(MIGRATION_CONCURRENCY);
    }

    @Test
    void holdsStateWhenTheFieldQueueIsMissing() {
        when(amqpAdmin.getQueueProperties(anyString())).thenReturn(null);
        busyThreads(0);

        fieldPriorityGate.evaluate();

        verify(container, never()).setConcurrentConsumers(FLOOR);
    }

    @Test
    void strictModeStopsTheMigrationContainerInsteadOfSlowingIt() {
        ReflectionTestUtils.setField(fieldPriorityGate, "mode", Constants.FIELD_PRIORITY_STRICT);
        depth(50);
        busyThreads(0);

        fieldPriorityGate.evaluate();

        verify(container).stop();
        verify(container, never()).setConcurrentConsumers(FLOOR);
    }

    /**
     * A steady trickle of field work keeps re-arming the minimum-state timer, so without this a
     * STRICT pause could hold a migration window stopped indefinitely.
     */
    @Test
    void strictModeLetsOneThreadBackInAfterTheMaximumPause() {
        ReflectionTestUtils.setField(fieldPriorityGate, "mode", Constants.FIELD_PRIORITY_STRICT);
        givenThrottled();
        ReflectionTestUtils.setField(fieldPriorityGate, "stateSince", Instant.now().minusSeconds(16L * 60));
        ReflectionTestUtils.setField(fieldPriorityGate, "minStateSeconds", 3600L);
        depth(1);
        busyThreads(0);

        fieldPriorityGate.evaluate();

        verify(container).setConcurrentConsumers(Constants.ONE);
    }
}
