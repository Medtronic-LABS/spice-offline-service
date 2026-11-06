package com.mdtlabs.coreplatform.offlineservice.reliability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.context.event.EventListener;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.type.filter.AnnotationTypeFilter;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * The guard that keeps the single flag honest. A disabled feature must run no background job, so every
 * bean in the outbox and claim packages - and every bean anywhere that owns a scheduled or
 * event-driven method - has to carry {@link ConditionalOnRabbitMqReliability}, unless it is listed below
 * as deliberately independent of UHIS-3190.
 */
class ReliabilityFlagCoverageTest {

    private static final String BASE_PACKAGE = "com.mdtlabs.coreplatform.offlineservice";

    private static final List<String> UHIS_3190_PACKAGES = List.of(
            BASE_PACKAGE + ".offlinesync.outbox", BASE_PACKAGE + ".offlinesync.claim");

    /**
     * Beans with a scheduled or event-driven method that are NOT part of UHIS-3190 and must keep running
     * with the flag off: the nightly pre-sync job, the UHIS-3069 migration-lane guard, the UHIS-3239
     * field-priority gate, the flag's own startup logger, and the message handler shared by both consumers.
     *
     * <p>The gate belongs here for the same reason as the lane guard: it sizes the migration consumer
     * against field demand, which is a property of the queues and not of how a row reaches them. Gating it
     * on the outbox flag would turn the reliability switch into a throughput switch as well.
     */
    private static final Set<String> INDEPENDENT_OF_UHIS_3190 = Set.of("PreSyncScheduler", "MigrationLaneGuard",
            "FieldPriorityGate", "RabbitMqReliabilityStartupLogger", "OfflineSyncMessageHandler");

    private static List<Class<?>> scanComponents() throws ClassNotFoundException {
        ClassPathScanningCandidateComponentProvider scanner = new ClassPathScanningCandidateComponentProvider(false);
        // The scanner drops a class whose @Conditional does not match. Turn the flag on so the guarded classes
        // are seen too; otherwise this test would only ever inspect the unguarded ones.
        scanner.setEnvironment(new MockEnvironment().withProperty(
                RabbitMqReliabilityProperties.PREFIX + "." + RabbitMqReliabilityProperties.ENABLED_PROPERTY, "true"));
        scanner.addIncludeFilter(new AnnotationTypeFilter(Component.class));
        List<Class<?>> classes = new java.util.ArrayList<>();
        for (BeanDefinition definition : scanner.findCandidateComponents(BASE_PACKAGE)) {
            classes.add(Class.forName(definition.getBeanClassName()));
        }
        return classes;
    }

    private static boolean guarded(Class<?> type) {
        return AnnotatedElementUtils.hasAnnotation(type, ConditionalOnRabbitMqReliability.class);
    }

    private static boolean hasBackgroundEntryPoint(Class<?> type) {
        for (Method method : type.getDeclaredMethods()) {
            if (AnnotatedElementUtils.hasAnnotation(method, Scheduled.class)
                    || AnnotatedElementUtils.hasAnnotation(method, TransactionalEventListener.class)
                    || AnnotatedElementUtils.hasAnnotation(method, EventListener.class)) {
                return true;
            }
        }
        return false;
    }

    @Test
    void everyBeanInTheOutboxAndClaimPackagesIsGuarded() throws ClassNotFoundException {
        Set<String> unguarded = new TreeSet<>();
        for (Class<?> type : scanComponents()) {
            if (UHIS_3190_PACKAGES.stream().anyMatch(type.getPackageName()::startsWith) && !guarded(type)) {
                unguarded.add(type.getSimpleName());
            }
        }
        assertEquals(Set.of(), unguarded, "add @ConditionalOnRabbitMqReliability, or a disabled feature still runs it");
    }

    @Test
    void everyScheduledOrEventDrivenBeanIsGuardedOrKnownToBeIndependent() throws ClassNotFoundException {
        Set<String> unguarded = new TreeSet<>();
        for (Class<?> type : scanComponents()) {
            if (hasBackgroundEntryPoint(type) && !guarded(type)
                    && !INDEPENDENT_OF_UHIS_3190.contains(type.getSimpleName())) {
                unguarded.add(type.getName());
            }
        }
        assertEquals(Set.of(), unguarded, "a background job outside the flag keeps running when the feature is off");
    }

    @Test
    void theScanActuallyFindsTheUhis3190Beans() throws ClassNotFoundException {
        List<String> guardedNames = scanComponents().stream().filter(ReliabilityFlagCoverageTest::guarded)
                .map(Class::getSimpleName).toList();
        assertFalse(guardedNames.isEmpty());
        for (String expected : List.of("OfflineSyncOutboxPublisher", "StuckOfflineSyncSweeper",
                "OfflineSyncOutboxPurge", "OfflineSyncOutboxService", "OfflineSyncPublishMetrics",
                "OfflineSyncProcessingClaim")) {
            assertEquals(true, guardedNames.contains(expected), expected + " must be guarded");
        }
    }

    @Test
    void sharedRabbitInfrastructureAndTheMigrationLaneAreNotGuarded() throws ClassNotFoundException {
        for (Class<?> type : scanComponents()) {
            String name = type.getSimpleName();
            if (name.equals("ProducerService") || name.startsWith("RabbitMQ") || name.equals("MigrationLaneGuard")
                    || name.equals("OfflineSyncMessageHandler")) {
                assertFalse(guarded(type), name + " is shared infrastructure or UHIS-3069 and must not be flag-gated");
            }
        }
    }
}
