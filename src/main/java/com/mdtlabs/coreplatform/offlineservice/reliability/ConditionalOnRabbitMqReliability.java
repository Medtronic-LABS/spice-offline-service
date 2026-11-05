package com.mdtlabs.coreplatform.offlineservice.reliability;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

/**
 * Registers the annotated bean only when the UHIS-3190 RabbitMQ reliability feature is on. A bean that
 * is not registered cannot run its {@code @Scheduled} methods or listen for events, so a disabled
 * feature runs no background job. The property is named once, here, and not re-typed per class.
 *
 * <p>Apply it to every UHIS-3190 bean (outbox, publisher, sweeper, purge, metrics, processing claim).
 * Do not apply it to shared RabbitMQ infrastructure or to the UHIS-3069 migration lane.
 * {@code ReliabilityFlagCoverageTest} fails when a bean in the outbox or claim package lacks it.
 */
@Documented
@Target({ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
@ConditionalOnProperty(prefix = RabbitMqReliabilityProperties.PREFIX, name = RabbitMqReliabilityProperties.ENABLED_PROPERTY,
        havingValue = "true")
public @interface ConditionalOnRabbitMqReliability {
}
