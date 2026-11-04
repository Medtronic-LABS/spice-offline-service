package com.mdtlabs.coreplatform.offlineservice.consumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.cloud.stream.binding.BindingsLifecycleController;
import org.springframework.core.io.ClassPathResource;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * <p>
 * This class has the test methods for MigrationLaneGuard class (UHIS-3069).
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class MigrationLaneGuardTest {

    private static final String FIELD_EXCHANGE = "uhis_exchange";
    private static final String FIELD_GROUP = "uhis_group";
    private static final String MIGRATION_EXCHANGE = "uhis_migration_exchange";
    private static final String MIGRATION_GROUP = "uhis_migration_group";

    @InjectMocks
    MigrationLaneGuard migrationLaneGuard;

    @Mock
    private BindingsLifecycleController bindingsLifecycleController;

    private void configure(String migrationExchange, String migrationGroup, boolean enabled) {
        ReflectionTestUtils.setField(migrationLaneGuard, "fieldExchange", FIELD_EXCHANGE);
        ReflectionTestUtils.setField(migrationLaneGuard, "fieldGroup", FIELD_GROUP);
        ReflectionTestUtils.setField(migrationLaneGuard, "migrationExchange", migrationExchange);
        ReflectionTestUtils.setField(migrationLaneGuard, "migrationGroup", migrationGroup);
        ReflectionTestUtils.setField(migrationLaneGuard, "migrationConsumerEnabled", enabled);
    }

    /**
     * The footgun this guard exists for: MIGRATION_CONSUMER_ENABLED set without the migration
     * exchange and group, so both fall back to the field values and the migration consumer's
     * threads land on the field queue - more database load, not less.
     */
    @Test
    void stopsTheMigrationConsumerWhenItWouldReadTheFieldQueue() {
        configure(FIELD_EXCHANGE, FIELD_GROUP, true);

        migrationLaneGuard.verifyMigrationLaneHasItsOwnQueue();

        verify(bindingsLifecycleController).stop(MigrationLaneGuard.MIGRATION_BINDING);
    }

    @Test
    void leavesTheMigrationConsumerRunningWhenItHasItsOwnQueue() {
        configure(MIGRATION_EXCHANGE, MIGRATION_GROUP, true);

        migrationLaneGuard.verifyMigrationLaneHasItsOwnQueue();

        verify(bindingsLifecycleController, never()).stop(MigrationLaneGuard.MIGRATION_BINDING);
    }

    /**
     * Reachable by setting only RABBIT_MQ_MIGRATION_GROUP. The binder declares a second queue, but
     * binds it to the field exchange with routing key {@code #} like every other group, and a topic
     * exchange copies each message to every bound queue. Both consumers would then receive all
     * field and all migration traffic, processing every record twice - worse than sharing one
     * queue, and just as invisible, since the RabbitMQ UI shows two healthy queues.
     *
     * <p>Confirmed on a local broker: with two groups bound to one exchange, a single published
     * message was delivered to both queues.
     */
    @Test
    void stopsTheMigrationConsumerWhenOnlyTheGroupDiffers() {
        configure(FIELD_EXCHANGE, MIGRATION_GROUP, true);

        migrationLaneGuard.verifyMigrationLaneHasItsOwnQueue();

        verify(bindingsLifecycleController).stop(MigrationLaneGuard.MIGRATION_BINDING);
    }

    /**
     * Its own exchange is enough. The group name may be reused, because the queue is named
     * {@code exchange.group} and nothing else is bound to that exchange.
     */
    @Test
    void acceptsItsOwnExchangeEvenWhenTheGroupNameIsReused() {
        configure(MIGRATION_EXCHANGE, FIELD_GROUP, true);

        migrationLaneGuard.verifyMigrationLaneHasItsOwnQueue();

        verify(bindingsLifecycleController, never()).stop(MigrationLaneGuard.MIGRATION_BINDING);
    }

    @Test
    void doesNothingWhenTheLaneIsNotEnabled() {
        configure(FIELD_EXCHANGE, FIELD_GROUP, false);

        migrationLaneGuard.verifyMigrationLaneHasItsOwnQueue();

        verifyNoInteractions(bindingsLifecycleController);
    }

    /**
     * The guard reads the effective binding values straight out of the binding keys, so those keys
     * have to be the ones application.yml actually declares.
     */
    @Test
    void guardWatchesTheBindingTheBinderActuallyCreates() {
        YamlPropertiesFactoryBean yaml = new YamlPropertiesFactoryBean();
        yaml.setResources(new ClassPathResource("application.yml"));
        Properties properties = yaml.getObject();
        assertNotNull(properties);

        assertEquals("rabbitMQMigrationConsumerService-in-0", MigrationLaneGuard.MIGRATION_BINDING);
        assertNotNull(properties.getProperty(
                "spring.cloud.stream.bindings." + MigrationLaneGuard.MIGRATION_BINDING + ".destination"));
        assertNotNull(properties.getProperty(
                "spring.cloud.stream.bindings." + MigrationLaneGuard.MIGRATION_BINDING + ".group"));
        assertNotNull(properties.getProperty(
                "spring.cloud.stream.bindings.rabbitMQConsumerService-in-0.destination"));
        assertNotNull(properties.getProperty(
                "spring.cloud.stream.bindings.rabbitMQConsumerService-in-0.group"));
    }
}
