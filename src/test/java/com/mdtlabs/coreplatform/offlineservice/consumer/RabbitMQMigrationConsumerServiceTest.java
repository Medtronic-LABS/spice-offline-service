package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.util.ClassUtils;

import java.beans.Introspector;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;

/**
 * <p>
 * This class has the test methods for RabbitMQMigrationConsumerService class (UHIS-3069).
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RabbitMQMigrationConsumerServiceTest {

    @InjectMocks
    RabbitMQMigrationConsumerService rabbitMQMigrationConsumerService;

    @Mock
    private OfflineSyncMessageHandler messageHandler;

    @Test
    void acceptDelegatesToHandlerOnTheMigrationLane() {
        Message<String> message = MessageBuilder.withPayload("payload").build();

        rabbitMQMigrationConsumerService.accept(message);

        verify(messageHandler).handle(message, Constants.LANE_MIGRATION);
    }

    @Test
    void migrationConsumerHasItsOwnConcurrencyAndKillSwitch() {
        Properties properties = applicationYaml();
        String binding = "spring.cloud.stream.bindings."
                + Introspector.decapitalize(ClassUtils.getShortName(RabbitMQMigrationConsumerService.class))
                + "-in-0.consumer.";

        assertEquals("${RABBIT_MQ_MIGRATION_CONCURRENCY:2}", properties.getProperty(binding + "concurrency"));
        assertEquals("${MIGRATION_CONSUMER_ENABLED:false}", properties.getProperty(binding + "auto-startup"));
    }

    /**
     * The migration destination and group fall back to the field queue when unset, so a migration
     * consumer that started by default would put its threads on the FIELD queue - 7 instead of 5 -
     * raising the database load UHIS-3069 exists to lower. The lane must therefore be opt-in: an
     * environment that configures nothing has to keep its current behaviour exactly.
     */
    @Test
    void migrationLaneIsOffUntilAnEnvironmentOptsIn() {
        Properties properties = applicationYaml();
        String autoStartup = properties.getProperty("spring.cloud.stream.bindings."
                + Introspector.decapitalize(ClassUtils.getShortName(RabbitMQMigrationConsumerService.class))
                + "-in-0.consumer.auto-startup");

        assertTrue(autoStartup.endsWith(":false}"),
                "migration consumer must default to off, was " + autoStartup);
    }

    /**
     * The migration lane must not declare max-concurrency: its thread count has to be exactly
     * RABBIT_MQ_MIGRATION_CONCURRENCY so the UHIS-3239 field-priority gate is the only thing that
     * changes it at runtime.
     */
    @Test
    void migrationBindingDoesNotEnableDynamicScaling() {
        Properties properties = applicationYaml();
        String migrationBean =
                Introspector.decapitalize(ClassUtils.getShortName(RabbitMQMigrationConsumerService.class));

        assertNull(properties.getProperty(
                "spring.cloud.stream.bindings." + migrationBean + "-in-0.consumer.max-concurrency"));
        assertNull(properties.getProperty(
                "spring.cloud.stream.rabbit.bindings." + migrationBean + "-in-0.consumer.max-concurrency"));
    }

    @Test
    void migrationProducerBindingFallsBackToTheFieldExchange() {
        Properties properties = applicationYaml();

        assertEquals("${RABBIT_MQ_MIGRATION_EXCHANGE_NAME:${RABBIT_MQ_EXCHANGE_NAME}}", properties.getProperty(
                "spring.cloud.stream.bindings.RabbitMQMigrationProducerService-out-0.destination"));
        assertEquals("${RABBIT_MQ_MIGRATION_GROUP:${RABBIT_MQ_GROUP}}", properties.getProperty(
                "spring.cloud.stream.bindings.RabbitMQMigrationProducerService-out-0.producer.required-groups"));
    }

    /**
     * The deviceId belongs to a migration run, not to the build. Shipping one as a default would
     * route whoever sends it off the field queue in every environment the moment the lane is
     * switched on, so each environment has to set its own.
     */
    @Test
    void noMigrationDeviceIdIsBakedIntoTheBuild() {
        assertEquals("${MIGRATION_DEVICE_IDS:}", applicationYaml().getProperty("app.migration-device-ids"));
    }

    private Properties applicationYaml() {
        YamlPropertiesFactoryBean yaml = new YamlPropertiesFactoryBean();
        yaml.setResources(new ClassPathResource("application.yml"));
        Properties properties = yaml.getObject();
        assertNotNull(properties);
        return properties;
    }
}
