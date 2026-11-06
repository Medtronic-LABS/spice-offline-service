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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

/**
 * <p>
 * This class has the test methods for RabbitMQConsumerService class.
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RabbitMQConsumerServiceTest {

    @InjectMocks
    RabbitMQConsumerService rabbitMQConsumerService;

    @Mock
    private OfflineSyncMessageHandler messageHandler;

    @Test
    void acceptDelegatesToHandlerOnTheFieldLane() {
        Message<String> message = MessageBuilder.withPayload("payload").build();

        rabbitMQConsumerService.accept(message);

        verify(messageHandler).handle(message, Constants.LANE_FIELD);
    }

    /**
     * The gate reads this counter to tell whether field work is waiting (UHIS-3239). It has to be
     * back at zero once the message is done, or the gate would stay throttled for good.
     */
    @Test
    void inFlightCountIsReleasedAfterEachMessage() {
        Message<String> message = MessageBuilder.withPayload("payload").build();
        assertEquals(0, rabbitMQConsumerService.getInFlight());

        rabbitMQConsumerService.accept(message);

        assertEquals(0, rabbitMQConsumerService.getInFlight());
    }

    /**
     * The handler swallows its own exceptions today, but the counter must survive one escaping -
     * a leaked count would throttle migration permanently.
     */
    @Test
    void inFlightCountIsReleasedWhenTheHandlerThrows() {
        Message<String> message = MessageBuilder.withPayload("payload").build();
        doThrow(new RuntimeException("boom")).when(messageHandler).handle(message, Constants.LANE_FIELD);

        assertThrows(RuntimeException.class, () -> rabbitMQConsumerService.accept(message));

        assertEquals(0, rabbitMQConsumerService.getInFlight());
    }

    /**
     * The migration consumer shares the handler but keeps its own bean, so migration work is never
     * counted as field load - otherwise it would throttle itself for being busy.
     */
    @Test
    void migrationWorkIsNotCountedAsFieldLoad() {
        RabbitMQMigrationConsumerService migrationConsumer = new RabbitMQMigrationConsumerService(messageHandler);

        migrationConsumer.accept(MessageBuilder.withPayload("payload").build());

        assertEquals(0, rabbitMQConsumerService.getInFlight());
    }

    /**
     * Guards UHIS-2569: each consumer binding in application.yml must be keyed by its bean name,
     * otherwise its destination/group are ignored and the consumer binds to an anonymous queue
     * instead of the sync queue. Covers both lanes added by UHIS-3069.
     */
    @Test
    void consumerBindingConfigMatchesBeanName() {
        YamlPropertiesFactoryBean yaml = new YamlPropertiesFactoryBean();
        yaml.setResources(new ClassPathResource("application.yml"));
        Properties properties = yaml.getObject();
        assertNotNull(properties);

        String fieldBean = Introspector.decapitalize(ClassUtils.getShortName(RabbitMQConsumerService.class));
        String migrationBean =
                Introspector.decapitalize(ClassUtils.getShortName(RabbitMQMigrationConsumerService.class));
        String definition = properties.getProperty("spring.cloud.function.definition");

        assertTrue(definition.contains(fieldBean), "function definition must declare " + fieldBean);
        assertTrue(definition.contains(migrationBean), "function definition must declare " + migrationBean);

        assertEquals("${RABBIT_MQ_EXCHANGE_NAME}", properties.getProperty(
                "spring.cloud.stream.bindings." + fieldBean + "-in-0.destination"));
        assertEquals("${RABBIT_MQ_GROUP}", properties.getProperty(
                "spring.cloud.stream.bindings." + fieldBean + "-in-0.group"));

        // A declared group is what makes the binding a durable, named queue rather than an
        // anonymous auto-delete one. Migration falls back to the field values, so an environment
        // that has not configured the migration queue keeps the previous single-lane behaviour.
        assertEquals("${RABBIT_MQ_MIGRATION_EXCHANGE_NAME:${RABBIT_MQ_EXCHANGE_NAME}}", properties.getProperty(
                "spring.cloud.stream.bindings." + migrationBean + "-in-0.destination"));
        assertEquals("${RABBIT_MQ_MIGRATION_GROUP:${RABBIT_MQ_GROUP}}", properties.getProperty(
                "spring.cloud.stream.bindings." + migrationBean + "-in-0.group"));
    }
}
