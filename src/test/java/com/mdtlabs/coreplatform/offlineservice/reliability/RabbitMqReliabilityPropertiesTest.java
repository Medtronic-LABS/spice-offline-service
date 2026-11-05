package com.mdtlabs.coreplatform.offlineservice.reliability;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

/** The flag binds from {@code uhis.rabbitmq.reliability.enabled} and is off unless set. */
class RabbitMqReliabilityPropertiesTest {

    private static RabbitMqReliabilityProperties bind(Map<String, String> source) {
        return new Binder(new MapConfigurationPropertySource(source))
                .bind(RabbitMqReliabilityProperties.PREFIX, RabbitMqReliabilityProperties.class)
                .orElseGet(RabbitMqReliabilityProperties::new);
    }

    @Test
    void isOffWhenNothingIsConfigured() {
        assertFalse(bind(Map.of()).isEnabled());
        assertFalse(new RabbitMqReliabilityProperties().isEnabled());
    }

    @Test
    void isOnWhenEnabledIsTrue() {
        assertTrue(bind(Map.of("uhis.rabbitmq.reliability.enabled", "true")).isEnabled());
    }

    @Test
    void isOffWhenEnabledIsFalse() {
        assertFalse(bind(Map.of("uhis.rabbitmq.reliability.enabled", "false")).isEnabled());
    }

    @Test
    void setterTogglesTheFlag() {
        RabbitMqReliabilityProperties properties = new RabbitMqReliabilityProperties();
        properties.setEnabled(true);
        assertTrue(properties.isEnabled());
    }
}
