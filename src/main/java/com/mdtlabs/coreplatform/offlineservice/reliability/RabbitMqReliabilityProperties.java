package com.mdtlabs.coreplatform.offlineservice.reliability;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * The single UHIS-3190 feature flag, bound from {@code uhis.rabbitmq.reliability.enabled}
 * ({@code UHIS_3190_RABBITMQ_FEATURE_ENABLED}). Nothing else reads that variable.
 *
 * <p>Two mechanisms consume it, both through this one property:
 * <ul>
 * <li>{@link ConditionalOnRabbitMqReliability} keeps every UHIS-3190 bean - and with it every scheduled
 * job - out of the context when the flag is off.</li>
 * <li>Always-present classes ({@code OfflineSyncServiceImpl}, {@code FailedSyncServiceImpl}) ask
 * {@link #isEnabled()} to choose between the outbox workflow and the original direct publish.</li>
 * </ul>
 * The flag is read once at startup. Changing it needs a restart.
 */
@Component
@ConfigurationProperties(prefix = RabbitMqReliabilityProperties.PREFIX)
public class RabbitMqReliabilityProperties {

    /** Property prefix, shared with {@link ConditionalOnRabbitMqReliability}. */
    public static final String PREFIX = "uhis.rabbitmq.reliability";

    /** Property name under {@link #PREFIX}, shared with {@link ConditionalOnRabbitMqReliability}. */
    public static final String ENABLED_PROPERTY = "enabled";

    /** Off by default: an environment that has not opted in keeps the original publishing path. */
    private boolean enabled;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }
}
