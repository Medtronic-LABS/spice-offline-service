package com.mdtlabs.coreplatform.offlineservice;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;

/**
 * Guards the placement and pairing of the RabbitMQ settings in {@code application.yml} that
 * UHIS-3190 (outbox, publisher confirms, recovery) and UHIS-3069 (migration lane) depend on.
 *
 * <p>The Rabbit binder reads its binder-specific settings only from
 * {@code spring.cloud.stream.rabbit.bindings.*}. A setting at any other path is silently ignored, so
 * none of these can be caught by the application starting.
 */
class OfflineSyncConfigTest {

    private static final String FIELD_PRODUCER = "RabbitMQProducerService-out-0";

    private static final String MIGRATION_PRODUCER = "RabbitMQMigrationProducerService-out-0";

    private static final String FIELD_CONSUMER = "rabbitMQConsumerService-in-0";

    private static final String MIGRATION_CONSUMER = "rabbitMQMigrationConsumerService-in-0";

    private static final String STREAM_BINDINGS = "spring.cloud.stream.bindings.";

    private static final String BINDER_BINDINGS = "spring.cloud.stream.rabbit.bindings.";

    private static final String MISPLACED_BINDER_BINDINGS = "spring.cloud.rabbit.bindings.";

    private static Properties properties;

    @BeforeAll
    static void loadApplicationYaml() {
        YamlPropertiesFactoryBean yaml = new YamlPropertiesFactoryBean();
        yaml.setResources(new ClassPathResource("application.yml"));
        properties = yaml.getObject();
        assertNotNull(properties);
    }

    @Test
    void bothProducerBindingsAskTheBinderForTheConfirmHeader() {
        for (String binding : List.of(FIELD_PRODUCER, MIGRATION_PRODUCER)) {
            assertEquals("true", properties.getProperty(BINDER_BINDINGS + binding + ".producer.use-confirm-header"),
                    binding + " must set use-confirm-header at the path the binder reads, so the confirm"
                            + " correlation is explicit and identical on both lanes");
        }
    }

    @Test
    void nothingExceptTheDeliberatelyUnmovedMaxConcurrencyIsAtTheIgnoredPath() {
        List<String> misplaced = properties.stringPropertyNames().stream()
                .filter(name -> name.startsWith(MISPLACED_BINDER_BINDINGS))
                .sorted()
                .toList();

        assertEquals(List.of(MISPLACED_BINDER_BINDINGS + FIELD_CONSUMER + ".consumer.max-concurrency"), misplaced,
                "binder settings at spring.cloud.rabbit.* are ignored; put them under"
                        + " spring.cloud.stream.rabbit.*");
    }

    @Test
    void bothConsumersRecoverAfterABrokerRestart() {
        for (String binding : List.of(FIELD_CONSUMER, MIGRATION_CONSUMER)) {
            assertEquals("false", properties.getProperty(BINDER_BINDINGS + binding + ".consumer.missing-queues-fatal"));
            assertEquals("${RABBIT_MQ_RECOVERY_INTERVAL:5000}",
                    properties.getProperty(BINDER_BINDINGS + binding + ".consumer.recovery-interval"));
        }
    }

    @Test
    void eachLaneProducerWritesToTheQueueItsConsumerReads() {
        assertEquals(properties.getProperty(STREAM_BINDINGS + FIELD_CONSUMER + ".destination"),
                properties.getProperty(STREAM_BINDINGS + FIELD_PRODUCER + ".destination"));
        assertEquals(properties.getProperty(STREAM_BINDINGS + FIELD_CONSUMER + ".group"),
                properties.getProperty(STREAM_BINDINGS + FIELD_PRODUCER + ".producer.required-groups"));
        assertEquals(properties.getProperty(STREAM_BINDINGS + MIGRATION_CONSUMER + ".destination"),
                properties.getProperty(STREAM_BINDINGS + MIGRATION_PRODUCER + ".destination"));
        assertEquals(properties.getProperty(STREAM_BINDINGS + MIGRATION_CONSUMER + ".group"),
                properties.getProperty(STREAM_BINDINGS + MIGRATION_PRODUCER + ".producer.required-groups"));
    }

    @Test
    void producerChannelDefaultsNameARealBinding() {
        assertEquals("${RABBIT_MIGRATION_PRODUCER_CHANNEL:" + MIGRATION_PRODUCER + "}",
                properties.getProperty("app.mq-migration-producer-channnel"));
        assertNotNull(properties.getProperty(STREAM_BINDINGS + MIGRATION_PRODUCER + ".destination"));
    }

    @Test
    void migrationConsumerIsOptInAndHasItsOwnConcurrency() {
        assertEquals("${MIGRATION_CONSUMER_ENABLED:false}",
                properties.getProperty(STREAM_BINDINGS + MIGRATION_CONSUMER + ".consumer.auto-startup"));
        assertEquals("${RABBIT_MQ_MIGRATION_CONCURRENCY:2}",
                properties.getProperty(STREAM_BINDINGS + MIGRATION_CONSUMER + ".consumer.concurrency"));
        assertEquals("${RABBIT_MQ_CONSUMER_CONCURRENCY:5}",
                properties.getProperty(STREAM_BINDINGS + FIELD_CONSUMER + ".consumer.concurrency"));
        assertNull(properties.getProperty(STREAM_BINDINGS + FIELD_CONSUMER + ".consumer.auto-startup"),
                "the field consumer must not be switched off by the migration kill switch");
    }

    @Test
    void connectionFactoryReportsConfirmsAndReturns() {
        assertEquals("correlated", properties.getProperty("spring.rabbitmq.publisher-confirm-type"));
        assertEquals("true", properties.getProperty("spring.rabbitmq.publisher-returns"));
        assertEquals("true", properties.getProperty("spring.rabbitmq.template.mandatory"));
    }

    /**
     * UHIS-3190 externalisation guard: every operational value under {@code app.outbox.*}, the
     * migration device list and the migration-lane bindings must be an environment placeholder, so it
     * can be changed per deployment without rebuilding the image. The structural switches that make the
     * confirm and recovery mechanism work (use-confirm-header, missing-queues-fatal, publisher-confirm-type,
     * publisher-returns, mandatory) are deliberately not environment-tunable.
     */
    @Test
    void everyUhis3190OperationalValueIsAnEnvironmentPlaceholder() {
        Pattern placeholder = Pattern.compile("^\\$\\{[A-Z][A-Z0-9_]*:.*}$");
        // keySet, not stringPropertyNames(): YAML numbers and booleans are not Strings and would be skipped.
        List<String> hardcoded = properties.keySet().stream()
                .map(String::valueOf)
                .filter(name -> name.startsWith("app.outbox.") || name.startsWith("uhis.rabbitmq.reliability.")
                        || name.equals("app.migration-device-ids")
                        || name.equals("app.mq-migration-producer-channnel")
                        || name.startsWith(STREAM_BINDINGS + MIGRATION_CONSUMER + ".")
                        || name.startsWith(STREAM_BINDINGS + MIGRATION_PRODUCER + "."))
                .filter(name -> !name.endsWith(".content-type"))
                .filter(name -> !placeholder.matcher(properties.getProperty(name)).matches())
                .sorted()
                .toList();

        assertEquals(List.of(), hardcoded, "these UHIS-3190/3069 values are hard-coded in application.yml");
    }

    /** Environment variable, application.yml key it feeds, default when unset, value used to prove an override. */
    private record EnvSetting(String variable, String key, String defaultValue, String override) {
    }

    private static final String MIGRATION_CONSUMER_PREFIX = STREAM_BINDINGS + MIGRATION_CONSUMER + ".";

    /**
     * Every UHIS-3190 variable (and the UHIS-3069 lane settings it depends on) as passed to the container
     * by docker-compose. docs/UHIS-3190_ENVIRONMENT_VARIABLES.md is the DevOps copy of this table.
     */
    private static final List<EnvSetting> UHIS_3190_SETTINGS = List.of(
            new EnvSetting("UHIS_3190_RABBITMQ_FEATURE_ENABLED", "uhis.rabbitmq.reliability.enabled", "false",
                    "true"),
            new EnvSetting("OFFLINE_OUTBOX_PUBLISH_DELAY_MS", "app.outbox.publisher.delay-ms", "1000", "1500"),
            new EnvSetting("OFFLINE_OUTBOX_BATCH_SIZE", "app.outbox.publisher.batch-size", "100", "40"),
            new EnvSetting("OFFLINE_OUTBOX_PUBLISH_MAX_BATCHES", "app.outbox.publisher.max-batches", "50", "7"),
            new EnvSetting("OFFLINE_OUTBOX_LEASE_SECONDS", "app.outbox.publisher.lease-seconds", "30", "45"),
            new EnvSetting("OFFLINE_OUTBOX_LOCK_AT_LEAST", "app.outbox.publisher.lock-at-least", "PT1S", "PT2S"),
            new EnvSetting("OFFLINE_OUTBOX_LOCK_AT_MOST", "app.outbox.publisher.lock-at-most", "PT2M", "PT3M"),
            new EnvSetting("OFFLINE_OUTBOX_PUBLISHED_RETENTION_DAYS", "app.outbox.retention.published-days", "7", "3"),
            new EnvSetting("OFFLINE_OUTBOX_PURGE_DELAY_MS", "app.outbox.retention.delay-ms", "3600000", "1800000"),
            new EnvSetting("OFFLINE_OUTBOX_PURGE_BATCH_SIZE", "app.outbox.retention.batch-size", "1000", "500"),
            new EnvSetting("OFFLINE_OUTBOX_PURGE_MAX_BATCHES", "app.outbox.retention.max-batches", "20", "9"),
            new EnvSetting("OFFLINE_OUTBOX_PURGE_LOCK_AT_LEAST", "app.outbox.retention.lock-at-least", "PT30S", "PT40S"),
            new EnvSetting("OFFLINE_OUTBOX_PURGE_LOCK_AT_MOST", "app.outbox.retention.lock-at-most", "PT5M", "PT6M"),
            new EnvSetting("OFFLINE_OUTBOX_INITIAL_BACKOFF_MS", "app.outbox.initial-backoff-ms", "1000", "2000"),
            new EnvSetting("OFFLINE_OUTBOX_MAX_BACKOFF_MS", "app.outbox.max-backoff-ms", "60000", "90000"),
            new EnvSetting("OFFLINE_OUTBOX_MAX_NACK_ATTEMPTS", "app.outbox.max-nack-attempts", "8", "9"),
            new EnvSetting("OFFLINE_OUTBOX_CONFIRM_TIMEOUT_MS", "app.outbox.confirm-timeout-ms", "5000", "6000"),
            new EnvSetting("RABBIT_MQ_CONNECTION_TIMEOUT", "spring.rabbitmq.connection-timeout", "5000", "6000"),
            new EnvSetting("RABBIT_MQ_RECOVERY_INTERVAL",
                    BINDER_BINDINGS + MIGRATION_CONSUMER + ".consumer.recovery-interval", "5000", "7000"),
            new EnvSetting("OFFLINE_OUTBOX_CONSUMER_CLAIM_ENABLED", "app.outbox.consumer-claim-enabled", "true",
                    "false"),
            new EnvSetting("OFFLINE_SYNC_PROCESSING_LEASE_MINUTES", "app.outbox.processing.lease-minutes", "8", "9"),
            new EnvSetting("OFFLINE_SYNC_PROCESSING_RENEW_SECONDS", "app.outbox.processing.renew-seconds", "60", "50"),
            new EnvSetting("OFFLINE_CONSUMER_MAX_RETRIES", "app.outbox.consumer-max-retries", "3", "2"),
            new EnvSetting("OFFLINE_SWEEPER_DELAY_MS", "app.outbox.sweeper.delay-ms", "60000", "45000"),
            new EnvSetting("OFFLINE_SWEEPER_STUCK_MINUTES", "app.outbox.sweeper.stuck-minutes", "10", "11"),
            new EnvSetting("OFFLINE_SWEEPER_MIGRATION_STUCK_MINUTES", "app.outbox.sweeper.migration-stuck-minutes",
                    "60", "70"),
            new EnvSetting("OFFLINE_SWEEPER_BATCH_SIZE", "app.outbox.sweeper.batch-size", "50", "25"),
            new EnvSetting("OFFLINE_SWEEPER_MAX_RECOVERIES", "app.outbox.sweeper.max-recoveries", "5", "4"),
            new EnvSetting("OFFLINE_SWEEPER_LOCK_AT_LEAST", "app.outbox.sweeper.lock-at-least", "PT5S", "PT6S"),
            new EnvSetting("OFFLINE_SWEEPER_LOCK_AT_MOST", "app.outbox.sweeper.lock-at-most", "PT5M", "PT7M"),
            new EnvSetting("OFFLINE_OUTBOX_METRICS_REFRESH_MS", "app.outbox.metrics.refresh-ms", "15000", "20000"),
            new EnvSetting("OFFLINE_OUTBOX_METRICS_STUCK_MINUTES", "app.outbox.metrics.stuck-minutes", "15", "16"),
            new EnvSetting("MIGRATION_DEVICE_IDS", "app.migration-device-ids", "", "device-a,device-b"),
            new EnvSetting("RABBIT_MIGRATION_PRODUCER_CHANNEL", "app.mq-migration-producer-channnel",
                    MIGRATION_PRODUCER, "OtherChannel-out-0"),
            new EnvSetting("MIGRATION_CONSUMER_ENABLED", MIGRATION_CONSUMER_PREFIX + "consumer.auto-startup",
                    "false", "true"),
            new EnvSetting("RABBIT_MQ_MIGRATION_CONCURRENCY", MIGRATION_CONSUMER_PREFIX + "consumer.concurrency",
                    "2", "3"));

    private static StandardEnvironment environmentWith(Map<String, Object> environmentVariables) {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        environment.getPropertySources().remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        environment.getPropertySources().addLast(new MapPropertySource("environmentVariables",
                environmentVariables));
        return environment;
    }

    private static String resolve(StandardEnvironment environment, String key) {
        String raw = properties.getProperty(key);
        assertNotNull(raw, key + " is missing from application.yml");
        return environment.resolveRequiredPlaceholders(raw);
    }

    @Test
    void unsetUhis3190VariablesResolveToTheVerifiedDefaults() {
        StandardEnvironment noEnvironment = environmentWith(Map.of(
                "RABBIT_MQ_EXCHANGE_NAME", "field-exchange", "RABBIT_MQ_GROUP", "field-group"));

        for (EnvSetting setting : UHIS_3190_SETTINGS) {
            assertEquals(setting.defaultValue(), resolve(noEnvironment, setting.key()),
                    setting.variable() + " default for " + setting.key());
        }
    }

    @Test
    void everyUhis3190VariableReachesTheKeyItIsDocumentedFor() {
        Map<String, Object> variables = new HashMap<>();
        UHIS_3190_SETTINGS.forEach(setting -> variables.put(setting.variable(), setting.override()));
        StandardEnvironment configured = environmentWith(variables);

        for (EnvSetting setting : UHIS_3190_SETTINGS) {
            assertEquals(setting.override(), resolve(configured, setting.key()),
                    setting.variable() + " must drive " + setting.key());
        }
        assertEquals(UHIS_3190_SETTINGS.size(), UHIS_3190_SETTINGS.stream().map(EnvSetting::variable)
                .distinct().count(), "a variable is listed twice");
    }

    @Test
    void consumerRetryLimitIsConfigurableAndDefaultsToThree() {
        assertEquals("${OFFLINE_CONSUMER_MAX_RETRIES:3}", properties.getProperty("app.outbox.consumer-max-retries"));
    }

    @Test
    void outboxAndSweeperSchedulesAndLocksAreConfigured() {
        for (String key : List.of(
                "app.outbox.publisher.delay-ms", "app.outbox.publisher.lock-at-least",
                "app.outbox.publisher.lock-at-most", "app.outbox.sweeper.delay-ms",
                "app.outbox.sweeper.stuck-minutes", "app.outbox.sweeper.max-recoveries",
                "app.outbox.sweeper.lock-at-least", "app.outbox.sweeper.lock-at-most",
                "app.outbox.initial-backoff-ms", "app.outbox.max-backoff-ms", "app.outbox.max-nack-attempts",
                "app.outbox.confirm-timeout-ms")) {
            assertNotNull(properties.getProperty(key), key + " must be configured");
        }
    }
}
