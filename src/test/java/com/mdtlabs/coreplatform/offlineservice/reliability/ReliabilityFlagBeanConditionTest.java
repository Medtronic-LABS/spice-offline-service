package com.mdtlabs.coreplatform.offlineservice.reliability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.annotation.ScheduledAnnotationBeanPostProcessor;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.claim.ProcessingClaimState;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncMetricsSampler;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncOutboxClaimService;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncOutboxInserter;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncOutboxRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncQueueMessageFactory;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;

import jakarta.persistence.EntityManager;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Proves the condition itself: a bean carrying {@link ConditionalOnRabbitMqReliability} exists when
 * {@code uhis.rabbitmq.reliability.enabled=true} and is absent when it is false or unset - and a
 * guarded bean's {@code @Scheduled} job is then never registered.
 */
class ReliabilityFlagBeanConditionTest {

    private static final String ENABLED = "uhis.rabbitmq.reliability.enabled=";

    /** Real UHIS-3190 classes that need only mocks to be constructed. */
    @Configuration
    @EnableConfigurationProperties(RabbitMqReliabilityProperties.class)
    @Import({OfflineSyncOutboxClaimService.class, OfflineSyncQueueMessageFactory.class,
            OfflineSyncMetricsSampler.class, ProcessingClaimState.class,
            OfflineSyncOutboxInserter.class})
    static class RealBeans {
        @Bean
        EntityManager entityManager() {
            return mock(EntityManager.class);
        }

        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }

        @Bean
        PlatformTransactionManager transactionManager() {
            return mock(PlatformTransactionManager.class);
        }

        @Bean
        OfflineSyncOutboxRepository outboxRepository() {
            return mock(OfflineSyncOutboxRepository.class);
        }

        @Bean
        OfflineSyncRepository offlineSyncRepository() {
            return mock(OfflineSyncRepository.class);
        }
    }

    @Component
    @ConditionalOnRabbitMqReliability
    static class GuardedJob {
        static final AtomicInteger RUNS = new AtomicInteger();

        /** Far-future first run, so the test only observes whether the task was registered. */
        @Scheduled(initialDelay = 3_600_000, fixedDelay = 3_600_000)
        void tick() {
            RUNS.incrementAndGet();
        }
    }

    @Configuration
    @EnableScheduling
    @EnableConfigurationProperties(RabbitMqReliabilityProperties.class)
    @Import(GuardedJob.class)
    static class SchedulingBeans {
    }

    private final ApplicationContextRunner realRunner = new ApplicationContextRunner()
            .withUserConfiguration(RealBeans.class);

    private final ApplicationContextRunner schedulingRunner = new ApplicationContextRunner()
            .withUserConfiguration(SchedulingBeans.class);

    @Test
    void realUhis3190BeansAreRegisteredWhenTheFlagIsOn() {
        realRunner.withPropertyValues(ENABLED + "true").run(context -> {
            assertThat(context.getBean(RabbitMqReliabilityProperties.class).isEnabled()).isTrue();
            assertThat(context).hasSingleBean(OfflineSyncOutboxClaimService.class);
            assertThat(context).hasSingleBean(OfflineSyncQueueMessageFactory.class);
            assertThat(context).hasSingleBean(OfflineSyncMetricsSampler.class);
            assertThat(context).hasSingleBean(ProcessingClaimState.class);
            assertThat(context).hasSingleBean(OfflineSyncOutboxInserter.class);
        });
    }

    @Test
    void realUhis3190BeansAreAbsentWhenTheFlagIsOff() {
        realRunner.withPropertyValues(ENABLED + "false").run(context -> {
            assertThat(context.getBean(RabbitMqReliabilityProperties.class).isEnabled()).isFalse();
            assertThat(context).doesNotHaveBean(OfflineSyncOutboxClaimService.class);
            assertThat(context).doesNotHaveBean(OfflineSyncQueueMessageFactory.class);
            assertThat(context).doesNotHaveBean(OfflineSyncMetricsSampler.class);
            assertThat(context).doesNotHaveBean(ProcessingClaimState.class);
            assertThat(context).doesNotHaveBean(OfflineSyncOutboxInserter.class);
        });
    }

    @Test
    void realUhis3190BeansAreAbsentWhenTheFlagIsNotSetAtAll() {
        realRunner.run(context -> {
            assertThat(context.getBean(RabbitMqReliabilityProperties.class).isEnabled()).isFalse();
            assertThat(context).doesNotHaveBean(OfflineSyncOutboxClaimService.class);
            assertThat(context).doesNotHaveBean(ProcessingClaimState.class);
        });
    }

    @Test
    void aGuardedScheduledJobIsRegisteredOnlyWhenTheFlagIsOn() {
        schedulingRunner.withPropertyValues(ENABLED + "true").run(context -> {
            assertThat(context).hasSingleBean(GuardedJob.class);
            assertThat(context.getBean(ScheduledAnnotationBeanPostProcessor.class).getScheduledTasks()).hasSize(1);
        });
    }

    @Test
    void aGuardedScheduledJobIsNeverRegisteredWhenTheFlagIsOff() {
        schedulingRunner.withPropertyValues(ENABLED + "false").run(context -> {
            assertThat(context).doesNotHaveBean(GuardedJob.class);
            assertThat(context.getBean(ScheduledAnnotationBeanPostProcessor.class).getScheduledTasks()).isEmpty();
        });
        schedulingRunner.run(context -> assertThat(
                context.getBean(ScheduledAnnotationBeanPostProcessor.class).getScheduledTasks()).isEmpty());
    }
}
