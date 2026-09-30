package com.mdtlabs.coreplatform.offlineservice;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.timelimiter.TimeLimiterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JCircuitBreakerFactory;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JConfigBuilder;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JConfigurationProperties;
import org.springframework.cloud.client.circuitbreaker.CircuitBreaker;
import org.springframework.cloud.client.circuitbreaker.Customizer;
import org.springframework.cloud.client.circuitbreaker.NoFallbackAvailableException;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * <p>
 * FeignCircuitBreakerConfigTest class used to test all possible positive
 * and negative cases for all methods and conditions used in FeignCircuitBreakerConfig class.
 * </p>
 */
class FeignCircuitBreakerConfigTest {

    private final FeignCircuitBreakerConfig feignCircuitBreakerConfig = new FeignCircuitBreakerConfig();

    @Test
    void defaultFeignCircuitBreakerCustomizer_appliesConfiguredThresholdsToEveryFeignClientId() {
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "failureRateThreshold", 40f);
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "slidingWindowSize", 15);
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "minimumNumberOfCalls", 8);
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "waitDurationInOpenStateSeconds", 20L);
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "permittedCallsInHalfOpenState", 4);
        Customizer<Resilience4JCircuitBreakerFactory> customizer =
                feignCircuitBreakerConfig.defaultFeignCircuitBreakerCustomizer();
        Resilience4JCircuitBreakerFactory factory = new Resilience4JCircuitBreakerFactory(
                CircuitBreakerRegistry.ofDefaults(), TimeLimiterRegistry.ofDefaults(), null);

        customizer.customize(factory);

        Object defaultConfigurationField = ReflectionTestUtils.getField(factory, "defaultConfiguration");
        @SuppressWarnings("unchecked")
        Function<String, Resilience4JConfigBuilder.Resilience4JCircuitBreakerConfiguration> defaultConfiguration =
                (Function<String, Resilience4JConfigBuilder.Resilience4JCircuitBreakerConfiguration>) defaultConfigurationField;
        CircuitBreakerConfig circuitBreakerConfig = defaultConfiguration.apply("spice-service").getCircuitBreakerConfig();

        assertEquals(40f, circuitBreakerConfig.getFailureRateThreshold());
        assertEquals(15, circuitBreakerConfig.getSlidingWindowSize());
        assertEquals(8, circuitBreakerConfig.getMinimumNumberOfCalls());
        assertEquals(4, circuitBreakerConfig.getPermittedNumberOfCallsInHalfOpenState());
        assertEquals(Duration.ofSeconds(20).toMillis(),
                circuitBreakerConfig.getWaitIntervalFunctionInOpenState().apply(1));
    }

    @Test
    void defaultFeignCircuitBreakerCustomizer_runsOnTheCallingThreadAndOpensAfterTheFailureThreshold() {
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "failureRateThreshold", 50f);
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "slidingWindowSize", 4);
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "minimumNumberOfCalls", 2);
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "waitDurationInOpenStateSeconds", 60L);
        ReflectionTestUtils.setField(feignCircuitBreakerConfig, "permittedCallsInHalfOpenState", 1);
        Resilience4JConfigurationProperties properties = new Resilience4JConfigurationProperties();
        properties.setDisableThreadPool(true);
        Resilience4JCircuitBreakerFactory factory = new Resilience4JCircuitBreakerFactory(
                CircuitBreakerRegistry.ofDefaults(), TimeLimiterRegistry.ofDefaults(), null, properties);
        feignCircuitBreakerConfig.defaultFeignCircuitBreakerCustomizer().customize(factory);
        try {
            AtomicReference<Thread> ranOn = new AtomicReference<>();
            assertEquals("ok", factory.create("admin-service").run(() -> {
                ranOn.set(Thread.currentThread());
                return "ok";
            }));
            assertSame(Thread.currentThread(), ranOn.get());

            CircuitBreaker spice = factory.create("spice-service");
            AtomicInteger attempts = new AtomicInteger();

            assertThrows(NoFallbackAvailableException.class, () -> spice.run(() -> {
                attempts.incrementAndGet();
                throw new IllegalStateException("down");
            }));
            assertThrows(NoFallbackAvailableException.class, () -> spice.run(() -> {
                attempts.incrementAndGet();
                throw new IllegalStateException("down");
            }));

            NoFallbackAvailableException open = assertThrows(NoFallbackAvailableException.class,
                    () -> spice.run(() -> {
                        attempts.incrementAndGet();
                        return "should-not-run";
                    }));

            assertEquals(2, attempts.get());
            assertTrue(open.getCause() instanceof CallNotPermittedException);
        } finally {
            ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(factory, "executorService");
            if (pool != null) {
                pool.shutdownNow();
            }
        }
    }
}
