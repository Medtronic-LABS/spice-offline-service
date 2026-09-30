package com.mdtlabs.coreplatform.offlineservice;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;
import java.util.function.Supplier;

import feign.FeignException;
import feign.Request;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.timelimiter.TimeLimiterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JCircuitBreakerFactory;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JConfigBuilder;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JConfigurationProperties;
import org.springframework.cloud.client.circuitbreaker.CircuitBreaker;
import org.springframework.cloud.client.circuitbreaker.NoFallbackAvailableException;
import org.springframework.test.util.ReflectionTestUtils;

import com.mdtlabs.coreplatform.offlineservice.FeignCircuitBreakerCauseUnwrapper.CauseUnwrappingCircuitBreaker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FeignCircuitBreakerCauseUnwrapperTest {

    @Test
    void leavesUnrelatedBeansAlone() {
        FeignCircuitBreakerCauseUnwrapper unwrapper = new FeignCircuitBreakerCauseUnwrapper();
        Object bean = new Object();

        assertSame(bean, unwrapper.postProcessAfterInitialization(bean, "other"));
    }

    @Test
    void rethrowsTheSpiceErrorInsteadOfNoFallbackAvailable() {
        Resilience4JCircuitBreakerFactory factory = factory();
        try {
            CircuitBreaker raw = factory.create("spice-service");
            Object proxied = new FeignCircuitBreakerCauseUnwrapper()
                    .postProcessAfterInitialization(factory, "resilience4jCircuitBreakerFactory");
            CircuitBreaker unwrapped = ((Resilience4JCircuitBreakerFactory) proxied).create("spice-service");
            FeignException.BadRequest spiceError = spiceError();

            assertInstanceOf(CauseUnwrappingCircuitBreaker.class, unwrapped);
            FeignException.BadRequest thrown = assertThrows(FeignException.BadRequest.class,
                    () -> unwrapped.run(() -> {
                        throw spiceError;
                    }));
            assertSame(spiceError, thrown);
            assertEquals("{\"message\":\"member missing\"}", thrown.contentUTF8());

            NoFallbackAvailableException stillWrapped = assertThrows(NoFallbackAvailableException.class,
                    () -> raw.run(() -> {
                        throw spiceError;
                    }));
            assertSame(spiceError, stillWrapped.getCause());
        } finally {
            shutdown(factory);
        }
    }

    @Test
    void rethrowsTheOpenBreakerError() {
        Resilience4JCircuitBreakerFactory factory = factory();
        factory.configureDefault(id -> new Resilience4JConfigBuilder(id)
                .circuitBreakerConfig(CircuitBreakerConfig.custom()
                        .failureRateThreshold(50)
                        .slidingWindowSize(4)
                        .minimumNumberOfCalls(2)
                        .build())
                .build());
        try {
            CircuitBreaker breaker = new CauseUnwrappingCircuitBreaker(factory.create("spice-service"));
            assertThrows(IllegalStateException.class, () -> breaker.run(() -> {
                throw new IllegalStateException("down");
            }));
            assertThrows(IllegalStateException.class, () -> breaker.run(() -> {
                throw new IllegalStateException("down");
            }));

            assertThrows(CallNotPermittedException.class, () -> breaker.run(() -> "should-not-run"));
        } finally {
            shutdown(factory);
        }
    }

    @Test
    void wrapsACheckedCauseAndRethrowsAnError() {
        Exception checked = new Exception("checked");
        CauseUnwrappingCircuitBreaker checkedBreaker = new CauseUnwrappingCircuitBreaker(fallbackBreaker(checked));
        IllegalStateException wrapped = assertThrows(IllegalStateException.class, () -> checkedBreaker.run(() -> "ok"));
        assertSame(checked, wrapped.getCause());

        AssertionError failure = new AssertionError("boom");
        CauseUnwrappingCircuitBreaker errorBreaker = new CauseUnwrappingCircuitBreaker(fallbackBreaker(failure));
        assertSame(failure, assertThrows(AssertionError.class, () -> errorBreaker.run(() -> "ok")));

        CauseUnwrappingCircuitBreaker emptyBreaker = new CauseUnwrappingCircuitBreaker(fallbackBreaker(null));
        assertInstanceOf(NoFallbackAvailableException.class,
                assertThrows(NoFallbackAvailableException.class, () -> emptyBreaker.run(() -> "ok")));
    }

    private static CircuitBreaker fallbackBreaker(Throwable cause) {
        return new CircuitBreaker() {
            @Override
            public <T> T run(Supplier<T> toRun, Function<Throwable, T> fallback) {
                return fallback.apply(cause);
            }
        };
    }

    private static Resilience4JCircuitBreakerFactory factory() {
        Resilience4JConfigurationProperties properties = new Resilience4JConfigurationProperties();
        properties.setDisableThreadPool(true);
        return new Resilience4JCircuitBreakerFactory(
                CircuitBreakerRegistry.ofDefaults(), TimeLimiterRegistry.ofDefaults(), null, properties);
    }

    private static FeignException.BadRequest spiceError() {
        Request request = Request.create(Request.HttpMethod.POST, "http://spice-service/household/create",
                Map.of(), new byte[0], StandardCharsets.UTF_8, null);
        return new FeignException.BadRequest("bad request", request,
                "{\"message\":\"member missing\"}".getBytes(StandardCharsets.UTF_8), Map.of());
    }

    private static void shutdown(Resilience4JCircuitBreakerFactory factory) {
        ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(factory, "executorService");
        if (pool != null) {
            pool.shutdownNow();
        }
    }
}
