package com.mdtlabs.coreplatform.offlineservice;

import java.time.Duration;

import feign.FeignException;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JCircuitBreakerFactory;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JConfigBuilder;
import org.springframework.cloud.client.circuitbreaker.Customizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Default resilience4j circuit-breaker settings applied to every declarative {@code @FeignClient}
 * call - spring-cloud-openfeign wraps each one automatically once {@code feign.circuitbreaker.enabled}
 * (application.yml) is set - so once a downstream dependency's failure rate crosses the configured
 * threshold, further calls are short-circuited immediately instead of every /fetch-synced-data request
 * queuing up behind the same broken dependency until its own Feign timeout expires.
 *
 * <p>This factory-level customizer lives in the main application context, as does {@link FeignConfig}
 * (it is a {@code @Configuration} in the component-scanned root package, so its beans - including
 * the retryer - apply to every {@code @FeignClient}, not just the ones that name it).
 * spring-cloud-openfeign's circuit breaker wiring only picks up {@link Customizer} beans declared
 * in the main context.
 *
 * <p>4xx responses ({@link FeignException.FeignClientException}) are ignored by the breaker: they are
 * business/validation errors (400, 404, ...) that say nothing about downstream health, and breakers
 * are per Feign method and shared across all users, so counting them would let one user's bad
 * requests open the breaker for everyone.
 *
 * <p>{@code spring.cloud.circuitbreaker.resilience4j.disable-thread-pool=true} (application.yml) keeps
 * every breaker-wrapped call synchronous on the calling thread - required so {@link FeignConfig}'s
 * {@code spiceUserIdHeaderInterceptor}/{@code internalAssertionHeaderInterceptor} still see that
 * thread's {@code ThreadLocal} context; the async/time-limited mode this library defaults to would
 * silently run the call - and those interceptors - on its own internal thread pool instead, dropping
 * both headers.
 */
@Configuration
public class FeignCircuitBreakerConfig {

    @Value("${app.feignCircuitBreaker.failureRateThreshold:50}")
    private float failureRateThreshold;

    @Value("${app.feignCircuitBreaker.slidingWindowSize:20}")
    private int slidingWindowSize;

    @Value("${app.feignCircuitBreaker.minimumNumberOfCalls:10}")
    private int minimumNumberOfCalls;

    @Value("${app.feignCircuitBreaker.waitDurationInOpenStateSeconds:30}")
    private long waitDurationInOpenStateSeconds;

    @Value("${app.feignCircuitBreaker.permittedCallsInHalfOpenState:5}")
    private int permittedCallsInHalfOpenState;

    /**
     * Applies the same circuit-breaker configuration to every Feign client id, since none of
     * spice-service/cql-service/admin-service currently need dependency-specific thresholds.
     *
     * @return Customizer object
     */
    @Bean
    public Customizer<Resilience4JCircuitBreakerFactory> defaultFeignCircuitBreakerCustomizer() {
        CircuitBreakerConfig circuitBreakerConfig = CircuitBreakerConfig.custom()
                .failureRateThreshold(failureRateThreshold)
                .slidingWindowSize(slidingWindowSize)
                .minimumNumberOfCalls(minimumNumberOfCalls)
                .waitDurationInOpenState(Duration.ofSeconds(waitDurationInOpenStateSeconds))
                .permittedNumberOfCallsInHalfOpenState(permittedCallsInHalfOpenState)
                .ignoreExceptions(FeignException.FeignClientException.class)
                .build();
        return factory -> factory.configureDefault(
                id -> new Resilience4JConfigBuilder(id).circuitBreakerConfig(circuitBreakerConfig).build());
    }
}
