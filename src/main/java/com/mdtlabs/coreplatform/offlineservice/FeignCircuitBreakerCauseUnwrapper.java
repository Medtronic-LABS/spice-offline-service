package com.mdtlabs.coreplatform.offlineservice;

import java.util.function.Function;
import java.util.function.Supplier;

import org.aopalliance.intercept.MethodInterceptor;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JCircuitBreakerFactory;
import org.springframework.cloud.client.circuitbreaker.CircuitBreaker;
import org.springframework.cloud.client.circuitbreaker.NoFallbackAvailableException;
import org.springframework.stereotype.Component;

/**
 * Puts the original downstream error back on the call.
 *
 * <p>With the circuit breaker on and no fallback, Feign's one-argument {@code run} throws
 * {@link NoFallbackAvailableException} ("No fallback available.") and hides the spice
 * {@code FeignException} on the cause. Status handlers then miss the real HTTP status, and the
 * queue stores that wrapper message instead of spice's body. This wraps every breaker the
 * factory hands out and rethrows the original error.
 */
@Component
public class FeignCircuitBreakerCauseUnwrapper implements BeanPostProcessor {

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        if (!(bean instanceof Resilience4JCircuitBreakerFactory)) {
            return bean;
        }
        ProxyFactory proxyFactory = new ProxyFactory(bean);
        proxyFactory.setProxyTargetClass(true);
        proxyFactory.addAdvice((MethodInterceptor) invocation -> {
            Object result = invocation.proceed();
            if ("create".equals(invocation.getMethod().getName()) && result instanceof CircuitBreaker circuitBreaker) {
                return new CauseUnwrappingCircuitBreaker(circuitBreaker);
            }
            return result;
        });
        return proxyFactory.getProxy();
    }

    /**
     * Rethrows the failure the breaker wrapped, so callers see the spice exception again.
     */
    static final class CauseUnwrappingCircuitBreaker implements CircuitBreaker {

        private final CircuitBreaker delegate;

        CauseUnwrappingCircuitBreaker(CircuitBreaker delegate) {
            this.delegate = delegate;
        }

        @Override
        public <T> T run(Supplier<T> toRun) {
            try {
                return delegate.run(toRun);
            } catch (NoFallbackAvailableException noFallback) {
                throw unwrap(noFallback);
            }
        }

        @Override
        public <T> T run(Supplier<T> toRun, Function<Throwable, T> fallback) {
            return delegate.run(toRun, fallback);
        }

        private static RuntimeException unwrap(NoFallbackAvailableException noFallback) {
            Throwable cause = noFallback.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                return runtimeException;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            if (cause != null) {
                return new IllegalStateException(cause);
            }
            return noFallback;
        }
    }
}
