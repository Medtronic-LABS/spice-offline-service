package com.mdtlabs.coreplatform.offlineservice;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.AsyncSpiceUserContextHolder;

/**
 * Shared, bounded thread pool for the /offline-sync/fetch-synced-data downstream Feign fan-out.
 * <p>
 * OfflineSyncServiceImpl.fetchSyncedData previously created a fresh
 * {@code Executors.newFixedThreadPool(6|10)} on every request. Under concurrent load the JVM's
 * total thread count scaled with the number of in-flight requests instead of being bounded by
 * anything (10 concurrent requests -> 60-100 new OS threads), which is what drove the observed
 * thread-count growth under k6 load testing. A single shared, fixed-size pool caps total fan-out
 * threads regardless of how many requests are in flight at once; once the pool is busy, excess
 * work queues instead of spawning more threads.
 */
@Configuration
public class OfflineSyncExecutorConfig {

    @Value("${app.offlineSync.fetchExecutor.poolSize:30}")
    private int poolSize;

    @Bean(destroyMethod = "shutdown")
    public ExecutorService offlineSyncFetchExecutor() {
        return new SpiceUserPropagatingExecutor(poolSize);
    }

    /**
     * Fixed-size pool (same shape as {@code Executors.newFixedThreadPool}) that copies the submitting
     * thread's {@link AsyncSpiceUserContextHolder} value onto the worker for the duration of each
     * task, so the {@code X-Spice-User-Id} header set by {@code FeignConfig} still reaches
     * fhir-mapper if a job path ever calls the fan-out with that holder set. The worker's previous
     * value is restored afterwards. The same is done for the SLF4J MDC (UHIS-3151), so the fan-out's
     * logs and Feign calls keep the request's traceId, userId and tenantId.
     */
    static final class SpiceUserPropagatingExecutor extends ThreadPoolExecutor {

        SpiceUserPropagatingExecutor(int poolSize) {
            super(poolSize, poolSize, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        }

        @Override
        public void execute(Runnable command) {
            Long spiceUserId = AsyncSpiceUserContextHolder.get();
            // UHIS-3151: the log context (traceId, userId, tenantId) must reach the worker too, otherwise the
            // Feign calls made from these threads carry no X-Request-Id and their log lines have no traceId.
            Map<String, String> callerMdc = MDC.getCopyOfContextMap();
            super.execute(() -> {
                Long previous = AsyncSpiceUserContextHolder.get();
                Map<String, String> previousMdc = MDC.getCopyOfContextMap();
                AsyncSpiceUserContextHolder.set(spiceUserId);
                if (callerMdc == null) {
                    MDC.clear();
                } else {
                    MDC.setContextMap(callerMdc);
                }
                try {
                    command.run();
                } finally {
                    if (previous == null) {
                        AsyncSpiceUserContextHolder.clear();
                    } else {
                        AsyncSpiceUserContextHolder.set(previous);
                    }
                    if (previousMdc == null) {
                        MDC.clear();
                    } else {
                        MDC.setContextMap(previousMdc);
                    }
                }
            });
        }
    }
}
