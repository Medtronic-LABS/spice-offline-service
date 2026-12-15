package com.mdtlabs.coreplatform.offlineservice;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.MDC;
import org.springframework.test.util.ReflectionTestUtils;

import com.mdtlabs.coreplatform.commonservice.common.logger.MdcFilter;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.AsyncSpiceUserContextHolder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * <p>
 * OfflineSyncExecutorConfigTest verifies the shared, bounded executor bean used by
 * OfflineSyncServiceImpl.fetchSyncedData is created and sized as configured, and (UHIS-3151) that the
 * submitting request's log context (MDC) and spice user reach the worker threads and never stay on them.
 * </p>
 */
@ExtendWith(MockitoExtension.class)
class OfflineSyncExecutorConfigTest {

    private static final long WAIT_SECONDS = 5;

    @InjectMocks
    OfflineSyncExecutorConfig offlineSyncExecutorConfig;

    /** What a task saw on the worker thread when it ran. */
    private record Seen(String traceId, String userId, String tenantId, Long spiceUserId) { }

    @AfterEach
    void clearContexts() {
        MDC.clear();
        AsyncSpiceUserContextHolder.clear();
    }

    @Test
    void offlineSyncFetchExecutorIsBoundedAndUsable() {
        ReflectionTestUtils.setField(offlineSyncExecutorConfig, "poolSize", 4);
        ExecutorService executor = offlineSyncExecutorConfig.offlineSyncFetchExecutor();
        try {
            assertNotNull(executor);
            assertFalse(executor.isShutdown());
        } finally {
            executor.shutdown();
        }
    }

    /** A pool with exactly one worker thread, already started, so every task and probe runs on that same thread. */
    private ThreadPoolExecutor singleWorker() throws Exception {
        ReflectionTestUtils.setField(offlineSyncExecutorConfig, "poolSize", 1);
        ThreadPoolExecutor executor = (ThreadPoolExecutor) offlineSyncExecutorConfig.offlineSyncFetchExecutor();
        executor.submit(() -> { }).get(WAIT_SECONDS, TimeUnit.SECONDS);
        return executor;
    }

    /**
     * Runs {@code probe} on the worker thread WITHOUT the executor's wrapper (it is put straight on the queue),
     * so it sees exactly what the thread carries between tasks. The idle core worker takes it from the queue.
     */
    private static void onWorkerBetweenTasks(ThreadPoolExecutor executor, Runnable probe) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        assertTrue(executor.getQueue().offer(() -> {
            try {
                probe.run();
            } finally {
                done.countDown();
            }
        }));
        assertTrue(done.await(WAIT_SECONDS, TimeUnit.SECONDS), "the worker never ran the probe");
    }

    private static Seen snapshot() {
        return new Seen(MDC.get(MdcFilter.TRACE_ID), MDC.get(MdcFilter.USER_ID), MDC.get(MdcFilter.TENANT_ID),
                AsyncSpiceUserContextHolder.get());
    }

    /** UHIS-3151: the fan-out's Feign calls and logs keep the request's traceId, userId and tenantId. */
    @Test
    void executePropagatesMdcToWorkerAndRestoresIt() throws Exception {
        ThreadPoolExecutor executor = singleWorker();
        try {
            // The worker thread has a context of its own, left by something that is not a wrapped task.
            onWorkerBetweenTasks(executor, () -> {
                MDC.put(MdcFilter.TRACE_ID, "worker-own");
                MDC.put("leftover", "x");
            });
            MDC.put(MdcFilter.TRACE_ID, "req-fetch");
            MDC.put(MdcFilter.USER_ID, "42");
            MDC.put(MdcFilter.TENANT_ID, "7");
            AtomicReference<Seen> inTask = new AtomicReference<>();
            AtomicReference<String> leftoverInTask = new AtomicReference<>();

            executor.submit(() -> {
                inTask.set(snapshot());
                leftoverInTask.set(MDC.get("leftover"));
            }).get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertEquals(new Seen("req-fetch", "42", "7", null), inTask.get(), "caller context reaches the worker");
            assertNull(leftoverInTask.get(), "the worker's own leftovers are not mixed into the request's context");

            AtomicReference<String> traceAfter = new AtomicReference<>();
            AtomicReference<String> userAfter = new AtomicReference<>();
            AtomicReference<String> leftoverAfter = new AtomicReference<>();
            onWorkerBetweenTasks(executor, () -> {
                traceAfter.set(MDC.get(MdcFilter.TRACE_ID));
                userAfter.set(MDC.get(MdcFilter.USER_ID));
                leftoverAfter.set(MDC.get("leftover"));
            });
            assertEquals("worker-own", traceAfter.get(), "the worker's previous context is restored");
            assertEquals("x", leftoverAfter.get());
            assertNull(userAfter.get(), "the request's user must not stay on the worker");
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void taskSubmittedWithoutAnMdcSeesNoneAndTheWorkerEndsClean() throws Exception {
        ThreadPoolExecutor executor = singleWorker();
        try {
            onWorkerBetweenTasks(executor, () -> MDC.put(MdcFilter.USER_ID, "stale-user"));
            MDC.clear();
            AtomicReference<Seen> inTask = new AtomicReference<>();

            executor.submit(() -> inTask.set(snapshot())).get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertEquals(new Seen(null, null, null, null), inTask.get(), "a stale user must not leak into a new task");
            AtomicReference<String> userAfter = new AtomicReference<>();
            onWorkerBetweenTasks(executor, () -> userAfter.set(MDC.get(MdcFilter.USER_ID)));
            assertEquals("stale-user", userAfter.get(), "the worker's own previous context is back after the task");
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void contextIsRestoredEvenWhenTheTaskThrows() throws Exception {
        ThreadPoolExecutor executor = singleWorker();
        try {
            onWorkerBetweenTasks(executor, () -> MDC.put(MdcFilter.TRACE_ID, "worker-own"));
            MDC.put(MdcFilter.TRACE_ID, "req-boom");
            MDC.put(MdcFilter.USER_ID, "42");

            Future<?> failing = executor.submit(() -> {
                throw new IllegalStateException("boom");
            });
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> failing.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals("boom", failure.getCause().getMessage());

            AtomicReference<String> traceAfter = new AtomicReference<>();
            AtomicReference<String> userAfter = new AtomicReference<>();
            onWorkerBetweenTasks(executor, () -> {
                traceAfter.set(MDC.get(MdcFilter.TRACE_ID));
                userAfter.set(MDC.get(MdcFilter.USER_ID));
            });
            assertEquals("worker-own", traceAfter.get());
            assertNull(userAfter.get(), "the failed task's context must not stay on the worker");
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void successiveRequestsDoNotSeeEachOthersContext() throws Exception {
        ThreadPoolExecutor executor = singleWorker();
        try {
            for (int i = 0; i < 4; i++) {
                MDC.clear();
                MDC.put(MdcFilter.TRACE_ID, "req-" + i);
                if (i % 2 == 0) {
                    MDC.put(MdcFilter.USER_ID, "user-" + i);
                }
                AtomicReference<Seen> seen = new AtomicReference<>();
                executor.submit(() -> seen.set(snapshot())).get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals("req-" + i, seen.get().traceId());
                assertEquals(i % 2 == 0 ? "user-" + i : null, seen.get().userId(),
                        "request " + i + " must not inherit the previous request's user");
            }
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void spiceUserHolderBehaviourIsUnchanged() throws Exception {
        ThreadPoolExecutor executor = singleWorker();
        try {
            AsyncSpiceUserContextHolder.set(99L);
            AtomicReference<Seen> inTask = new AtomicReference<>();

            executor.submit(() -> inTask.set(snapshot())).get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertEquals(99L, inTask.get().spiceUserId(), "the submitter's spice user reaches the worker");
            AtomicReference<Long> afterTask = new AtomicReference<>();
            onWorkerBetweenTasks(executor, () -> afterTask.set(AsyncSpiceUserContextHolder.get()));
            assertNull(afterTask.get(), "and is cleared from the worker again afterwards");
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void spiceUserHolderStillWorksWhenThereIsNoMdc() throws Exception {
        ThreadPoolExecutor executor = singleWorker();
        try {
            MDC.clear();
            AsyncSpiceUserContextHolder.set(5L);
            AtomicReference<Seen> inTask = new AtomicReference<>();

            executor.submit(() -> inTask.set(snapshot())).get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertEquals(new Seen(null, null, null, 5L), inTask.get());
        } finally {
            executor.shutdown();
        }
    }
}
