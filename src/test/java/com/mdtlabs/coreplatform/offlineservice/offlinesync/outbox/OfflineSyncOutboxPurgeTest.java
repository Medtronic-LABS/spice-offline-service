package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.PlatformTransactionManager;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.scheduler.PreSyncScheduler;

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

class OfflineSyncOutboxPurgeTest {

    @Test
    void deleteSqlTargetsPublishedRowsAndBindsTheCutoff() {
        assertTrue(OfflineSyncOutboxPurge.DELETE_SQL.contains("publish_status = '" + Constants.OUTBOX_PUBLISHED + "'"));
        assertTrue(OfflineSyncOutboxPurge.DELETE_SQL.contains("published_at < ?"));
        assertTrue(OfflineSyncOutboxPurge.DELETE_SQL.contains("LIMIT ?"));
        assertFalse(OfflineSyncOutboxPurge.DELETE_SQL.contains(String.valueOf(
                OfflineSyncOutboxPurge.DEFAULT_PUBLISHED_DAYS)));
        assertFalse(OfflineSyncOutboxPurge.DELETE_SQL.contains("'" + Constants.OUTBOX_PENDING + "'"));
        assertFalse(OfflineSyncOutboxPurge.DELETE_SQL.contains("'" + Constants.OUTBOX_FAILED + "'"));
    }

    @Test
    void purgeStopsWhenABatchIsShorterThanTheLimit() {
        AtomicInteger calls = new AtomicInteger();
        int[] deleted = {1000, 1000, 3};
        OfflineSyncOutboxPurge purge = purge(OfflineSyncOutboxPurge.DEFAULT_BATCH_SIZE,
                OfflineSyncOutboxPurge.DEFAULT_MAX_BATCHES);

        assertEquals(2003, purge.purge(cutoff -> deleted[calls.getAndIncrement()]));
        assertEquals(3, calls.get());
    }

    @Test
    void purgeStopsAfterOneShortBatch() {
        AtomicInteger calls = new AtomicInteger();
        OfflineSyncOutboxPurge purge = purge(OfflineSyncOutboxPurge.DEFAULT_BATCH_SIZE,
                OfflineSyncOutboxPurge.DEFAULT_MAX_BATCHES);

        assertEquals(0, purge.purge(cutoff -> {
            calls.incrementAndGet();
            return 0;
        }));
        assertEquals(1, calls.get());
    }

    @Test
    void purgeStopsAtTheBatchCap() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        OfflineSyncOutboxPurge purge = purge(10, 2);

        assertEquals(20, purge.purge(cutoff -> {
            calls.incrementAndGet();
            return 10;
        }));
        assertEquals(2, calls.get());

        SchedulerLock lock = OfflineSyncOutboxPurge.class.getMethod("purgePublished").getAnnotation(SchedulerLock.class);
        Scheduled scheduled = OfflineSyncOutboxPurge.class.getMethod("purgePublished").getAnnotation(Scheduled.class);
        assertEquals("TaskScheduler_offlineSyncOutboxPurge", lock.name());
        assertEquals("${app.outbox.retention.delay-ms:3600000}", scheduled.fixedDelayString());
    }

    /**
     * UHIS-3515: ShedLock throws LockingNotSupportedException on every run of a locked scheduled method that
     * returns a primitive, so the purge never ran in prod. Guard every locked scheduler in the service. The
     * classes are listed because a component scan skips the ones whose @Conditional does not match in a unit test.
     */
    @Test
    void noSchedulerLockMethodReturnsAPrimitiveShedLockCannotLock() {
        List<Class<?>> lockedClasses = List.of(OfflineSyncOutboxPurge.class, StuckOfflineSyncSweeper.class,
                OfflineSyncOutboxPublisher.class, PreSyncScheduler.class);
        List<String> offenders = new ArrayList<>();
        int locked = 0;
        for (Class<?> type : lockedClasses) {
            for (Method method : type.getDeclaredMethods()) {
                if (method.isAnnotationPresent(SchedulerLock.class)) {
                    locked++;
                    if (method.getReturnType().isPrimitive() && method.getReturnType() != void.class) {
                        offenders.add(type.getSimpleName() + "." + method.getName() + " returns "
                                + method.getReturnType());
                    }
                }
            }
        }
        assertEquals(4, locked, "expected one locked method in each listed class");
        assertTrue(offenders.isEmpty(), "ShedLock cannot lock these methods: " + offenders);
    }

    @Test
    void purgePublishedReturnsVoidSoShedLockCanLockIt() throws Exception {
        assertEquals(void.class, OfflineSyncOutboxPurge.class.getMethod("purgePublished").getReturnType());
    }

    private static OfflineSyncOutboxPurge purge(int batchSize, int maxBatches) {
        OfflineSyncOutboxPurge purge = new OfflineSyncOutboxPurge(org.mockito.Mockito.mock(
                PlatformTransactionManager.class));
        ReflectionTestUtils.setField(purge, "publishedDays", OfflineSyncOutboxPurge.DEFAULT_PUBLISHED_DAYS);
        ReflectionTestUtils.setField(purge, "batchSize", batchSize);
        ReflectionTestUtils.setField(purge, "maxBatches", maxBatches);
        return purge;
    }
}
