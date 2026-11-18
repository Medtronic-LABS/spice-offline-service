package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveStore.Candidate;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveStore.Cutoffs;

class OfflineSyncArchiveJobTest {

    private static final Instant NOW = Instant.parse("2026-11-12T04:00:00Z");

    /** A store with a fixed list of movable rows per table; records every call in order. */
    private static class FakeStore implements ArchiveStore {
        final List<String> calls = new ArrayList<>();
        final Map<ArchiveTarget, List<Candidate>> rows = new LinkedHashMap<>();
        final List<Cutoffs> seenCutoffs = new ArrayList<>();
        List<String> missingColumns = List.of();
        ArchiveTarget failOn;

        @Override
        public List<String> columnsMissingInArchive(ArchiveTarget target) {
            calls.add("columns:" + target.name());
            return missingColumns;
        }

        @Override
        public List<String> columns(ArchiveTarget target) {
            calls.add("live-columns:" + target.name());
            return List.of("id", "created_at");
        }

        @Override
        public List<Candidate> findCandidates(ArchiveTarget target, long afterId, Cutoffs cutoffs, int limit) {
            calls.add("find:" + target.name() + ":after=" + afterId);
            seenCutoffs.add(cutoffs);
            if (target == failOn) {
                throw new IllegalStateException("boom");
            }
            return rows.getOrDefault(target, List.of()).stream().filter(c -> c.id() > afterId).limit(limit).toList();
        }

        @Override
        public void ensurePartition(ArchiveTarget target, Instant createdAt) {
            calls.add("ensure:" + target.name() + ":" + createdAt.toString().substring(0, 7));
        }

        @Override
        public int move(ArchiveTarget target, List<String> columns, List<Long> ids, Cutoffs cutoffs) {
            calls.add("move:" + target.name() + ":" + ids);
            return ids.size();
        }

        @Override
        public Map<String, Long> countEligible(ArchiveTarget target, Cutoffs cutoffs) {
            calls.add("count:" + target.name());
            return Map.of("Success", 7L);
        }
    }

    private FakeStore store;

    private OfflineSyncArchiveJob job;

    @BeforeEach
    void setUp() {
        store = new FakeStore();
        job = new OfflineSyncArchiveJob(store, Clock.fixed(NOW, ZoneOffset.UTC));
        ReflectionTestUtils.setField(job, "batchSize", 2);
        ReflectionTestUtils.setField(job, "maxBatches", 10);
        ReflectionTestUtils.setField(job, "pauseMs", 0L);
    }

    private static Candidate row(long id, String createdAt) {
        return new Candidate(id, Instant.parse(createdAt));
    }

    private Cutoffs cutoffs() {
        return new Cutoffs(NOW.minus(Duration.ofDays(30)), NOW.minus(Duration.ofDays(90)));
    }

    @Test
    void readsTheColumnListOncePerTableNotOncePerBatch() {
        store.rows.put(ArchiveTarget.OFFLINE_SYNC, List.of(row(1, "2026-03-05T10:00:00Z"), row(2, "2026-03-20T10:00:00Z"),
                row(3, "2026-04-02T10:00:00Z"), row(4, "2026-04-03T10:00:00Z"), row(5, "2026-04-04T10:00:00Z")));

        job.archive(ArchiveTarget.OFFLINE_SYNC, cutoffs());

        assertEquals(1, store.calls.stream().filter(c -> c.startsWith("live-columns:OFFLINE_SYNC")).count());
        assertEquals(3, store.calls.stream().filter(c -> c.startsWith("move:OFFLINE_SYNC")).count());
    }

    @Test
    void movesInBatchesUntilTheLastShortBatchAndAdvancesByIdWithoutRescanning() {
        store.rows.put(ArchiveTarget.OFFLINE_SYNC, List.of(row(1, "2026-03-05T10:00:00Z"), row(2, "2026-03-20T10:00:00Z"),
                row(3, "2026-04-02T10:00:00Z")));

        int moved = job.archive(ArchiveTarget.OFFLINE_SYNC, cutoffs());

        assertEquals(3, moved);
        assertEquals(List.of(
                "columns:OFFLINE_SYNC", "live-columns:OFFLINE_SYNC",
                "find:OFFLINE_SYNC:after=0", "ensure:OFFLINE_SYNC:2026-03", "move:OFFLINE_SYNC:[1, 2]",
                "find:OFFLINE_SYNC:after=2", "ensure:OFFLINE_SYNC:2026-04", "move:OFFLINE_SYNC:[3]"), store.calls);
    }

    @Test
    void createsEachMonthsPartitionOnceAndBeforeTheMove() {
        store.rows.put(ArchiveTarget.OFFLINE_SYNC_LOG, List.of(row(1, "2026-01-31T23:00:00Z"), row(2, "2026-02-01T00:30:00Z")));

        job.archive(ArchiveTarget.OFFLINE_SYNC_LOG, cutoffs());

        int firstEnsure = store.calls.indexOf("ensure:OFFLINE_SYNC_LOG:2026-01");
        int secondEnsure = store.calls.indexOf("ensure:OFFLINE_SYNC_LOG:2026-02");
        int move = store.calls.indexOf("move:OFFLINE_SYNC_LOG:[1, 2]");
        assertTrue(firstEnsure > 0 && secondEnsure > firstEnsure && move > secondEnsure, store.calls.toString());
    }

    @Test
    void stopsAtMaxBatchesSoTheFirstRunIsSpreadOverSeveralNights() {
        List<Candidate> many = new ArrayList<>();
        for (long id = 1; id <= 20; id++) {
            many.add(row(id, "2026-03-05T10:00:00Z"));
        }
        store.rows.put(ArchiveTarget.OFFLINE_SYNC, many);
        ReflectionTestUtils.setField(job, "maxBatches", 3);

        int moved = job.archive(ArchiveTarget.OFFLINE_SYNC, cutoffs());

        assertEquals(6, moved);
        assertEquals(3, store.calls.stream().filter(c -> c.startsWith("move:")).count());
    }

    @Test
    void pausesBetweenFullBatchesAndStillMovesEverything() {
        store.rows.put(ArchiveTarget.OFFLINE_SYNC, List.of(row(1, "2026-03-05T10:00:00Z"), row(2, "2026-03-20T10:00:00Z"),
                row(3, "2026-04-02T10:00:00Z")));
        ReflectionTestUtils.setField(job, "pauseMs", 1L);

        int moved = job.archive(ArchiveTarget.OFFLINE_SYNC, cutoffs());

        assertEquals(3, moved);
    }

    @Test
    void anInterruptDuringThePauseStopsTheRunAndKeepsTheInterruptFlag() {
        store.rows.put(ArchiveTarget.OFFLINE_SYNC, List.of(row(1, "2026-03-05T10:00:00Z"), row(2, "2026-03-20T10:00:00Z"),
                row(3, "2026-04-02T10:00:00Z")));
        ReflectionTestUtils.setField(job, "pauseMs", 60_000L);

        Thread.currentThread().interrupt();
        int moved = job.archive(ArchiveTarget.OFFLINE_SYNC, cutoffs());
        boolean stillInterrupted = Thread.interrupted();

        assertEquals(2, moved);
        assertTrue(stillInterrupted);
        assertEquals(1, store.calls.stream().filter(c -> c.startsWith("find:")).count());
    }

    @Test
    void nothingToMoveDoesNoMoveAndNoPartitionWork() {
        int moved = job.archive(ArchiveTarget.OFFLINE_SYNC, cutoffs());

        assertEquals(0, moved);
        assertEquals(List.of("columns:OFFLINE_SYNC", "live-columns:OFFLINE_SYNC", "find:OFFLINE_SYNC:after=0"), store.calls);
    }

    @Test
    void dryRunOnlyCounts() {
        store.rows.put(ArchiveTarget.OFFLINE_SYNC, List.of(row(1, "2026-03-05T10:00:00Z")));
        ReflectionTestUtils.setField(job, "dryRun", true);

        int moved = job.archive(ArchiveTarget.OFFLINE_SYNC, cutoffs());

        assertEquals(0, moved);
        assertEquals(List.of("columns:OFFLINE_SYNC", "count:OFFLINE_SYNC"), store.calls);
    }

    @Test
    void doesNotRunForATableWhoseArchiveIsMissingAColumn() {
        store.missingColumns = List.of("processing_started_at");
        store.rows.put(ArchiveTarget.OFFLINE_SYNC, List.of(row(1, "2026-03-05T10:00:00Z")));

        int moved = job.archive(ArchiveTarget.OFFLINE_SYNC, cutoffs());

        // Moving would silently drop that column's data.
        assertEquals(0, moved);
        assertEquals(List.of("columns:OFFLINE_SYNC"), store.calls);
    }

    @Test
    void aDailyRunDoesBothTablesWithTheRetentionCutoffsAndOneFailureDoesNotStopTheOther() {
        store.rows.put(ArchiveTarget.OFFLINE_SYNC_LOG, List.of(row(1, "2026-03-05T10:00:00Z")));
        store.failOn = ArchiveTarget.OFFLINE_SYNC;

        job.archive();

        assertTrue(store.calls.contains("move:OFFLINE_SYNC_LOG:[1]"), store.calls.toString());
        assertEquals(cutoffs(), store.seenCutoffs.get(0));
    }
}
