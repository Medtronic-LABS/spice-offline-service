package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.YearMonth;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveStore.Candidate;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveStore.Cutoffs;

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

/**
 * Daily job (22:00 UTC, which is 03:30 IST) that moves old rows of {@code offline_sync} and {@code offline_sync_log} into the monthly
 * partitioned archive tables (UHIS-3441): Success rows after 30 days, rows in any other status (Failed,
 * InProgress, Pending) after 90 days, the Failed Sync screen's longest look-back.
 * <p>
 * It is off unless {@code app.archive.enabled=true}. A run does at most {@code max-batches} batches per table, so
 * the first run over a large history is spread over several nights. Each batch is one atomic statement, the
 * archive partition of every month in the batch is created first, and a pause between batches keeps the load low.
 * {@code app.archive.dry-run=true} only counts what would move.
 * </p>
 */
@Service
@ConditionalOnProperty(name = "app.archive.enabled", havingValue = "true")
public class OfflineSyncArchiveJob {

    static final String LOG_PREFIX = "[ARCHIVE] ";

    private final ArchiveStore store;

    private final Clock clock;

    @Value("${app.archive.success-days:30}")
    private int successDays = 30;

    @Value("${app.archive.non-success-days:90}")
    private int nonSuccessDays = 90;

    @Value("${app.archive.batch-size:5000}")
    private int batchSize = 5000;

    @Value("${app.archive.max-batches:100}")
    private int maxBatches = 100;

    @Value("${app.archive.pause-ms:200}")
    private long pauseMs = 200;

    @Value("${app.archive.dry-run:false}")
    private boolean dryRun;

    /** The constructor Spring uses. The other one is for tests, which pass a fixed clock. */
    @Autowired
    public OfflineSyncArchiveJob(ArchiveStore store) {
        this(store, Clock.systemUTC());
    }

    OfflineSyncArchiveJob(ArchiveStore store, Clock clock) {
        this.store = store;
        this.clock = clock;
    }

    @Scheduled(cron = "${scheduler.cron.archive:0 0 22 * * *}", zone = "UTC")
    @SchedulerLock(name = "TaskScheduler_offlineSyncArchive",
            lockAtLeastFor = "${app.shedlock.archive.at-least:PT5M}",
            lockAtMostFor = "${app.shedlock.archive.at-most:PT3H}")
    public void archive() {
        Logger.logInfo(StringUtil.concatString(LOG_PREFIX, "run started dryRun=", String.valueOf(dryRun),
                " successDays=", String.valueOf(successDays), " nonSuccessDays=", String.valueOf(nonSuccessDays),
                " batchSize=", String.valueOf(batchSize), " maxBatches=", String.valueOf(maxBatches)));
        Cutoffs cutoffs = new Cutoffs(clock.instant().minus(Duration.ofDays(successDays)),
                clock.instant().minus(Duration.ofDays(nonSuccessDays)));
        for (ArchiveTarget target : ArchiveTarget.values()) {
            try {
                archive(target, cutoffs);
            } catch (RuntimeException e) {
                Logger.logError(StringUtil.concatString(LOG_PREFIX, target.table(), " run failed: ", e.getMessage()), e);
            }
        }
        Logger.logInfo(StringUtil.concatString(LOG_PREFIX, "run finished"));
    }

    /**
     * Archives one table, and returns how many rows were moved (always 0 on a dry run).
     */
    int archive(ArchiveTarget target, Cutoffs cutoffs) {
        List<String> missing = store.columnsMissingInArchive(target);
        if (!missing.isEmpty()) {
            Logger.logError(StringUtil.concatString(LOG_PREFIX, target.table(), " skipped: the archive table lacks the ",
                    "columns ", String.valueOf(missing), ". Add them to ", target.archiveTable(), " first."));
            return 0;
        }
        if (dryRun) {
            Map<String, Long> counts = store.countEligible(target, cutoffs);
            Logger.logInfo(StringUtil.concatString(LOG_PREFIX, target.table(), " dry run, rows that would move by status: ",
                    String.valueOf(counts)));
            return 0;
        }
        List<String> columns = store.columns(target);
        int moved = 0;
        long afterId = 0;
        for (int batch = 0; batch < maxBatches; batch++) {
            List<Candidate> candidates = store.findCandidates(target, afterId, cutoffs, batchSize);
            if (candidates.isEmpty()) {
                break;
            }
            afterId = candidates.get(candidates.size() - 1).id();
            ensurePartitions(target, candidates);
            int movedInBatch = store.move(target, columns, candidates.stream().map(Candidate::id).toList(), cutoffs);
            moved += movedInBatch;
            Logger.logInfo(StringUtil.concatString(LOG_PREFIX, target.table(), " batch ", String.valueOf(batch + 1),
                    ": candidates=", String.valueOf(candidates.size()), " moved=", String.valueOf(movedInBatch)));
            if (candidates.size() < batchSize || !pause()) {
                break;
            }
        }
        Logger.logInfo(StringUtil.concatString(LOG_PREFIX, target.table(), " moved ", String.valueOf(moved),
                " rows to ", target.archiveTable()));
        return moved;
    }

    /** One call per month in the batch, before the move, so no row ever lands in the default partition. */
    private void ensurePartitions(ArchiveTarget target, List<Candidate> candidates) {
        Set<YearMonth> months = new LinkedHashSet<>();
        for (Candidate candidate : candidates) {
            if (months.add(YearMonth.from(candidate.createdAt().atZone(ZoneOffset.UTC)))) {
                store.ensurePartition(target, candidate.createdAt());
            }
        }
    }

    /** @return false when the thread was interrupted and the run should stop */
    private boolean pause() {
        if (pauseMs <= 0) {
            return true;
        }
        try {
            Thread.sleep(pauseMs);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
