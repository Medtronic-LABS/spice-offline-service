package com.mdtlabs.coreplatform.offlineservice.offlinesync.scheduler;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncCandidate;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncOutcome;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.PreSyncCandidateProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

/**
 * <p>
 * Keeps a pre-generated first-time-sync payload in S3 for every active user, so a first sync can be
 * served from a file instead of being assembled from ~10 downstream calls on the request itself.
 * </p>
 * <p>
 * Runs for the whole active user base rather than only users who have never synced: "first sync" is
 * client-local state, so it re-triggers whenever an app is reinstalled, a device is replaced, or a
 * local database is wiped. Keeping every user's file current means such a sync - months later - is
 * still fast.
 * </p>
 */
@EnableScheduling
@Configuration
@ConditionalOnProperty(name = "spring.enable.scheduling.pre-sync")
public class PreSyncScheduler {

    private final OfflineSyncService offlineSyncService;

    private final UserRepository userRepository;

    @Value("${app.pre-sync.page-size:100}")
    private int pageSize;

    /**
     * How many users are generated in parallel. Each user's own payload assembly already fans out
     * across several threads, so this multiplies downstream load - keep it modest enough that the
     * nightly run does not behave like a burst of concurrent full syncs against spice-service.
     */
    @Value("${app.pre-sync.concurrency:5}")
    private int concurrency;

    /**
     * Optional comma-separated usernames. When set, every other candidate is skipped - used for
     * local soak tests so a full user-base walk is not required.
     */
    @Value("${app.pre-sync.usernames:}")
    private String usernamesFilter;

    /**
     * When &gt; 0, users are generated one after another with this pause between them (milliseconds).
     * Ignores {@link #concurrency} so FHIR is not hammered by overlapping full syncs.
     */
    @Value("${app.pre-sync.inter-user-delay-ms:0}")
    private long interUserDelayMs;

    /** Shown in the "started" log, so the lock times in force are one log query away after a deploy. */
    @Value("${app.shedlock.presync.at-least}")
    private String lockAtLeastFor;

    @Value("${app.shedlock.presync.at-most}")
    private String lockAtMostFor;

    public PreSyncScheduler(OfflineSyncService offlineSyncService, UserRepository userRepository) {
        this.offlineSyncService = offlineSyncService;
        this.userRepository = userRepository;
    }

    @Scheduled(cron = "${scheduler.cron.pre-sync}", zone = "UTC")
    @SchedulerLock(name = "TaskScheduler_preSync",
            lockAtLeastFor = "${app.shedlock.presync.at-least}", lockAtMostFor = "${app.shedlock.presync.at-most}")
    public void generatePreSyncFiles() {
        Logger.logInfo(StringUtil.concatString("Pre-sync generation run started (lockAtLeastFor=", lockAtLeastFor,
                ", lockAtMostFor=", lockAtMostFor, ")"));
        long startedAt = System.currentTimeMillis();
        Map<PreSyncOutcome, Integer> tally = new EnumMap<>(PreSyncOutcome.class);
        Arrays.stream(PreSyncOutcome.values()).forEach(outcome -> tally.put(outcome, 0));
        Set<String> usernameAllowList = parseUsernameAllowList();
        if (!usernameAllowList.isEmpty()) {
            Logger.logInfo(StringUtil.concatString("Pre-sync username filter active: ",
                    String.join(",", usernameAllowList)));
        }
        boolean serialWithDelay = interUserDelayMs > 0;
        ExecutorService executor = serialWithDelay ? null : Executors.newFixedThreadPool(concurrency);
        try {
            Pageable pageable = PageRequest.of(0, pageSize);
            Page<PreSyncCandidateProjection> page;
            boolean firstCandidate = true;
            do {
                page = userRepository.findPreSyncCandidates(pageable);
                List<PreSyncCandidate> candidates = page.getContent().stream()
                        .map(this::toCandidate)
                        .filter(Objects::nonNull)
                        .filter(candidate -> usernameAllowList.isEmpty()
                                || usernameAllowList.contains(candidate.username()))
                        .toList();
                if (serialWithDelay) {
                    firstCandidate = processSerially(candidates, tally, firstCandidate);
                } else {
                    processPage(candidates, executor, tally);
                }
                pageable = pageable.next();
            } while (page.hasNext());
        } catch (Exception e) {
            Logger.logError(StringUtil.concatString("Pre-sync generation run aborted: ", e.getMessage()));
        } finally {
            if (Objects.nonNull(executor)) {
                executor.shutdown();
                awaitTermination(executor);
            }
            Logger.logInfo(StringUtil.concatString("Pre-sync generation run finished in ",
                    String.valueOf(System.currentTimeMillis() - startedAt), "ms ", tally.toString()));
        }
    }

    /**
     * Generates one page of users in parallel and waits for it before moving on, so the number of
     * multi-megabyte payloads held in memory at once stays bounded by the concurrency setting
     * rather than by the size of the user base.
     */
    private void processPage(List<PreSyncCandidate> candidates, ExecutorService executor,
                             Map<PreSyncOutcome, Integer> tally) {
        List<java.util.concurrent.Future<PreSyncOutcome>> futures = new ArrayList<>();
        candidates.forEach(candidate -> futures.add(executor.submit(() -> refresh(candidate))));
        futures.forEach(future -> {
            try {
                tally.merge(future.get(), 1, Integer::sum);
            } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
                tally.merge(PreSyncOutcome.FAILED, 1, Integer::sum);
            } catch (Exception _) {
                tally.merge(PreSyncOutcome.FAILED, 1, Integer::sum);
            }
        });
    }

    /**
     * One user at a time, with an optional pause before each subsequent user so local FHIR is not
     * kept under continuous full-sync load.
     *
     * @return whether the next candidate (if any) is still the first of the run
     */
    private boolean processSerially(List<PreSyncCandidate> candidates, Map<PreSyncOutcome, Integer> tally,
                                    boolean firstCandidate) throws InterruptedException {
        boolean first = firstCandidate;
        for (PreSyncCandidate candidate : candidates) {
            if (!first && interUserDelayMs > 0) {
                Logger.logInfo(StringUtil.concatString("Pre-sync waiting ",
                        String.valueOf(interUserDelayMs), "ms before next user=", candidate.username()));
                Thread.sleep(interUserDelayMs);
            }
            first = false;
            Logger.logInfo(StringUtil.concatString("Pre-sync generating for user=", candidate.username()));
            tally.merge(refresh(candidate), 1, Integer::sum);
        }
        return first;
    }

    private Set<String> parseUsernameAllowList() {
        if (Objects.isNull(usernamesFilter) || usernamesFilter.isBlank()) {
            return Set.of();
        }
        return Arrays.stream(usernamesFilter.split(","))
                .map(String::trim)
                .filter(username -> !username.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
    }

    /**
     * One user's failure must never abort the run - the remaining users are unaffected by it, and a
     * user without a usable file simply falls back to live assembly on their next first sync.
     */
    private PreSyncOutcome refresh(PreSyncCandidate candidate) {
        try {
            return offlineSyncService.refreshPreSyncFile(candidate);
        } catch (Exception e) {
            Logger.logError(StringUtil.concatString("Pre-sync generation failed for user=",
                    candidate.username(), " reason=", e.getMessage()));
            return PreSyncOutcome.FAILED;
        }
    }

    private PreSyncCandidate toCandidate(PreSyncCandidateProjection projection) {
        if (Objects.isNull(projection.getUsername()) || Objects.isNull(projection.getVillageIds())
                || projection.getVillageIds().isBlank()) {
            return null;
        }
        return new PreSyncCandidate(projection.getUserId(), projection.getUsername(),
                Arrays.asList(projection.getVillageIds().split(",")), projection.getRoleName(),
                projection.getAppType());
    }

    private void awaitTermination(ExecutorService executor) {
        try {
            if (!executor.awaitTermination(1, TimeUnit.MINUTES)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException _) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

}
