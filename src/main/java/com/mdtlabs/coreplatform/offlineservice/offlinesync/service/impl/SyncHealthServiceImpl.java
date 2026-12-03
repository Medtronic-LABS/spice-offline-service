package com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl;

import java.time.Clock;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.mdtlabs.coreplatform.commonservice.common.exception.BadRequestException;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotFoundException;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncHealthDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncHealthDTO.DailyActivity;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncHealthDTO.DeviceActivity;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncHealthDTO.StuckSync;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncLogRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.DailyCountProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.UserSummaryProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.SyncHealthService;

/**
 * Implementation of {@link SyncHealthService}. Every figure is read live for the one user asked about, from the
 * live tables only: Success rows older than 30 days have moved to the archive tables (UHIS-3441), so the
 * counts for the earlier part of last month can be short until the archive is read as well.
 */
@Service
public class SyncHealthServiceImpl implements SyncHealthService {

    public static final String STATUS_HEALTHY = "HEALTHY";
    public static final String STATUS_ATTENTION = "ATTENTION";
    public static final String STATUS_STUCK = "STUCK";
    public static final String REASON_STUCK = "STUCK";
    public static final String REASON_FAILED_UPLOADS = "FAILED_UPLOADS";
    public static final String REASON_NO_RECENT_SYNC = "NO_RECENT_SYNC";
    public static final String REASON_POSSIBLE_REINSTALL = "POSSIBLE_REINSTALL";

    /** Failed Sync's own list defaults (FailedSyncServiceImpl.DEFAULT_LIST_DAYS / MAX_DAYS); kept in step so a
     * link built from {@code failedUploadsSinceDays} always shows the same rows as the count. */
    private static final int DEFAULT_FAILED_UPLOADS_DAYS = 7;
    private static final int MAX_FAILED_UPLOADS_DAYS = 90;

    /**
     * The household download is one call per sync in the split flow, the plain fetch one call in the older flow.
     * shortcut: a single sync that called both flows would count twice; not seen in local data (two syncs 10 s
     * apart were counted as two), confirm against real device logs.
     */
    private static final Set<String> DOWNLOAD_METHODS = Set.of(Constants.FETCH_METHOD,
            Constants.FETCH_HOUSEHOLDS_METHOD);
    private static final List<String> UPLOAD_TYPES = List.of(Constants.HOUSEHOLD, Constants.ASSESSMENT,
            Constants.HOUSEHOLD_MEMBER);

    private final OfflineSyncRepository offlineSyncRepository;
    private final OfflineSyncLogRepository offlineSyncLogRepository;
    private final UserRepository userRepository;
    private final Set<String> appUserRoles;
    private final int noSyncDays;
    private final int stuckDays;
    private final int minStuckChecks;
    private final int stuckMinutes;

    /** Replaced in tests. */
    Clock clock = Clock.systemUTC();

    public SyncHealthServiceImpl(OfflineSyncRepository offlineSyncRepository,
                                 OfflineSyncLogRepository offlineSyncLogRepository, UserRepository userRepository,
                                 @Value("${app.sync-health.app-user-roles:SHASTIYA_KORMI,PO,FO,CHCP}") String roles,
                                 @Value("${app.sync-health.no-sync-days:7}") int noSyncDays,
                                 @Value("${app.sync-health.stuck-days:7}") int stuckDays,
                                 @Value("${app.sync-health.stuck-min-checks:3}") int minStuckChecks,
                                 @Value("${app.failed-sync.stuck-minutes:60}") int stuckMinutes) {
        this.offlineSyncRepository = offlineSyncRepository;
        this.offlineSyncLogRepository = offlineSyncLogRepository;
        this.userRepository = userRepository;
        this.appUserRoles = Arrays.stream(roles.split(",")).map(String::trim).filter(role -> !role.isEmpty())
                .collect(Collectors.toSet());
        this.noSyncDays = noSyncDays;
        this.stuckDays = stuckDays;
        this.minStuckChecks = minStuckChecks;
        this.stuckMinutes = stuckMinutes;
    }

    @Override
    public SyncHealthDTO getUserHealth(Long userId, Integer sinceDays) {
        UserSummaryProjection user = userRepository.findUserSummaries(List.of(userId)).stream().findFirst()
                .orElseThrow(() -> new DataNotFoundException(1001, "User not found"));
        List<String> roles = Objects.isNull(user.getRoles()) ? List.of() : Arrays.asList(user.getRoles().split(","));
        if (roles.stream().noneMatch(appUserRoles::contains)) {
            throw new BadRequestException(1010, "Not an offline app user (SK, PO, FO or CHCP)");
        }
        Date now = Date.from(clock.instant());
        LocalDate today = LocalDate.now(clock);
        Date from = Date.from(today.minusMonths(1).withDayOfMonth(1).atStartOfDay(ZoneOffset.UTC).toInstant());
        int failedUploadsSinceDays = clamp(sinceDays, DEFAULT_FAILED_UPLOADS_DAYS, 1, MAX_FAILED_UPLOADS_DAYS);
        Date failedUploadsSince = daysAgo(now, failedUploadsSinceDays);

        List<DailyActivity> daily = dailyActivity(userId, from);
        long firstTimeSyncs = daily.stream().mapToLong(DailyActivity::firstTimeSyncs).sum();

        Date lastGoodUpload = offlineSyncRepository.findLastUploadWithStatus(userId, Constants.SUCCESS);
        Date lastDownload = offlineSyncLogRepository.findLastDownload(userId, Constants.SUCCESS);
        long failedUploads = offlineSyncRepository.countFailedSummariesByUser(Constants.FAILED,
                Constants.IN_PROGRESS, new Date(now.getTime() - stuckMinutes * 60_000L), failedUploadsSince,
                UPLOAD_TYPES, userId);
        StuckSync stuck = findStuck(userId);

        List<String> reasons = findReasons(stuck, failedUploads, latest(lastGoodUpload, lastDownload), daily, now,
                today);
        String status = STATUS_HEALTHY;
        if (reasons.contains(REASON_STUCK)) {
            status = STATUS_STUCK;
        } else if (!reasons.isEmpty()) {
            status = STATUS_ATTENTION;
        }

        List<DeviceActivity> devices = offlineSyncLogRepository.findDevices(userId, from).stream()
                .map(d -> new DeviceActivity(d.getDeviceId(), d.getAppVersion(), d.getLastSeen())).toList();
        return new SyncHealthDTO(userId, user.getUsername(), roles, status, reasons, from, lastGoodUpload,
                lastDownload, failedUploads, failedUploadsSinceDays, firstTimeSyncs, stuck, daily, devices);
    }

    private static int clamp(Integer value, int fallback, int min, int maxValue) {
        return Math.clamp(Objects.isNull(value) ? fallback : value, min, maxValue);
    }

    /** One entry per day with any activity, oldest first. */
    private List<DailyActivity> dailyActivity(Long userId, Date from) {
        Map<LocalDate, long[]> days = new TreeMap<>();
        // slots: uploads, failed, downloads, status checks, first-time syncs
        offlineSyncRepository.findDailyUploads(userId, from).forEach(row -> {
            long[] day = days.computeIfAbsent(row.getDay().toLocalDate(), d -> new long[5]);
            day[0] += row.getTotal();
            if (Constants.FAILED.equals(row.getLabel())) {
                day[1] += row.getTotal();
            }
        });
        for (DailyCountProjection row : offlineSyncLogRepository.findDailyActivity(userId, from)) {
            long[] day = days.computeIfAbsent(row.getDay().toLocalDate(), d -> new long[5]);
            if (Constants.STATUS_METHOD.equals(row.getLabel())) {
                day[3] += row.getTotal();
            } else if (DOWNLOAD_METHODS.contains(row.getLabel())) {
                day[2] += row.getTotal();
                day[4] += row.getFirstTime();
            }
        }
        return days.entrySet().stream()
                .map(e -> new DailyActivity(e.getKey(), e.getValue()[0], e.getValue()[1], e.getValue()[2],
                        e.getValue()[3], e.getValue()[4]))
                .toList();
    }

    private List<String> findReasons(StuckSync stuck, long failedUploads, Date lastSync, List<DailyActivity> daily,
                                     Date now, LocalDate today) {
        List<String> reasons = new ArrayList<>();
        if (Objects.nonNull(stuck) && stuck.since().before(daysAgo(now, stuckDays))) {
            reasons.add(REASON_STUCK);
        }
        if (failedUploads > 0) {
            reasons.add(REASON_FAILED_UPLOADS);
        }
        if (Objects.isNull(lastSync) || lastSync.before(daysAgo(now, noSyncDays))) {
            reasons.add(REASON_NO_RECENT_SYNC);
        }
        LocalDate recent = today.minusDays(noSyncDays);
        if (daily.stream().anyMatch(d -> d.firstTimeSyncs() > 0 && !d.day().isBefore(recent))) {
            reasons.add(REASON_POSSIBLE_REINSTALL);
        }
        return reasons;
    }

    /** The later of two dates, either of which may be null. */
    private static Date latest(Date first, Date second) {
        if (Objects.isNull(first)) {
            return second;
        }
        return Objects.nonNull(second) && second.after(first) ? second : first;
    }

    /**
     * The status checks made since the user's last upload or download, when there are at least the minimum
     * number of them; null otherwise.
     */
    private StuckSync findStuck(Long userId) {
        Date lastOther = offlineSyncLogRepository.findLastNonStatusActivity(userId, Constants.STATUS_METHOD);
        Date after = Objects.isNull(lastOther) ? new Date(0) : lastOther;
        long checks = offlineSyncLogRepository.countStatusChecksAfter(userId, Constants.STATUS_METHOD, after);
        if (checks < minStuckChecks) {
            return null;
        }
        return new StuckSync(offlineSyncLogRepository.findFirstStatusCheckAfter(userId, Constants.STATUS_METHOD,
                after), checks);
    }

    private static Date daysAgo(Date now, int days) {
        return new Date(now.getTime() - days * 86_400_000L);
    }
}
