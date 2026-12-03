package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

import java.sql.Date;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import com.mdtlabs.coreplatform.commonservice.common.exception.BadRequestException;
import com.mdtlabs.coreplatform.commonservice.common.exception.DataNotFoundException;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncHealthDTO;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncLogRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.OfflineSyncRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.DailyCountProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.DeviceActivityProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.UserSummaryProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.SyncHealthServiceImpl;

@ExtendWith(MockitoExtension.class)
class SyncHealthServiceImplTest {

    private static final long USER = 7L;
    private static final Instant NOW = Instant.parse("2026-11-28T10:00:00Z");

    @Mock
    private OfflineSyncRepository uploads;

    @Mock
    private OfflineSyncLogRepository logs;

    @Mock
    private UserRepository users;

    private SyncHealthServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new SyncHealthServiceImpl(uploads, logs, users, "SHASTIYA_KORMI,PO,FO,CHCP", 7, 7, 3, 60);
        ReflectionTestUtils.setField(service, "clock", Clock.fixed(NOW, ZoneOffset.UTC));
        lenient().when(users.findUserSummaries(List.of(USER))).thenReturn(List.of(user("SHASTIYA_KORMI")));
    }

    private static UserSummaryProjection user(String roles) {
        // plain stubs, not mocks: these are built inside other mocks' thenReturn(...) calls
        return new UserSummaryProjection() {
            public Long getUserId() {
                return USER;
            }

            public String getUsername() {
                return "sk1";
            }

            public String getRoles() {
                return roles;
            }
        };
    }

    private static java.util.Date daysAgo(int days) {
        return java.util.Date.from(NOW.minusSeconds(days * 86_400L));
    }

    private static DailyCountProjection row(String day, String label, long total, long firstTime) {
        return new DailyCountProjection() {
            public Date getDay() {
                return Date.valueOf(day);
            }

            public String getLabel() {
                return label;
            }

            public Long getTotal() {
                return total;
            }

            public Long getFirstTime() {
                return firstTime;
            }
        };
    }

    /** A user syncing normally: recent upload and download, no failures, no streak. */
    private void healthyActivity() {
        when(uploads.findLastUploadWithStatus(USER, Constants.SUCCESS)).thenReturn(daysAgo(1));
        when(logs.findLastDownload(USER, Constants.SUCCESS)).thenReturn(daysAgo(1));
        when(uploads.countFailedSummariesByUser(eq(Constants.FAILED), eq(Constants.IN_PROGRESS),
                any(java.util.Date.class), any(java.util.Date.class), anyList(), eq(USER))).thenReturn(0L);
        when(logs.findLastNonStatusActivity(USER, Constants.STATUS_METHOD)).thenReturn(daysAgo(1));
        when(logs.countStatusChecksAfter(eq(USER), eq(Constants.STATUS_METHOD), any(java.util.Date.class)))
                .thenReturn(0L);
    }

    @Test
    void healthyUserHasNoReasons() {
        healthyActivity();

        SyncHealthDTO dto = service.getUserHealth(USER);

        assertEquals("HEALTHY", dto.status());
        assertTrue(dto.reasons().isEmpty());
        assertNull(dto.stuck());
        assertEquals("sk1", dto.username());
        // window starts at the first of last month, UTC
        assertEquals(java.util.Date.from(Instant.parse("2026-10-01T00:00:00Z")), dto.historyFrom());
    }

    @Test
    void streakOfStatusChecksOlderThanAWeekIsStuck() {
        when(uploads.findLastUploadWithStatus(USER, Constants.SUCCESS)).thenReturn(daysAgo(26));
        when(logs.findLastDownload(USER, Constants.SUCCESS)).thenReturn(daysAgo(26));
        when(uploads.countFailedSummariesByUser(eq(Constants.FAILED), eq(Constants.IN_PROGRESS),
                any(java.util.Date.class), any(java.util.Date.class), anyList(), eq(USER))).thenReturn(0L);
        when(logs.findLastNonStatusActivity(USER, Constants.STATUS_METHOD)).thenReturn(daysAgo(26));
        when(logs.countStatusChecksAfter(USER, Constants.STATUS_METHOD, daysAgo(26))).thenReturn(239L);
        when(logs.findFirstStatusCheckAfter(USER, Constants.STATUS_METHOD, daysAgo(26))).thenReturn(daysAgo(26));

        SyncHealthDTO dto = service.getUserHealth(USER);

        assertEquals("STUCK", dto.status());
        assertEquals(239L, dto.stuck().checks());
        assertTrue(dto.reasons().containsAll(List.of("STUCK", "NO_RECENT_SYNC")));
    }

    @Test
    void shortStreakIsShownButNotFlagged() {
        when(uploads.findLastUploadWithStatus(USER, Constants.SUCCESS)).thenReturn(daysAgo(2));
        when(logs.findLastDownload(USER, Constants.SUCCESS)).thenReturn(daysAgo(2));
        when(uploads.countFailedSummariesByUser(eq(Constants.FAILED), eq(Constants.IN_PROGRESS),
                any(java.util.Date.class), any(java.util.Date.class), anyList(), eq(USER))).thenReturn(0L);
        when(logs.findLastNonStatusActivity(USER, Constants.STATUS_METHOD)).thenReturn(daysAgo(2));
        when(logs.countStatusChecksAfter(USER, Constants.STATUS_METHOD, daysAgo(2))).thenReturn(5L);
        when(logs.findFirstStatusCheckAfter(USER, Constants.STATUS_METHOD, daysAgo(2))).thenReturn(daysAgo(2));

        SyncHealthDTO dto = service.getUserHealth(USER);

        assertEquals(5L, dto.stuck().checks());
        assertEquals("HEALTHY", dto.status());
    }

    @Test
    void failedUploadsNeedAttention() {
        when(uploads.findLastUploadWithStatus(USER, Constants.SUCCESS)).thenReturn(daysAgo(1));
        when(logs.findLastDownload(USER, Constants.SUCCESS)).thenReturn(daysAgo(1));
        when(uploads.countFailedSummariesByUser(eq(Constants.FAILED), eq(Constants.IN_PROGRESS),
                any(java.util.Date.class), any(java.util.Date.class), anyList(), eq(USER))).thenReturn(4L);
        when(logs.findLastNonStatusActivity(USER, Constants.STATUS_METHOD)).thenReturn(daysAgo(1));
        when(logs.countStatusChecksAfter(eq(USER), eq(Constants.STATUS_METHOD), any(java.util.Date.class)))
                .thenReturn(0L);

        SyncHealthDTO dto = service.getUserHealth(USER);

        assertEquals("ATTENTION", dto.status());
        assertEquals(List.of("FAILED_UPLOADS"), dto.reasons());
        assertEquals(4L, dto.failedUploads());
    }

    @Test
    void neverSyncedUserHasNoRecentSync() {
        when(uploads.countFailedSummariesByUser(eq(Constants.FAILED), eq(Constants.IN_PROGRESS),
                any(java.util.Date.class), any(java.util.Date.class), anyList(), eq(USER))).thenReturn(0L);
        when(logs.countStatusChecksAfter(USER, Constants.STATUS_METHOD, new java.util.Date(0)))
                .thenReturn(0L);

        SyncHealthDTO dto = service.getUserHealth(USER);

        assertEquals(List.of("NO_RECENT_SYNC"), dto.reasons());
        assertNull(dto.lastGoodUpload());
    }

    @Test
    void dailyCountsMergeUploadsAndLogsAndCountASyncOnce() {
        healthyActivity();
        when(uploads.findDailyUploads(eq(USER), any(java.util.Date.class))).thenReturn(List.of(
                row("2026-11-27", Constants.SUCCESS, 5, 0), row("2026-11-27", Constants.FAILED, 2, 0)));
        when(logs.findDailyActivity(eq(USER), any(java.util.Date.class))).thenReturn(List.of(
                row("2026-11-27", Constants.STATUS_METHOD, 3, 0),
                row("2026-11-27", Constants.FETCH_HOUSEHOLDS_METHOD, 1, 1),
                // the other download calls of the same sync must not count as more syncs
                row("2026-11-27", Constants.FETCH_MEMBERS_METHOD, 1, 0),
                row("2026-11-27", Constants.CREATE_METHOD, 9, 0)));

        SyncHealthDTO.DailyActivity day = service.getUserHealth(USER).daily().get(0);

        assertEquals(LocalDate.of(2026, 11, 27), day.day());
        assertEquals(7L, day.uploads());
        assertEquals(2L, day.failedUploads());
        assertEquals(1L, day.downloads());
        assertEquals(3L, day.statusChecks());
        assertEquals(1L, day.firstTimeSyncs());
    }

    @Test
    void recentFirstTimeSyncIsAPossibleReinstall() {
        healthyActivity();
        when(logs.findDailyActivity(eq(USER), any(java.util.Date.class))).thenReturn(List.of(
                row("2026-11-27", Constants.FETCH_HOUSEHOLDS_METHOD, 1, 1)));

        SyncHealthDTO dto = service.getUserHealth(USER);

        assertEquals(List.of("POSSIBLE_REINSTALL"), dto.reasons());
        assertEquals(1L, dto.firstTimeSyncs());
    }

    @Test
    void devicesAreListedWithAppVersion() {
        healthyActivity();
        DeviceActivityProjection device = new DeviceActivityProjection() {
            public String getDeviceId() {
                return "dev-1";
            }

            public String getAppVersion() {
                return "1.10.0";
            }

            public java.util.Date getLastSeen() {
                return daysAgo(1);
            }
        };
        when(logs.findDevices(eq(USER), any(java.util.Date.class))).thenReturn(List.of(device));

        SyncHealthDTO.DeviceActivity dto = service.getUserHealth(USER).devices().get(0);

        assertEquals("dev-1", dto.deviceId());
        assertEquals("1.10.0", dto.appVersion());
    }

    @Test
    void failedUploadsDefaultToASevenDayWindow() {
        healthyActivity();

        SyncHealthDTO dto = service.getUserHealth(USER, null);

        assertEquals(7, dto.failedUploadsSinceDays());
        org.mockito.Mockito.verify(uploads).countFailedSummariesByUser(eq(Constants.FAILED),
                eq(Constants.IN_PROGRESS), any(java.util.Date.class), eq(daysAgo(7)), anyList(), eq(USER));
    }

    @Test
    void explicitSinceDaysIsUsedForTheFailedUploadsWindow() {
        healthyActivity();

        SyncHealthDTO dto = service.getUserHealth(USER, 30);

        assertEquals(30, dto.failedUploadsSinceDays());
        org.mockito.Mockito.verify(uploads).countFailedSummariesByUser(eq(Constants.FAILED),
                eq(Constants.IN_PROGRESS), any(java.util.Date.class), eq(daysAgo(30)), anyList(), eq(USER));
    }

    @Test
    void sinceDaysOutsideOneToNinetyIsClamped() {
        healthyActivity();

        assertEquals(1, service.getUserHealth(USER, 0).failedUploadsSinceDays());
        assertEquals(90, service.getUserHealth(USER, 500).failedUploadsSinceDays());
    }

    @Test
    void unknownUserIsNotFound() {
        when(users.findUserSummaries(List.of(USER))).thenReturn(List.of());

        assertThrows(DataNotFoundException.class, () -> service.getUserHealth(USER));
    }

    @Test
    void onlineUserIsRejectedNotJudged() {
        when(users.findUserSummaries(List.of(USER))).thenReturn(List.of(user("SUPER_ADMIN,REPORT_ADMIN")));

        assertThrows(BadRequestException.class, () -> service.getUserHealth(USER));
    }
}
