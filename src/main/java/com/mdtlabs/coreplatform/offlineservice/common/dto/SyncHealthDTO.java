package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.time.LocalDate;
import java.util.Date;
import java.util.List;

/**
 * Sync health of one offline app user (SK, PO, FO or CHCP), as returned by
 * {@code GET /offline-sync/health/users/{id}}. Carries counts and times only, never request_data.
 *
 * @param userId           spice user id
 * @param username         that user's username
 * @param roles            that user's role names
 * @param status           HEALTHY, ATTENTION or STUCK
 * @param reasons          why the status is not HEALTHY: STUCK, FAILED_UPLOADS, NO_RECENT_SYNC, POSSIBLE_REINSTALL
 * @param historyFrom           start of the window the daily/device/first-time-sync figures cover (the start of
 *                              last month, UTC)
 * @param lastGoodUpload        when the newest Success upload was received, null if none in the live table
 * @param lastDownload          when the newest successful download was served, null if none in the live log
 * @param failedUploads         uploads since {@code failedUploadsSinceDays} ago that ended Failed (or stuck) and
 *                              have no FHIR id yet
 * @param failedUploadsSinceDays the look-back window {@code failedUploads} was counted over (the requested
 *                              {@code sinceDays}, clamped to 1-90, default 7) - the same value Failed Sync's own
 *                              {@code sinceDays} filter takes, so a link built with it shows exactly this count
 * @param firstTimeSyncs        downloads in the window that asked for everything (no last sync time)
 * @param stuck                 the status-check-only streak, null when there is none
 * @param daily                 one entry per day with any activity, oldest first
 * @param devices               devices and app versions seen in the window, most recent first
 */
public record SyncHealthDTO(Long userId, String username, List<String> roles, String status, List<String> reasons,
                            Date historyFrom, Date lastGoodUpload, Date lastDownload, long failedUploads,
                            int failedUploadsSinceDays, long firstTimeSyncs, StuckSync stuck,
                            List<DailyActivity> daily, List<DeviceActivity> devices) {

    /**
     * Status checks since the user's last upload or download, with nothing else in between.
     *
     * @param since  the first such check
     * @param checks how many checks there have been
     */
    public record StuckSync(Date since, long checks) {
    }

    /**
     * One day of activity (UTC).
     */
    public record DailyActivity(LocalDate day, long uploads, long failedUploads, long downloads, long statusChecks,
                                long firstTimeSyncs) {
    }

    /**
     * A device and app version the user synced from.
     */
    public record DeviceActivity(String deviceId, String appVersion, Date lastSeen) {
    }
}
