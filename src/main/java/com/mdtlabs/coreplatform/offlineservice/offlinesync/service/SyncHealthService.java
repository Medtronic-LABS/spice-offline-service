package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncHealthDTO;

/**
 * Sync health of offline app users, worked out live from offline_sync and offline_sync_log.
 */
public interface SyncHealthService {

    /**
     * {@link #getUserHealth(Long, Integer)} with the default failed-uploads window (7 days).
     */
    default SyncHealthDTO getUserHealth(Long userId) {
        return getUserHealth(userId, null);
    }

    /**
     * Summarises one offline app user's sync: last good upload and download, failed uploads, a stuck
     * status-check streak, first-time syncs, devices and a per-day breakdown, from the start of last month.
     *
     * @param userId    spice user id
     * @param sinceDays how many days back {@code failedUploads} is counted over; null or out of range falls
     *                  back to 7, same as Failed Sync's own {@code sinceDays} filter (max 90)
     * @return the user's sync health
     * @throws com.mdtlabs.coreplatform.commonservice.common.exception.DataNotFoundException when no such user
     * @throws com.mdtlabs.coreplatform.commonservice.common.exception.BadRequestException   when the user holds
     *         none of the offline app roles (SK, PO, FO, CHCP): online users never sync, so they are not judged
     */
    SyncHealthDTO getUserHealth(Long userId, Integer sinceDays);
}
