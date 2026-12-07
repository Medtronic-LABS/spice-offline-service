package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import java.util.Date;
import java.util.List;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.DailyCountProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.DeviceActivityProjection;

import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

/**
 * <p>
 * This class is a repository class to perform operation on offline sync log repositories
 * </p>
 *
 * @author Praveen Created on July 03, 2024.
 */
@Repository
public interface OfflineSyncLogRepository extends JpaRepository<OfflineSyncLog, Long> {

    /**
     * Get offline sync details of user.
     *
     * @param offlineSyncCreateMethodName - Request id.
     * @param userId                      - User id.
     * @return - Offline sync log
     */
    public OfflineSyncLog findFirstByMethodNameAndCreatedByOrderByIdDesc(String offlineSyncCreateMethodName, Long userId);


    /**
     * Log rows per day and method for one user, with how many were first-time downloads (no last sync time, or
     * the 2000-01-01 placeholder the app sends). First-time is read from the households download only, so one
     * first-time sync counts once, not once per download call.
     * <p>
     * Days are UTC. {@code shortcut: UTC not Bangladesh time, convert when the page shows local days}
     * </p>
     */
    @Query(value = "select cast(created_at at time zone 'UTC' as date) as day, method_name as label, count(*) as total,"
            + " count(*) filter (where method_name in ('Offline sync fetch', 'Offline sync fetch - households')"
            + " and (last_sync_time is null or last_sync_time < timestamptz '2001-01-01')) as firstTime"
            + " from offline_sync_log where created_by = :userId and created_at >= :from and is_deleted = false"
            + " group by 1, 2 order by 1", nativeQuery = true)
    List<DailyCountProjection> findDailyActivity(@Param("userId") Long userId, @Param("from") Date from);

    /** When the newest successful download call (any "Offline sync fetch%" method) was served to the user. */
    @Query("select max(l.createdAt) from OfflineSyncLog l where l.createdBy = :userId and l.isDeleted = false"
            + " and l.methodName like 'Offline sync fetch%' and l.status = :success")
    Date findLastDownload(@Param("userId") Long userId, @Param("success") String success);

    /** The newest log row that is not a status check, i.e. the user's last upload or download call. */
    @Query("select max(l.createdAt) from OfflineSyncLog l where l.createdBy = :userId and l.isDeleted = false"
            + " and l.methodName <> :statusMethod")
    Date findLastNonStatusActivity(@Param("userId") Long userId, @Param("statusMethod") String statusMethod);

    /** How many status checks the user made after {@code after}. */
    @Query("select count(l) from OfflineSyncLog l where l.createdBy = :userId and l.isDeleted = false"
            + " and l.methodName = :statusMethod and l.createdAt > :after")
    long countStatusChecksAfter(@Param("userId") Long userId, @Param("statusMethod") String statusMethod,
                                @Param("after") Date after);

    /** The first status check after {@code after}. */
    @Query("select min(l.createdAt) from OfflineSyncLog l where l.createdBy = :userId and l.isDeleted = false"
            + " and l.methodName = :statusMethod and l.createdAt > :after")
    Date findFirstStatusCheckAfter(@Param("userId") Long userId, @Param("statusMethod") String statusMethod,
                                   @Param("after") Date after);

    /** Devices and app versions the user synced from since {@code from}, most recently seen first. */
    @Query("select l.deviceId as deviceId, l.appVersion as appVersion, max(l.createdAt) as lastSeen"
            + " from OfflineSyncLog l where l.createdBy = :userId and l.isDeleted = false and l.createdAt >= :from"
            + " and l.deviceId is not null group by l.deviceId, l.appVersion order by max(l.createdAt) desc")
    List<DeviceActivityProjection> findDevices(@Param("userId") Long userId, @Param("from") Date from);
}
