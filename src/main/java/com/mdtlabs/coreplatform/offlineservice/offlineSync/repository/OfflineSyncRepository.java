package com.mdtlabs.coreplatform.offlineservice.offlineSync.repository;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;

import java.util.List;

/**
 * <p>
 * This class is a repository class to perform operation on offline sync repositories
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
@Repository
public interface OfflineSyncRepository extends JpaRepository<OfflineSync, Long> {

    public static final String GET_OFFLINE_SYNC_BY_IDS = "select offlineSync from OfflineSync offlineSync "
            + "where offlineSync.id in (:ids) and offlineSync.isDeleted = false";

    /**
     * Get offline sync requests based on id.
     *
     * @param id - ID of the offline sync request.
     * @return - Offline sync requests
     */
    public OfflineSync findByIdAndIsDeletedFalse(Long id);

    /**
     * Get offline sync requests based on ids.
     *
     * @param ids - Offline Sync IDS.
     * @return - Offline sync requests
     */
    @Query(value = GET_OFFLINE_SYNC_BY_IDS)
    public List<OfflineSync> findByIds(@Param(Constants.IDS) List<Long> ids);

    /**
     * Get offline sync requests based on id.
     *
     * @param id - ID of the offline sync request.
     * @return - Offline sync requests
     */
    public OfflineSync findByRequestIdAndReferenceIdAndType(String id, String referenceId, String type);

    /**
     * Get offline sync requests based on request id.
     *
     * @param id - Request id.
     * @return - List of Offline sync requests
     */
    public List<OfflineSync> findByRequestId(String id);
}
