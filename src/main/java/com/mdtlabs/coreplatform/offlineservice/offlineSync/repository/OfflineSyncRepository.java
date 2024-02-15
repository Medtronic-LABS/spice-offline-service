package com.mdtlabs.coreplatform.offlineservice.offlineSync.repository;

import org.springframework.data.jpa.repository.JpaRepository;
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

    /**
     * Get offline sync requests based on id.
     *
     * @param id - ID of the offline sync request.
     * @return - Offline sync requests
     */
    public OfflineSync findByIdAndIsDeletedFalse(Long id);

    /**
     * Get offline sync requests based on request id.
     *
     * @param id - Request id.
     * @return - List of Offline sync requests
     */
    public List<OfflineSync> findByRequestId(String id);
}
