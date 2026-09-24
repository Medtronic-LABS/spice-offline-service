package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.mdtlabs.coreplatform.offlineservice.common.model.PreSyncFile;

/**
 * <p>
 * Repository for the pre-generated first-time-sync file cache state.
 * </p>
 */
@Repository
public interface PreSyncFileRepository extends JpaRepository<PreSyncFile, Long> {

    /**
     * Looks up one slice of a user's pre-generated payload. Used on the serve path for every
     * first-sync call and by the nightly job to decide between a full rebuild and an incremental
     * refresh of that slice.
     *
     * @param username   the user's username
     * @param collection which slice of the payload - a first sync is fetched as four separate calls
     * @return the cache-state row, if one exists
     */
    Optional<PreSyncFile> findByUsernameAndCollectionAndIsDeletedFalse(String username, String collection);

    /**
     * Looks up a (username, collection) row including soft-deleted ones. Used by upsert so a
     * previously soft-deleted cache row is revived instead of inserting a second row that would
     * violate {@code idx_pre_sync_file_username_collection_unique}.
     */
    Optional<PreSyncFile> findByUsernameAndCollection(String username, String collection);

}
