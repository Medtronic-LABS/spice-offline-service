package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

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


    /**
     * Soft-deletes every slice of the given users, so their next first-sync fetch is assembled live
     * and the nightly job rebuilds the slices in full. A later store revives the row (see
     * {@code upsertPreSyncFile}). A bulk update skips the entity callbacks, so the audit columns are
     * set here; {@code updated_at} is the invalidation time.
     *
     * @param usernames the users whose slices to drop
     * @param updatedBy the id of the user making the change
     * @return number of rows updated
     */
    @Modifying(clearAutomatically = true)
    @Transactional
    @Query("UPDATE PreSyncFile p SET p.isDeleted = true, p.updatedAt = CURRENT_TIMESTAMP, p.updatedBy = :updatedBy "
            + "WHERE p.username IN :usernames AND p.isDeleted = false")
    int softDeleteByUsernames(@Param("usernames") List<String> usernames, @Param("updatedBy") Long updatedBy);
}
