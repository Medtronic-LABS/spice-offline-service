package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

/**
 * Persistence for {@link OfflineSyncOutbox}. Claiming pending rows is done in
 * {@link OfflineSyncOutboxClaimService} so the row lock is released before the broker call.
 */
@Repository
public interface OfflineSyncOutboxRepository extends JpaRepository<OfflineSyncOutbox, Long> {

    boolean existsByOfflineSyncIdAndPublishStatus(Long offlineSyncId, String publishStatus);

    long countByOfflineSyncId(Long offlineSyncId);

    /** Read-only count, used at startup to report rows waiting while the feature is off. */
    long countByPublishStatus(String publishStatus);

    Optional<OfflineSyncOutbox> findFirstByOfflineSyncIdOrderByIdDesc(Long offlineSyncId);

    Optional<OfflineSyncOutbox> findFirstByOfflineSyncIdAndPublishStatusOrderByIdDesc(
            Long offlineSyncId, String publishStatus);
}
