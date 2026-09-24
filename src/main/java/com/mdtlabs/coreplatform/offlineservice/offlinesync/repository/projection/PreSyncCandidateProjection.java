package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

/**
 * Projection of the four inputs {@code fetchSyncedData} needs per user, for the nightly
 * pre-generation job. A scheduler thread has no {@code UserContextHolder}, so unlike the
 * request-driven path it cannot read role/appType off the session and must resolve them here.
 */
public interface PreSyncCandidateProjection {

    Long getUserId();

    String getUsername();

    /**
     * @return the user's assigned <b>sub-village</b> ids, comma-separated - the ids the sync API
     *         calls {@code villageIds}, which are not {@code village} ids
     */
    String getVillageIds();

    String getRoleName();

    String getAppType();
}
