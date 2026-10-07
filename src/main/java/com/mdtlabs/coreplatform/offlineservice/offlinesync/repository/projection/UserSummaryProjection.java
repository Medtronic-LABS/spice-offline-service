package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

/**
 * A user's id, username and role names (comma-separated), for labelling who synced a Failed row.
 */
public interface UserSummaryProjection {

    Long getUserId();

    String getUsername();

    String getRoles();
}
