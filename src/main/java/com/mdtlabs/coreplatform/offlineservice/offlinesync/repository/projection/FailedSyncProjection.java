package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

import java.util.Date;

/**
 * Failed offline_sync row without {@code request_data}, so listing failures never loads patient data.
 */
public interface FailedSyncProjection {

    Long getId();

    String getType();

    String getStatus();

    Integer getRetryAttempts();

    Integer getManualRetryCount();

    String getTxnId();

    String getRequestId();

    String getAppVersion();

    String getDeviceId();

    Long getCreatedBy();

    String getErrorMessage();

    Date getUpdatedAt();

    /**
     * Id of the user the row's last write is attributed to, which for a row that has been retried by hand is
     * the user who triggered that retry. Selected by both listings.
     */
    Long getUpdatedBy();

    /**
     * Username of {@link #getUpdatedBy()}, from the listing's left join to {@code user.id}. Null when there
     * is no such id or that user no longer exists.
     */
    String getUpdatedByUsername();
}
