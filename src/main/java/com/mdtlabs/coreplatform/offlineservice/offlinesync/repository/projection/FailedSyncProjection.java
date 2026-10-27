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
}
