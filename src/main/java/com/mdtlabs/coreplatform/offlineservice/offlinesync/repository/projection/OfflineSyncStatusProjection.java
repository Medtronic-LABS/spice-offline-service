package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

import java.util.Date;

public interface OfflineSyncStatusProjection {

    Long getId();

    String getStatus();

    Date getUpdatedAt();

}
