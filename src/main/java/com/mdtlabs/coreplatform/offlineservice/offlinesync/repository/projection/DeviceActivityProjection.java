package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

import java.util.Date;

/**
 * A device and app version a user synced from, with when it was last seen.
 */
public interface DeviceActivityProjection {

    String getDeviceId();

    String getAppVersion();

    Date getLastSeen();
}
