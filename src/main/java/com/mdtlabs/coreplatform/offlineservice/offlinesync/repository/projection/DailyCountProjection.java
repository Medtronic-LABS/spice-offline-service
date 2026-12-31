package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

/**
 * Rows of one kind per day for the per-user Sync health page: a sync log method or an upload status.
 */
public interface DailyCountProjection {

    java.time.LocalDate getDay();

    /** The sync log method name, or the upload status. */
    String getLabel();

    Long getTotal();

    /** Downloads that asked for everything; always 0 for uploads. */
    Long getFirstTime();
}
